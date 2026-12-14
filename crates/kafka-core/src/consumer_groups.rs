use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use kafka_wire::ops::KafkaWireClient;
use kafka_wire::{CommittedOffset, GroupMemberInfo, GroupOffsetsSnapshot};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::{Offset, TopicPartitionList};
use serde::{Deserialize, Serialize};
use tokio::task::JoinSet;

use crate::blocking::run_blocking;
use crate::cluster::{build_rdkafka_config, ClusterHandle, WritableCluster};
use crate::error::{KafkaUiError, Result};
use crate::ssh_tunnel::BrokerRewriteContext;

/// How long the consumer group list is reused (the UI refresh button bypasses it).
const GROUPS_CACHE_TTL: Duration = Duration::from_secs(15);
/// Upper bound of groups enriched by one `consumer_groups_lag` call (one visible page).
const LAG_MAX_GROUPS: usize = 200;
/// Groups whose committed offsets are fetched concurrently.
const LAG_CONCURRENCY: usize = 8;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConsumerGroupSummary {
    pub group_id: String,
    pub state: String,
    /// Protocol type: `classic` or KIP-848 `consumer` / KIP-932 `share`
    pub protocol_type: String,
    pub members_count: usize,
    pub topics_count: usize,
    pub total_lag: String,
    pub coordinator_id: Option<i32>,
}

/// Lag enrichment for one row of the (cheap) group list.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConsumerGroupLag {
    pub group_id: String,
    pub members_count: Option<usize>,
    pub topics_count: usize,
    /// `None` if unknown (no committed offsets, or end offsets unavailable).
    pub total_lag: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConsumerGroupMemberDto {
    pub member_id: String,
    pub client_id: String,
    pub client_host: String,
    pub assigned_partitions: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConsumerGroupPartitionOffset {
    pub topic: String,
    pub partition: i32,
    pub current_offset: Option<String>,
    pub end_offset: String,
    /// `None` if partition has no committed offset (displays `—` in UI)
    pub lag: Option<String>,
    pub consumer_id: Option<String>,
    pub client_id: Option<String>,
    pub host: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConsumerGroupDetails {
    pub summary: ConsumerGroupSummary,
    pub members: Vec<ConsumerGroupMemberDto>,
    pub offsets: Vec<ConsumerGroupPartitionOffset>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum OffsetResetStrategy {
    Earliest,
    Latest,
    Timestamp,
    SpecificOffset,
    ShiftBy,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResetOffsetsRequest {
    pub group_id: String,
    pub topic: String,
    #[serde(default)]
    pub partitions: Vec<i32>,
    pub strategy: OffsetResetStrategy,
    pub timestamp_ms: Option<String>,
    pub specific_offset: Option<String>,
    pub shift_by: Option<String>,
    #[serde(default)]
    pub dry_run: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResetOffsetPreviewItem {
    pub topic: String,
    pub partition: i32,
    pub old_offset: Option<String>,
    pub new_offset: String,
    pub earliest_offset: String,
    pub latest_offset: String,
    pub warning: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResetOffsetsResult {
    pub group_id: String,
    pub applied: bool,
    pub changes: Vec<ResetOffsetPreviewItem>,
}

/// Normalize Kafka classic & KIP-848 consumer group states safely (`UNKNOWN` for unrecognized states).
pub fn normalize_group_state(raw: &str) -> String {
    match raw.trim().to_ascii_uppercase().as_str() {
        "STABLE" => "STABLE",
        "EMPTY" => "EMPTY",
        "DEAD" => "DEAD",
        "PREPARINGREBALANCE" | "PREPARING_REBALANCE" => "PREPARING_REBALANCE",
        "COMPLETINGREBALANCE" | "COMPLETING_REBALANCE" => "COMPLETING_REBALANCE",
        "ASSIGNING" => "ASSIGNING",
        "RECONCILING" => "RECONCILING",
        _ => "UNKNOWN",
    }
    .to_string()
}

/// Only `EMPTY` or `DEAD` consumer groups may reset offsets.
pub fn check_group_resettable(group_id: &str, state: &str) -> Result<()> {
    let norm = normalize_group_state(state);
    if matches!(norm.as_str(), "EMPTY" | "DEAD") {
        Ok(())
    } else {
        Err(KafkaUiError::ConsumerGroupNotResettable {
            group: group_id.to_string(),
            state: norm,
        })
    }
}

/// Calculate partition lag ONLY when a committed offset exists (`end - committed`).
pub fn compute_lag(committed: Option<i64>, end: i64) -> Option<i64> {
    committed.map(|c| (end - c).max(0))
}

fn protocol_label(raw: &str) -> String {
    if raw.is_empty() {
        "classic".to_string()
    } else {
        raw.to_string()
    }
}

/// List all Consumer Groups (including classic, KIP-848 consumer, and KIP-932 share groups).
///
/// Cheap: one ListGroups per broker (concurrently, via kafka-wire), no DescribeGroups and no
/// offsets. Members / topics / lag of the visible rows come from [`consumer_groups_lag`].
/// Falls back to librdkafka's `fetch_group_list` (ListGroups + DescribeGroups of every group)
/// if the wire client cannot be used. Cached on the handle for `GROUPS_CACHE_TTL`.
pub async fn list_consumer_groups(
    handle: &ClusterHandle,
    force_refresh: bool,
) -> Result<Vec<ConsumerGroupSummary>> {
    if !force_refresh {
        let cached = handle.groups_cache.read().clone();
        if let Some((at, list)) = cached {
            if at.elapsed() < GROUPS_CACHE_TTL {
                return Ok(list.as_ref().clone());
            }
        }
    }

    let mut groups = match list_groups_wire(handle).await {
        Ok(groups) => groups,
        Err(e) => {
            tracing::debug!(error = %e, "Wire ListGroups failed; falling back to librdkafka");
            list_groups_rdkafka(handle)?
        }
    };
    groups.sort_by(|a, b| a.group_id.cmp(&b.group_id));

    let list = Arc::new(groups);
    *handle.groups_cache.write() = Some((Instant::now(), Arc::clone(&list)));
    Ok(list.as_ref().clone())
}

async fn list_groups_wire(handle: &ClusterHandle) -> Result<Vec<ConsumerGroupSummary>> {
    let wire = handle.wire_client()?;
    let listed = wire.list_groups().await?;
    Ok(listed
        .into_iter()
        .map(|g| ConsumerGroupSummary {
            group_id: g.group_id,
            state: normalize_group_state(&g.state),
            protocol_type: protocol_label(&g.protocol_type),
            // Not part of ListGroups: filled per visible page by `consumer_groups_lag`.
            members_count: 0,
            topics_count: 0,
            total_lag: "0".to_string(),
            coordinator_id: Some(g.coordinator_id),
        })
        .collect())
}

fn list_groups_rdkafka(handle: &ClusterHandle) -> Result<Vec<ConsumerGroupSummary>> {
    let timeout = handle.timeout();
    let consumer = handle.metadata_consumer();
    let list = run_blocking(|| consumer.fetch_group_list(None, timeout))
        .map_err(|e| KafkaUiError::classify_rdkafka_error(&e))?;

    Ok(list
        .groups()
        .iter()
        .map(|g| ConsumerGroupSummary {
            group_id: g.name().to_string(),
            state: normalize_group_state(g.state()),
            protocol_type: protocol_label(g.protocol_type()),
            members_count: g.members().len(),
            topics_count: 0,
            total_lag: "0".to_string(),
            coordinator_id: None,
        })
        .collect())
}

/// Members / topics / total lag for the given groups (one visible page, capped at
/// `LAG_MAX_GROUPS`), in request order.
///
/// Committed offsets come from one OffsetFetch(all partitions) per group on its coordinator
/// (`LAG_CONCURRENCY` groups at a time), then ONE batched ListOffsets over the union of their
/// committed partitions.
pub async fn consumer_groups_lag(
    handle: &ClusterHandle,
    group_ids: &[String],
) -> Result<Vec<ConsumerGroupLag>> {
    let mut ids: Vec<String> = Vec::new();
    for gid in group_ids {
        if ids.len() >= LAG_MAX_GROUPS {
            break;
        }
        if !gid.is_empty() && !ids.contains(gid) {
            ids.push(gid.clone());
        }
    }
    if ids.is_empty() {
        return Ok(Vec::new());
    }

    // group -> (members, committed offsets)
    let mut per_group: HashMap<String, (Option<usize>, Vec<CommittedOffset>)> = HashMap::new();
    let mut fallback: Vec<String> = Vec::new();
    match handle.wire_client() {
        Ok(wire) => {
            for (gid, res) in wire_group_snapshots(&wire, &ids).await {
                match res {
                    Ok(snap) => {
                        let members = snap.description.map(|d| d.members.len());
                        per_group.insert(gid, (members, snap.offsets));
                    }
                    Err(e) => {
                        tracing::debug!(group_id = %gid, error = %e, "Wire OffsetFetch failed");
                        fallback.push(gid);
                    }
                }
            }
        }
        Err(_) => fallback.clone_from(&ids),
    }
    if !fallback.is_empty() {
        for (gid, offsets) in committed_offsets_fallback(handle, &fallback).await {
            per_group.insert(gid, (None, offsets));
        }
    }

    let mut seen = HashSet::new();
    let union: Vec<(&str, i32)> = per_group
        .values()
        .flat_map(|(_, offsets)| offsets.iter())
        .map(|o| (o.topic.as_str(), o.partition))
        .filter(|key| seen.insert(*key))
        .collect();
    let end_offsets = crate::admin::fetch_end_offsets_batch(handle, &union);

    Ok(ids
        .into_iter()
        .map(|gid| {
            let Some((members_count, offsets)) = per_group.get(&gid) else {
                return ConsumerGroupLag {
                    group_id: gid,
                    members_count: None,
                    topics_count: 0,
                    total_lag: None,
                };
            };
            let topics: HashSet<&str> = offsets.iter().map(|o| o.topic.as_str()).collect();
            let mut known = false;
            let mut total: i64 = 0;
            for o in offsets {
                if let Some(&end) = end_offsets.get(&(o.topic.clone(), o.partition)) {
                    known = true;
                    total = total.saturating_add(compute_lag(Some(o.offset), end).unwrap_or(0));
                }
            }
            ConsumerGroupLag {
                group_id: gid,
                members_count: *members_count,
                topics_count: topics.len(),
                total_lag: known.then(|| total.to_string()),
            }
        })
        .collect())
}

/// `group_snapshot` (FindCoordinator + OffsetFetch + DescribeGroups) for many groups,
/// `LAG_CONCURRENCY` at a time, each bounded by the cluster timeout.
async fn wire_group_snapshots(
    wire: &KafkaWireClient,
    ids: &[String],
) -> Vec<(String, kafka_wire::Result<GroupOffsetsSnapshot>)> {
    let deadline = Duration::from_millis(wire.config().timeout_ms.max(1000));
    let mut out = Vec::with_capacity(ids.len());
    let mut set = JoinSet::new();
    for gid in ids {
        if set.len() >= LAG_CONCURRENCY {
            if let Some(Ok(item)) = set.join_next().await {
                out.push(item);
            }
        }
        let wire = wire.clone();
        let gid = gid.clone();
        set.spawn(async move {
            let res = tokio::time::timeout(deadline, wire.group_snapshot(&gid, true, false))
                .await
                .unwrap_or(Err(kafka_wire::WireError::Timeout));
            (gid, res)
        });
    }
    while let Some(joined) = set.join_next().await {
        if let Ok(item) = joined {
            out.push(item);
        }
    }
    out
}

/// All partitions of non-`__` topics (the rdkafka path needs explicit partitions; topics like
/// `connect-*` or `*.internal` are legitimately consumed, so only broker-internal ones are
/// skipped).
async fn fallback_query_partitions(handle: &ClusterHandle) -> Result<Vec<(String, i32)>> {
    let md = handle.cluster_metadata(false).await?;
    Ok(md
        .topics
        .iter()
        .filter(|t| !t.name.starts_with("__"))
        .flat_map(|t| t.partitions.iter().map(move |p| (t.name.clone(), p.id)))
        .collect())
}

/// Committed offsets of one group through a short-lived librdkafka consumer (never subscribes
/// or commits). Blocking: call from `spawn_blocking` or inside `run_blocking`.
fn inspect_committed_offsets(
    mut cfg: ClientConfig,
    ctx: BrokerRewriteContext,
    group_id: &str,
    partitions: &[(String, i32)],
    timeout: Duration,
) -> Result<Vec<CommittedOffset>> {
    if partitions.is_empty() {
        return Ok(Vec::new());
    }
    cfg.set("group.id", group_id);
    cfg.set("enable.auto.commit", "false");
    cfg.set("enable.auto.offset.store", "false");
    let inspector: BaseConsumer<BrokerRewriteContext> = cfg
        .create_with_context(ctx)
        .map_err(|e| KafkaUiError::classify_rdkafka_error(&e))?;
    let mut tpl = TopicPartitionList::with_capacity(partitions.len());
    for (topic, partition) in partitions {
        tpl.add_partition(topic, *partition);
    }
    let committed = inspector
        .committed_offsets(tpl, timeout)
        .map_err(|e| KafkaUiError::classify_rdkafka_error(&e))?;
    Ok(committed
        .elements()
        .into_iter()
        .filter_map(|e| match e.offset() {
            Offset::Offset(o) if o >= 0 => Some(CommittedOffset {
                topic: e.topic().to_string(),
                partition: e.partition(),
                offset: o,
            }),
            _ => None,
        })
        .collect())
}

/// rdkafka fallback for [`consumer_groups_lag`]: one inspector consumer per group on the
/// blocking pool, `LAG_CONCURRENCY` at a time. Groups that fail are simply absent.
async fn committed_offsets_fallback(
    handle: &ClusterHandle,
    groups: &[String],
) -> Vec<(String, Vec<CommittedOffset>)> {
    let partitions = match fallback_query_partitions(handle).await {
        Ok(p) => Arc::new(p),
        Err(e) => {
            tracing::warn!(error = %e, "Metadata for committed-offset fallback failed");
            return Vec::new();
        }
    };
    let base_cfg = match run_blocking(|| {
        build_rdkafka_config(&handle.profile, handle.secrets(), "cg-inspect")
    }) {
        Ok(cfg) => cfg,
        Err(e) => {
            tracing::warn!(error = %e, "Building inspector config failed");
            return Vec::new();
        }
    };
    let ctx = handle.rewrite_context();
    let timeout = handle.timeout();

    let mut out = Vec::with_capacity(groups.len());
    let mut set = JoinSet::new();
    for gid in groups {
        if set.len() >= LAG_CONCURRENCY {
            if let Some(Ok(Some(item))) = set.join_next().await {
                out.push(item);
            }
        }
        let cfg = base_cfg.clone();
        let ctx = ctx.clone();
        let partitions = Arc::clone(&partitions);
        let gid = gid.clone();
        set.spawn_blocking(move || {
            inspect_committed_offsets(cfg, ctx, &gid, &partitions, timeout)
                .ok()
                .map(|offsets| (gid, offsets))
        });
    }
    while let Some(joined) = set.join_next().await {
        if let Ok(Some(item)) = joined {
            out.push(item);
        }
    }
    out
}

/// Group state / members / committed offsets through librdkafka (used when kafka-wire cannot
/// reach the coordinator, e.g. unsupported SASL mechanism).
async fn describe_group_fallback(
    handle: &ClusterHandle,
    group_id: &str,
) -> Result<(String, String, Vec<GroupMemberInfo>, Vec<CommittedOffset>)> {
    let timeout = handle.timeout();
    let consumer = handle.metadata_consumer();
    let (state, protocol_type, members) = run_blocking(|| {
        let list = consumer
            .fetch_group_list(Some(group_id), timeout)
            .map_err(|e| KafkaUiError::classify_rdkafka_error(&e))?;
        let g = list
            .groups()
            .iter()
            .find(|g| g.name() == group_id)
            .ok_or_else(|| KafkaUiError::Kafka(format!("Consumer group '{group_id}' not found")))?;
        let members: Vec<GroupMemberInfo> = g
            .members()
            .iter()
            .map(|m| GroupMemberInfo {
                member_id: m.id().to_string(),
                client_id: m.client_id().to_string(),
                client_host: m.client_host().to_string(),
                assignments: Vec::new(),
            })
            .collect();
        Ok::<_, KafkaUiError>((
            normalize_group_state(g.state()),
            protocol_label(g.protocol_type()),
            members,
        ))
    })?;

    let partitions = fallback_query_partitions(handle).await?;
    let committed = if partitions.is_empty() {
        Vec::new()
    } else {
        let ctx = handle.rewrite_context();
        run_blocking(|| {
            let cfg = build_rdkafka_config(&handle.profile, handle.secrets(), "cg-inspect")?;
            inspect_committed_offsets(cfg, ctx, group_id, &partitions, timeout)
        })
        .unwrap_or_else(|e| {
            tracing::warn!(group_id, error = %e, "Fetching committed offsets failed");
            Vec::new()
        })
    };
    Ok((state, protocol_type, members, committed))
}

/// Describe a single Consumer Group with members, committed offsets, end offsets, and lag.
///
/// Fast path (kafka-wire, pooled connections): FindCoordinator, then OffsetFetch with
/// `topics = null` (only the partitions the group actually committed) and DescribeGroups on
/// the coordinator. Falls back to librdkafka on any wire error.
pub async fn describe_consumer_group(
    handle: &ClusterHandle,
    group_id: &str,
) -> Result<ConsumerGroupDetails> {
    let snapshot = match handle.wire_client() {
        Ok(wire) => match wire.group_snapshot(group_id, true, true).await {
            Ok(snap) => Some(snap),
            Err(e) => {
                tracing::debug!(group_id, error = %e, "Wire describe failed; using librdkafka");
                None
            }
        },
        Err(_) => None,
    };

    let (state, protocol_type, raw_members, committed, coordinator_id) = match snapshot {
        Some(GroupOffsetsSnapshot {
            description: Some(desc),
            offsets,
            coordinator_id,
            ..
        }) => (
            normalize_group_state(&desc.state),
            protocol_label(&desc.protocol_type),
            desc.members,
            offsets,
            Some(coordinator_id),
        ),
        _ => {
            let (state, protocol_type, members, offsets) =
                describe_group_fallback(handle, group_id).await?;
            (state, protocol_type, members, offsets, None)
        }
    };

    // (topic, partition) -> index of the member it is assigned to
    let mut assigned: HashMap<(String, i32), usize> = HashMap::new();
    for (idx, m) in raw_members.iter().enumerate() {
        for (topic, parts) in &m.assignments {
            for &p in parts {
                assigned.insert((topic.clone(), p), idx);
            }
        }
    }
    let committed_map: HashMap<(String, i32), i64> = committed
        .into_iter()
        .map(|c| ((c.topic, c.partition), c.offset))
        .collect();

    // Rows: committed partitions + assigned partitions without a commit yet.
    let mut keys: Vec<(String, i32)> = committed_map
        .keys()
        .chain(assigned.keys())
        .cloned()
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    keys.sort();

    // End offsets ONLY for these partitions, in one batched ListOffsets per leader broker.
    let key_refs: Vec<(&str, i32)> = keys.iter().map(|(t, p)| (t.as_str(), *p)).collect();
    let end_offsets = crate::admin::fetch_end_offsets_batch(handle, &key_refs);

    let mut offsets = Vec::with_capacity(keys.len());
    let mut topics_seen = HashSet::new();
    let mut total_lag: i64 = 0;
    for key in &keys {
        let current = committed_map.get(key).copied();
        let end = end_offsets.get(key).copied().or(current).unwrap_or(0);
        let lag = compute_lag(current, end);
        if let Some(l) = lag {
            total_lag = total_lag.saturating_add(l);
        }
        topics_seen.insert(key.0.clone());
        let member = assigned.get(key).and_then(|&idx| raw_members.get(idx));
        offsets.push(ConsumerGroupPartitionOffset {
            topic: key.0.clone(),
            partition: key.1,
            current_offset: current.map(|c| c.to_string()),
            end_offset: end.to_string(),
            lag: lag.map(|l| l.to_string()),
            consumer_id: member.map(|m| m.member_id.clone()),
            client_id: member.map(|m| m.client_id.clone()),
            host: member.map(|m| m.client_host.clone()),
        });
    }

    let members: Vec<ConsumerGroupMemberDto> = raw_members
        .into_iter()
        .map(|m| ConsumerGroupMemberDto {
            member_id: m.member_id,
            client_id: m.client_id,
            client_host: m.client_host,
            assigned_partitions: m
                .assignments
                .iter()
                .flat_map(|(t, parts)| parts.iter().map(move |p| format!("{t}-{p}")))
                .collect(),
        })
        .collect();

    let summary = ConsumerGroupSummary {
        group_id: group_id.to_string(),
        state,
        protocol_type,
        members_count: members.len(),
        topics_count: topics_seen.len(),
        total_lag: total_lag.to_string(),
        coordinator_id,
    };

    Ok(ConsumerGroupDetails {
        summary,
        members,
        offsets,
    })
}

/// Preview (dry-run) or apply Consumer Group offset reset.
/// Enforces:
/// 1. Group must be `EMPTY` or `DEAD`
/// 2. Clamps out-of-range offsets to `[earliest, latest]` with warnings
/// 3. Timestamp with no matching offset uses `latest` (end offset)
/// 4. Applying requires `&WritableCluster<'_>` (Production Guard)
pub async fn reset_consumer_group_offsets(
    handle: &ClusterHandle,
    writable: Option<&WritableCluster<'_>>,
    req: &ResetOffsetsRequest,
) -> Result<ResetOffsetsResult> {
    if !req.dry_run && writable.is_none() {
        return Err(KafkaUiError::ReadOnlyCluster(handle.profile.name.clone()));
    }

    let details = describe_consumer_group(handle, &req.group_id).await?;
    check_group_resettable(&req.group_id, &details.summary.state)?;

    let topic_details = crate::admin::get_topic_details(handle, &req.topic).await?;
    let target_partitions: Vec<i32> = if req.partitions.is_empty() {
        topic_details
            .partitions
            .iter()
            .map(|p| p.partition)
            .collect()
    } else {
        req.partitions.clone()
    };

    let current_map: BTreeMap<i32, i64> = details
        .offsets
        .iter()
        .filter(|o| o.topic == req.topic)
        .filter_map(|o| {
            o.current_offset
                .as_deref()
                .and_then(|s| s.parse::<i64>().ok())
                .map(|v| (o.partition, v))
        })
        .collect();

    // Pre-resolve timestamp offsets if strategy == Timestamp
    let mut ts_resolved: HashMap<i32, Option<i64>> = HashMap::new();
    if req.strategy == OffsetResetStrategy::Timestamp {
        let ts = req
            .timestamp_ms
            .as_deref()
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or_else(|| {
                KafkaUiError::Validation("timestampMs is required for Timestamp reset".into())
            })?;
        let mut tpl = TopicPartitionList::new();
        for &p in &target_partitions {
            let _ = tpl.add_partition_offset(&req.topic, p, Offset::Offset(ts));
        }
        let consumer = handle.metadata_consumer();
        let timeout = handle.timeout();
        if let Ok(resolved) = run_blocking(|| consumer.offsets_for_times(tpl, timeout)) {
            for &p in &target_partitions {
                let found = resolved
                    .find_partition(&req.topic, p)
                    .and_then(|e| match e.offset() {
                        Offset::Offset(o) => Some(o),
                        _ => None,
                    });
                ts_resolved.insert(p, found);
            }
        }
    }

    let mut changes = Vec::new();
    let mut commit_tpl = TopicPartitionList::new();

    for p_info in &topic_details.partitions {
        if !target_partitions.contains(&p_info.partition) {
            continue;
        }
        let p = p_info.partition;
        let earliest = p_info.earliest_offset.parse::<i64>().unwrap_or(0);
        let latest = p_info.latest_offset.parse::<i64>().unwrap_or(0);
        let old = current_map.get(&p).copied();
        let mut warning = None;

        let raw_target = match req.strategy {
            OffsetResetStrategy::Earliest => earliest,
            OffsetResetStrategy::Latest => latest,
            OffsetResetStrategy::Timestamp => match ts_resolved.get(&p).copied().flatten() {
                Some(o) => o,
                None => {
                    warning =
                        Some("No message at/after timestamp; defaulting to end offset".to_string());
                    latest
                }
            },
            OffsetResetStrategy::SpecificOffset => req
                .specific_offset
                .as_deref()
                .and_then(|s| s.parse::<i64>().ok())
                .ok_or_else(|| KafkaUiError::Validation("Invalid specificOffset".into()))?,
            OffsetResetStrategy::ShiftBy => {
                let delta = req
                    .shift_by
                    .as_deref()
                    .and_then(|s| s.parse::<i64>().ok())
                    .ok_or_else(|| KafkaUiError::Validation("Invalid shiftBy value".into()))?;
                old.unwrap_or(latest).saturating_add(delta)
            }
        };

        let clamped = raw_target.clamp(earliest, latest);
        if clamped != raw_target {
            warning = Some(format!(
                "Requested offset {raw_target} out of range [{earliest}, {latest}]; clamped to {clamped}"
            ));
        }

        commit_tpl
            .add_partition_offset(&req.topic, p, Offset::Offset(clamped))
            .map_err(|e| KafkaUiError::Kafka(e.to_string()))?;

        changes.push(ResetOffsetPreviewItem {
            topic: req.topic.clone(),
            partition: p,
            old_offset: old.map(|o| o.to_string()),
            new_offset: clamped.to_string(),
            earliest_offset: earliest.to_string(),
            latest_offset: latest.to_string(),
            warning,
        });
    }

    if !req.dry_run {
        run_blocking(|| {
            let mut cfg = build_rdkafka_config(&handle.profile, handle.secrets(), "cg-reset")?;
            cfg.set("group.id", &req.group_id);
            cfg.set("enable.auto.commit", "false");
            let committer: BaseConsumer<BrokerRewriteContext> = cfg
                .create_with_context(handle.rewrite_context())
                .map_err(|e| KafkaUiError::classify_rdkafka_error(&e))?;
            committer
                .commit(&commit_tpl, rdkafka::consumer::CommitMode::Sync)
                .map_err(|e| KafkaUiError::classify_rdkafka_error(&e))
        })?;
        handle.invalidate_groups_cache();
    }

    Ok(ResetOffsetsResult {
        group_id: req.group_id.clone(),
        applied: !req.dry_run,
        changes,
    })
}

/// Delete a Consumer Group via Admin API (`delete_groups`).
pub async fn delete_consumer_group(writable: &WritableCluster<'_>, group_id: &str) -> Result<()> {
    let handle = writable.handle();
    let opts = rdkafka::admin::AdminOptions::new().operation_timeout(Some(handle.timeout()));
    let results = handle
        .admin()
        .delete_groups(&[group_id], &opts)
        .await
        .map_err(|e| KafkaUiError::classify_rdkafka_error(&e))?;
    for res in results {
        if let Err((name, code)) = res {
            return Err(KafkaUiError::Kafka(format!(
                "Failed to delete consumer group '{name}': {code:?}"
            )));
        }
    }
    handle.invalidate_groups_cache();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn group_state_normalization_and_reset_guard() {
        assert_eq!(normalize_group_state("Stable"), "STABLE");
        assert_eq!(normalize_group_state("Assigning"), "ASSIGNING");
        assert_eq!(normalize_group_state("Reconciling"), "RECONCILING");
        assert_eq!(normalize_group_state("SomethingNew"), "UNKNOWN");

        assert!(check_group_resettable("g1", "EMPTY").is_ok());
        assert!(check_group_resettable("g1", "DEAD").is_ok());
        assert!(check_group_resettable("g1", "STABLE").is_err());
    }

    #[test]
    fn lag_only_computed_when_committed_exists() {
        assert_eq!(compute_lag(None, 100), None);
        assert_eq!(compute_lag(Some(80), 100), Some(20));
        assert_eq!(compute_lag(Some(120), 100), Some(0));
    }
}
