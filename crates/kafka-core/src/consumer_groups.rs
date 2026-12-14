use std::collections::{BTreeMap, HashMap, HashSet};

use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::{Offset, TopicPartitionList};
use serde::{Deserialize, Serialize};

use crate::cluster::{build_rdkafka_config, ClusterHandle, WritableCluster};
use crate::error::{KafkaUiError, Result};
use crate::ssh_tunnel::BrokerRewriteContext;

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

/// List all Consumer Groups (including classic, KIP-848 consumer, and KIP-932 share groups).
pub async fn list_consumer_groups(handle: &ClusterHandle) -> Result<Vec<ConsumerGroupSummary>> {
    let timeout = handle.timeout();
    let list = handle
        .metadata_consumer()
        .fetch_group_list(None, timeout)
        .map_err(|e| KafkaUiError::classify_rdkafka_error(&e))?;

    let mut groups = Vec::new();
    for g in list.groups() {
        let group_id = g.name().to_string();
        let state = normalize_group_state(g.state());
        let protocol_type = if g.protocol_type().is_empty() {
            "classic".to_string()
        } else {
            g.protocol_type().to_string()
        };

        groups.push(ConsumerGroupSummary {
            group_id,
            state,
            protocol_type,
            members_count: g.members().len(),
            topics_count: 0,
            total_lag: "0".to_string(),
            coordinator_id: None,
        });
    }

    groups.sort_by(|a, b| a.group_id.cmp(&b.group_id));
    Ok(groups)
}

/// Describe a single Consumer Group with members, committed offsets, end offsets, and lag.
pub async fn describe_consumer_group(
    handle: &ClusterHandle,
    group_id: &str,
) -> Result<ConsumerGroupDetails> {
    let timeout = handle.timeout();
    let list = handle
        .metadata_consumer()
        .fetch_group_list(Some(group_id), timeout)
        .map_err(|e| KafkaUiError::classify_rdkafka_error(&e))?;

    let group_info = list
        .groups()
        .iter()
        .find(|g| g.name() == group_id)
        .ok_or_else(|| KafkaUiError::Kafka(format!("Consumer group '{group_id}' not found")))?;

    let state = normalize_group_state(group_info.state());
    let protocol_type = if group_info.protocol_type().is_empty() {
        "classic".to_string()
    } else {
        group_info.protocol_type().to_string()
    };

    let members: Vec<ConsumerGroupMemberDto> = group_info
        .members()
        .iter()
        .map(|m| ConsumerGroupMemberDto {
            member_id: m.id().to_string(),
            client_id: m.client_id().to_string(),
            client_host: m.client_host().to_string(),
            assigned_partitions: Vec::new(),
        })
        .collect();

    // Fetch committed offsets using a dedicated read-only group inspector consumer
    // (never subscribes or commits). 1 Metadata request to know which partitions exist;
    // committed offsets then come back in ONE OffsetFetch.
    let md = handle
        .metadata_consumer()
        .fetch_metadata(None, timeout)
        .map_err(|e| KafkaUiError::classify_rdkafka_error(&e))?;

    let mut query_tpl = TopicPartitionList::new();
    for t in md.topics() {
        if crate::admin::is_internal_topic(t.name()) {
            continue;
        }
        for p in t.partitions() {
            query_tpl.add_partition(t.name(), p.id());
        }
    }

    let mut offsets = Vec::new();
    let mut topics_seen = HashSet::new();
    let mut total_lag: i64 = 0;

    if query_tpl.count() > 0 {
        let mut cfg = build_rdkafka_config(&handle.profile, handle.secrets(), "cg-inspect")?;
        cfg.set("group.id", group_id);
        cfg.set("enable.auto.commit", "false");
        cfg.set("enable.auto.offset.store", "false");
        if let Ok(inspector) = cfg
            .create_with_context::<_, BaseConsumer<BrokerRewriteContext>>(handle.rewrite_context())
        {
            if let Ok(committed_tpl) = inspector.committed_offsets(query_tpl, timeout) {
                let committed: Vec<(String, i32, i64)> = committed_tpl
                    .elements()
                    .into_iter()
                    .filter_map(|e| match e.offset() {
                        Offset::Offset(o) => Some((e.topic().to_string(), e.partition(), o)),
                        _ => None,
                    })
                    .collect();

                // End offsets ONLY for partitions this group has committed to, in one batched
                // ListOffsets per leader broker (was: 2 round-trips per partition of the
                // whole cluster, done sequentially).
                let committed_parts: Vec<(&str, i32)> = committed
                    .iter()
                    .map(|(t, p, _)| (t.as_str(), *p))
                    .collect();
                let end_offsets = crate::admin::fetch_end_offsets_batch(handle, &committed_parts);

                for (topic, part, committed) in committed {
                    topics_seen.insert(topic.clone());
                    let end = end_offsets
                        .get(&(topic.clone(), part))
                        .copied()
                        .unwrap_or(committed);
                    let lag = compute_lag(Some(committed), end);
                    if let Some(l) = lag {
                        total_lag = total_lag.saturating_add(l);
                    }
                    offsets.push(ConsumerGroupPartitionOffset {
                        topic,
                        partition: part,
                        current_offset: Some(committed.to_string()),
                        end_offset: end.to_string(),
                        lag: lag.map(|l| l.to_string()),
                        consumer_id: None,
                        client_id: None,
                        host: None,
                    });
                }
            }
        }
    }

    offsets.sort_by(|a, b| {
        a.topic
            .cmp(&b.topic)
            .then_with(|| a.partition.cmp(&b.partition))
    });

    let summary = ConsumerGroupSummary {
        group_id: group_id.to_string(),
        state,
        protocol_type,
        members_count: members.len(),
        topics_count: topics_seen.len(),
        total_lag: total_lag.to_string(),
        coordinator_id: None,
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
        if let Ok(resolved) = handle
            .metadata_consumer()
            .offsets_for_times(tpl, handle.timeout())
        {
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
        let mut cfg = build_rdkafka_config(&handle.profile, handle.secrets(), "cg-reset")?;
        cfg.set("group.id", &req.group_id);
        cfg.set("enable.auto.commit", "false");
        let committer: BaseConsumer<BrokerRewriteContext> = cfg
            .create_with_context(handle.rewrite_context())
            .map_err(|e| KafkaUiError::classify_rdkafka_error(&e))?;
        committer
            .commit(&commit_tpl, rdkafka::consumer::CommitMode::Sync)
            .map_err(|e| KafkaUiError::classify_rdkafka_error(&e))?;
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
