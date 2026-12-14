use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use app_storage::sanitizer::sanitize_value;
use nucleo_matcher::pattern::{CaseMatching, Normalization, Pattern};
use nucleo_matcher::{Config as MatcherConfig, Matcher, Utf32Str};
use rdkafka::admin::{
    AdminOptions, AlterConfig, ConfigEntry, ConfigSource, NewPartitions, NewTopic,
    ResourceSpecifier, TopicReplication,
};
use rdkafka::consumer::Consumer;
use rdkafka::{Offset, TopicPartitionList};
use serde::{Deserialize, Serialize};

use crate::cluster::{ClusterHandle, ClusterOverview, WritableCluster};
use crate::error::{KafkaUiError, Result};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BrokerInfo {
    pub id: i32,
    pub host: String,
    pub port: i32,
    pub rack: Option<String>,
    pub is_controller: bool,
    pub leader_partitions: usize,
    pub replica_partitions: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConfigItem {
    pub name: String,
    pub value: Option<String>,
    pub is_default: bool,
    pub is_read_only: bool,
    pub is_sensitive: bool,
    pub source: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PartitionInfo {
    pub partition: i32,
    pub leader: i32,
    pub replicas: Vec<i32>,
    pub isr: Vec<i32>,
    pub out_of_sync_replicas: Vec<i32>,
    pub earliest_offset: String,
    pub latest_offset: String,
    pub estimated_messages: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TopicSummary {
    pub name: String,
    pub is_internal: bool,
    pub partition_count: usize,
    pub replication_factor: usize,
    pub under_replicated_partitions: usize,
    pub offline_partitions: usize,
    /// Estimated message count (`sum(latest - earliest)`), serialized as string for 64-bit safety.
    pub estimated_messages: String,
    pub size_bytes: Option<String>,
    pub cleanup_policy: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TopicDetails {
    pub summary: TopicSummary,
    pub partitions: Vec<PartitionInfo>,
    pub configs: Vec<ConfigItem>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateTopicRequest {
    pub name: String,
    pub partitions: i32,
    pub replication_factor: i32,
    #[serde(default)]
    pub configs: BTreeMap<String, String>,
}

pub fn is_internal_topic(name: &str) -> bool {
    name.starts_with("__")
        || name == "_schemas"
        || name.starts_with("connect-")
        || name.starts_with("_confluent-")
        || name.ends_with(".internal")
}

/// Fetch full cluster overview snapshot (also caches in `ClusterHandle`).
pub async fn get_cluster_overview(
    handle: &ClusterHandle,
    force_refresh: bool,
) -> Result<ClusterOverview> {
    if !force_refresh {
        if let Some(cached) = handle.overview_cache.read().clone() {
            let age_ms = chrono::Utc::now().timestamp_millis() - cached.last_refreshed_ms;
            if age_ms < (handle.profile.metadata_refresh_interval_sec as i64 * 1000) {
                return Ok(cached);
            }
        }
    }

    let timeout = handle.timeout();
    let consumer = handle.metadata_consumer();
    let md = consumer
        .fetch_metadata(None, timeout)
        .map_err(|e| KafkaUiError::classify_rdkafka_error(&e))?;

    let broker_count = md.brokers().len();
    let controller_id = Some(md.orig_broker_id());
    let mut topic_count = 0usize;
    let mut internal_topic_count = 0usize;
    let mut partition_count = 0usize;
    let mut under_replicated = 0usize;
    let mut offline = 0usize;

    for t in md.topics() {
        if is_internal_topic(t.name()) {
            internal_topic_count += 1;
        } else {
            topic_count += 1;
        }
        for p in t.partitions() {
            partition_count += 1;
            if p.leader() < 0 {
                offline += 1;
            }
            if p.isr().len() < p.replicas().len() {
                under_replicated += 1;
            }
        }
    }

    let kafka_version = crate::cluster::detect_kafka_version(handle).await;
    let mut features = handle.features.read().clone();
    features.kafka_version = kafka_version.clone();

    // Check broker delete.topic.enable
    if let Some(first_broker) = md.brokers().first() {
        if let Ok(cfgs) = describe_broker_configs(handle, first_broker.id()).await {
            if let Some(dt) = cfgs.iter().find(|c| c.name == "delete.topic.enable") {
                features.delete_topic_enable = dt.value.as_deref() != Some("false");
            }
            if let Some(auth) = cfgs.iter().find(|c| c.name == "authorizer.class.name") {
                features.has_authorizer =
                    auth.value.as_deref().is_some_and(|v| !v.trim().is_empty());
            }
        }
    }
    *handle.features.write() = features.clone();

    let overview = ClusterOverview {
        cluster_id: handle.profile.id.clone(),
        name: handle.profile.name.clone(),
        online: true,
        broker_count,
        controller_id,
        topic_count,
        internal_topic_count,
        partition_count,
        under_replicated_partitions: under_replicated,
        offline_partitions: offline,
        under_min_isr_partitions: 0,
        kafka_version,
        features,
        last_refreshed_ms: chrono::Utc::now().timestamp_millis(),
    };

    *handle.overview_cache.write() = Some(overview.clone());
    Ok(overview)
}

/// Phase 1.2: List brokers with leader and replica partition counts.
pub async fn list_brokers(handle: &ClusterHandle) -> Result<Vec<BrokerInfo>> {
    let md = handle
        .metadata_consumer()
        .fetch_metadata(None, handle.timeout())
        .map_err(|e| KafkaUiError::classify_rdkafka_error(&e))?;

    let mut leader_counts: HashMap<i32, usize> = HashMap::new();
    let mut replica_counts: HashMap<i32, usize> = HashMap::new();

    for t in md.topics() {
        for p in t.partitions() {
            if p.leader() >= 0 {
                *leader_counts.entry(p.leader()).or_default() += 1;
            }
            for &r in p.replicas() {
                *replica_counts.entry(r).or_default() += 1;
            }
        }
    }

    let orig_id = md.orig_broker_id();
    let mut brokers: Vec<BrokerInfo> = md
        .brokers()
        .iter()
        .map(|b| BrokerInfo {
            id: b.id(),
            host: b.host().to_string(),
            port: b.port(),
            rack: None,
            is_controller: b.id() == orig_id,
            leader_partitions: leader_counts.get(&b.id()).copied().unwrap_or(0),
            replica_partitions: replica_counts.get(&b.id()).copied().unwrap_or(0),
        })
        .collect();
    brokers.sort_by_key(|b| b.id);
    Ok(brokers)
}

pub async fn describe_broker_configs(
    handle: &ClusterHandle,
    broker_id: i32,
) -> Result<Vec<ConfigItem>> {
    let opts = AdminOptions::new().operation_timeout(Some(handle.timeout()));
    let results = handle
        .admin()
        .describe_configs(&[ResourceSpecifier::Broker(broker_id)], &opts)
        .await
        .map_err(|e| KafkaUiError::classify_rdkafka_error(&e))?;

    extract_config_items(results)
}

pub async fn alter_broker_configs(
    writable: &WritableCluster<'_>,
    broker_id: i32,
    updates: BTreeMap<String, String>,
) -> Result<()> {
    let handle = writable.handle();
    // Preserve existing non-default entries while applying overrides safely
    let existing = describe_broker_configs(handle, broker_id)
        .await
        .unwrap_or_default();
    let mut merged: BTreeMap<String, String> = existing
        .into_iter()
        .filter(|c| !c.is_default && !c.is_read_only && !c.is_sensitive)
        .filter_map(|c| c.value.map(|v| (c.name, v)))
        .collect();
    for (k, v) in updates {
        merged.insert(k, v);
    }

    let spec = ResourceSpecifier::Broker(broker_id);
    let mut alter = AlterConfig::new(spec);
    for (k, v) in &merged {
        alter = alter.set(k.as_str(), v.as_str());
    }

    let opts = AdminOptions::new().operation_timeout(Some(handle.timeout()));
    let results = handle
        .admin()
        .alter_configs(&[alter], &opts)
        .await
        .map_err(|e| KafkaUiError::classify_rdkafka_error(&e))?;

    for res in results {
        if let Err((_spec, code)) = res {
            return Err(KafkaUiError::Kafka(format!(
                "AlterBrokerConfigs failed: {code:?}"
            )));
        }
    }
    handle.invalidate_overview_cache();
    Ok(())
}

/// How long a full topic-list snapshot is reused before re-scanning the cluster.
/// The UI refresh button bypasses it via `force_refresh`.
const TOPICS_CACHE_TTL: Duration = Duration::from_secs(15);

/// Above this many partitions we do not fall back to per-partition `fetch_watermarks`
/// (2 sequential round-trips each) when the batched ListOffsets call fails as a whole.
const WATERMARK_FALLBACK_MAX_PARTITIONS: usize = 256;

/// One batched ListOffsets lookup (`EARLIEST` = `Offset::Beginning`, `LATEST` = `Offset::End`).
///
/// librdkafka groups the partitions by leader and sends ONE request per broker, instead of
/// one blocking round-trip per partition. Partitions that error (e.g. leader unavailable)
/// are simply absent from the result.
fn list_offsets_batch(
    handle: &ClusterHandle,
    partitions: &[(&str, i32)],
    spec: Offset,
) -> Option<HashMap<(String, i32), i64>> {
    let mut tpl = TopicPartitionList::with_capacity(partitions.len());
    for &(topic, partition) in partitions {
        let _ = tpl.add_partition_offset(topic, partition, spec);
    }
    match handle
        .metadata_consumer()
        .offsets_for_times(tpl, handle.timeout())
    {
        Ok(resolved) => Some(
            resolved
                .elements()
                .into_iter()
                .filter(|e| e.error().is_ok())
                .filter_map(|e| match e.offset() {
                    Offset::Offset(o) if o >= 0 => {
                        Some(((e.topic().to_string(), e.partition()), o))
                    }
                    _ => None,
                })
                .collect(),
        ),
        Err(e) => {
            let count = partitions.len();
            tracing::warn!(error = %e, partitions = count, "Batched ListOffsets failed");
            None
        }
    }
}

/// Batched `(earliest, latest)` watermarks for many partitions: 2 ListOffsets requests per
/// leader broker in total, regardless of partition count.
pub(crate) fn fetch_watermarks_batch(
    handle: &ClusterHandle,
    partitions: &[(&str, i32)],
) -> HashMap<(String, i32), (i64, i64)> {
    if partitions.is_empty() {
        return HashMap::new();
    }
    let earliest = list_offsets_batch(handle, partitions, Offset::Beginning);
    let latest = list_offsets_batch(handle, partitions, Offset::End);

    if let (Some(earliest), Some(latest)) = (earliest, latest) {
        return earliest
            .into_iter()
            .filter_map(|(k, low)| latest.get(&k).map(|&high| (k, (low, high))))
            .collect();
    }
    fetch_watermarks_fallback(handle, partitions)
}

/// Degraded path (a whole batched call failed): per-partition lookup, only for small sets so
/// a broken broker cannot turn one screen into thousands of sequential round-trips.
fn fetch_watermarks_fallback(
    handle: &ClusterHandle,
    partitions: &[(&str, i32)],
) -> HashMap<(String, i32), (i64, i64)> {
    let mut out = HashMap::new();
    if partitions.len() > WATERMARK_FALLBACK_MAX_PARTITIONS {
        return out;
    }
    let consumer = handle.metadata_consumer();
    for &(topic, partition) in partitions {
        if let Ok(wm) = consumer.fetch_watermarks(topic, partition, Duration::from_secs(3)) {
            out.insert((topic.to_string(), partition), wm);
        }
    }
    out
}

/// Batched LATEST offsets only (used for consumer-group lag).
pub(crate) fn fetch_end_offsets_batch(
    handle: &ClusterHandle,
    partitions: &[(&str, i32)],
) -> HashMap<(String, i32), i64> {
    if partitions.is_empty() {
        return HashMap::new();
    }
    if let Some(latest) = list_offsets_batch(handle, partitions, Offset::End) {
        return latest;
    }
    fetch_watermarks_fallback(handle, partitions)
        .into_iter()
        .map(|(k, (_, high))| (k, high))
        .collect()
}

/// Scan the whole cluster once: 1 Metadata request + batched ListOffsets.
fn scan_all_topic_summaries(handle: &ClusterHandle) -> Result<Vec<TopicSummary>> {
    let md = handle
        .metadata_consumer()
        .fetch_metadata(None, handle.timeout())
        .map_err(|e| KafkaUiError::classify_rdkafka_error(&e))?;

    let all_partitions: Vec<(&str, i32)> = md
        .topics()
        .iter()
        .flat_map(|t| t.partitions().iter().map(move |p| (t.name(), p.id())))
        .collect();
    let watermarks = fetch_watermarks_batch(handle, &all_partitions);

    let mut topics: Vec<TopicSummary> = md
        .topics()
        .iter()
        .map(|t| {
            let parts = t.partitions();
            let estimated_total = parts
                .iter()
                .filter_map(|p| watermarks.get(&(t.name().to_string(), p.id())))
                .fold(0i64, |acc, (low, high)| acc.saturating_add((high - low).max(0)));
            TopicSummary {
                name: t.name().to_string(),
                is_internal: is_internal_topic(t.name()),
                partition_count: parts.len(),
                replication_factor: parts.first().map(|p| p.replicas().len()).unwrap_or(0),
                under_replicated_partitions: parts
                    .iter()
                    .filter(|p| p.isr().len() < p.replicas().len())
                    .count(),
                offline_partitions: parts.iter().filter(|p| p.leader() < 0).count(),
                estimated_messages: estimated_total.to_string(),
                size_bytes: None,
                cleanup_policy: None,
            }
        })
        .collect();
    topics.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(topics)
}

/// Phase 1.3: List topics with optional fuzzy search (nucleo-matcher) and internal topic toggle.
///
/// The expensive cluster scan is cached on the `ClusterHandle` for `TOPICS_CACHE_TTL`;
/// search and the internal toggle only filter that snapshot (sub-millisecond).
pub async fn list_topics(
    handle: &ClusterHandle,
    search: Option<&str>,
    include_internal: bool,
    force_refresh: bool,
) -> Result<Vec<TopicSummary>> {
    let cached = if force_refresh {
        None
    } else {
        handle
            .topics_cache
            .read()
            .as_ref()
            .filter(|(at, _)| at.elapsed() < TOPICS_CACHE_TTL)
            .map(|(_, list)| Arc::clone(list))
    };
    let all = match cached {
        Some(list) => list,
        None => {
            let list = Arc::new(scan_all_topic_summaries(handle)?);
            *handle.topics_cache.write() = Some((Instant::now(), Arc::clone(&list)));
            list
        }
    };

    let visible = all.iter().filter(|t| include_internal || !t.is_internal);

    // Apply fast fuzzy search using nucleo-matcher (handles 10,000+ topics in < 5ms)
    if let Some(q) = search.map(str::trim).filter(|s| !s.is_empty()) {
        let mut matcher = Matcher::new(MatcherConfig::DEFAULT);
        let pattern = Pattern::parse(q, CaseMatching::Ignore, Normalization::Smart);
        let mut buf = Vec::new();
        let mut scored: Vec<(u32, &TopicSummary)> = visible
            .filter_map(|t| {
                let hay = Utf32Str::new(&t.name, &mut buf);
                pattern.score(hay, &mut matcher).map(|score| (score, t))
            })
            .collect();
        scored.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.name.cmp(&b.1.name)));
        return Ok(scored.into_iter().map(|(_, t)| t.clone()).collect());
    }

    // Snapshot is already sorted by name.
    Ok(visible.cloned().collect())
}

pub async fn get_topic_details(handle: &ClusterHandle, topic_name: &str) -> Result<TopicDetails> {
    let timeout = handle.timeout();
    let consumer = handle.metadata_consumer();
    let md = consumer
        .fetch_metadata(Some(topic_name), timeout)
        .map_err(|e| KafkaUiError::classify_rdkafka_error(&e))?;

    let topic_md = md
        .topics()
        .iter()
        .find(|t| t.name() == topic_name)
        .ok_or_else(|| KafkaUiError::Kafka(format!("Topic '{topic_name}' not found")))?;

    let topic_partitions: Vec<(&str, i32)> = topic_md
        .partitions()
        .iter()
        .map(|p| (topic_name, p.id()))
        .collect();
    let watermarks = fetch_watermarks_batch(handle, &topic_partitions);

    let mut partitions = Vec::new();
    let mut estimated_total: i64 = 0;
    let mut under_replicated = 0usize;
    let mut offline = 0usize;

    for p in topic_md.partitions() {
        let replicas: Vec<i32> = p.replicas().to_vec();
        let isr: Vec<i32> = p.isr().to_vec();
        let isr_set: HashSet<i32> = isr.iter().copied().collect();
        let out_of_sync: Vec<i32> = replicas
            .iter()
            .copied()
            .filter(|r| !isr_set.contains(r))
            .collect();
        if !out_of_sync.is_empty() {
            under_replicated += 1;
        }
        if p.leader() < 0 {
            offline += 1;
        }
        let (low, high) = watermarks
            .get(&(topic_name.to_string(), p.id()))
            .copied()
            .unwrap_or((0, 0));
        let est = (high - low).max(0);
        estimated_total = estimated_total.saturating_add(est);

        partitions.push(PartitionInfo {
            partition: p.id(),
            leader: p.leader(),
            replicas,
            isr,
            out_of_sync_replicas: out_of_sync,
            earliest_offset: low.to_string(),
            latest_offset: high.to_string(),
            estimated_messages: est.to_string(),
        });
    }
    partitions.sort_by_key(|p| p.partition);

    let configs = describe_topic_configs(handle, topic_name)
        .await
        .unwrap_or_default();
    let cleanup_policy = configs
        .iter()
        .find(|c| c.name == "cleanup.policy")
        .and_then(|c| c.value.clone());

    let summary = TopicSummary {
        name: topic_name.to_string(),
        is_internal: is_internal_topic(topic_name),
        partition_count: partitions.len(),
        replication_factor: partitions.first().map(|p| p.replicas.len()).unwrap_or(0),
        under_replicated_partitions: under_replicated,
        offline_partitions: offline,
        estimated_messages: estimated_total.to_string(),
        size_bytes: None,
        cleanup_policy,
    };

    Ok(TopicDetails {
        summary,
        partitions,
        configs,
    })
}

pub async fn describe_topic_configs(
    handle: &ClusterHandle,
    topic_name: &str,
) -> Result<Vec<ConfigItem>> {
    let opts = AdminOptions::new().operation_timeout(Some(handle.timeout()));
    let results = handle
        .admin()
        .describe_configs(&[ResourceSpecifier::Topic(topic_name)], &opts)
        .await
        .map_err(|e| KafkaUiError::classify_rdkafka_error(&e))?;

    extract_config_items(results)
}

pub async fn create_topic(
    writable: &WritableCluster<'_>,
    req: &CreateTopicRequest,
) -> Result<TopicDetails> {
    let handle = writable.handle();
    if req.name.trim().is_empty() {
        return Err(KafkaUiError::Validation(
            "Topic name cannot be empty".into(),
        ));
    }
    if req.partitions < 1 {
        return Err(KafkaUiError::Validation(
            "Partition count must be >= 1".into(),
        ));
    }
    if req.replication_factor < 1 {
        return Err(KafkaUiError::Validation(
            "Replication factor must be >= 1".into(),
        ));
    }

    let mut new_topic = NewTopic::new(
        &req.name,
        req.partitions,
        TopicReplication::Fixed(req.replication_factor),
    );
    for (k, v) in &req.configs {
        new_topic = new_topic.set(k.as_str(), v.as_str());
    }

    let opts = AdminOptions::new().operation_timeout(Some(handle.timeout()));
    let results = handle
        .admin()
        .create_topics(&[new_topic], &opts)
        .await
        .map_err(|e| KafkaUiError::classify_rdkafka_error(&e))?;

    for res in results {
        if let Err((name, code)) = res {
            return Err(KafkaUiError::Kafka(format!(
                "Failed to create topic '{name}': {code:?}"
            )));
        }
    }
    handle.invalidate_overview_cache();

    // Retry load after creation until partition metadata propagates
    for _ in 0..5 {
        if let Ok(details) = get_topic_details(handle, &req.name).await {
            if details.summary.partition_count > 0 {
                return Ok(details);
            }
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    get_topic_details(handle, &req.name).await
}

pub async fn delete_topic(writable: &WritableCluster<'_>, topic_name: &str) -> Result<()> {
    let handle = writable.handle();
    let opts = AdminOptions::new().operation_timeout(Some(handle.timeout()));
    let results = handle
        .admin()
        .delete_topics(&[topic_name], &opts)
        .await
        .map_err(|e| KafkaUiError::classify_rdkafka_error(&e))?;

    for res in results {
        if let Err((name, code)) = res {
            return Err(KafkaUiError::Kafka(format!(
                "Failed to delete topic '{name}': {code:?}"
            )));
        }
    }
    handle.invalidate_overview_cache();
    Ok(())
}

pub async fn increase_partitions(
    writable: &WritableCluster<'_>,
    topic_name: &str,
    new_total_partitions: usize,
) -> Result<()> {
    let handle = writable.handle();
    let details = get_topic_details(handle, topic_name).await?;
    if new_total_partitions <= details.summary.partition_count {
        return Err(KafkaUiError::Validation(format!(
            "New partition count ({new_total_partitions}) must be greater than current count ({})",
            details.summary.partition_count
        )));
    }

    let spec = NewPartitions::new(topic_name, new_total_partitions);
    let opts = AdminOptions::new().operation_timeout(Some(handle.timeout()));
    let results = handle
        .admin()
        .create_partitions(&[spec], &opts)
        .await
        .map_err(|e| KafkaUiError::classify_rdkafka_error(&e))?;

    for res in results {
        if let Err((name, code)) = res {
            return Err(KafkaUiError::Kafka(format!(
                "Failed to increase partitions for '{name}': {code:?}"
            )));
        }
    }
    handle.invalidate_overview_cache();
    Ok(())
}

pub async fn alter_topic_configs(
    writable: &WritableCluster<'_>,
    topic_name: &str,
    updates: BTreeMap<String, String>,
) -> Result<()> {
    let handle = writable.handle();
    validate_topic_configs(&updates)?;

    let existing = describe_topic_configs(handle, topic_name)
        .await
        .unwrap_or_default();
    let mut merged: BTreeMap<String, String> = existing
        .into_iter()
        .filter(|c| !c.is_default && !c.is_read_only && !c.is_sensitive)
        .filter_map(|c| c.value.map(|v| (c.name, v)))
        .collect();
    for (k, v) in updates {
        if v.is_empty() {
            merged.remove(&k);
        } else {
            merged.insert(k, v);
        }
    }

    let mut alter = AlterConfig::new(ResourceSpecifier::Topic(topic_name));
    for (k, v) in &merged {
        alter = alter.set(k.as_str(), v.as_str());
    }

    let opts = AdminOptions::new().operation_timeout(Some(handle.timeout()));
    let results = handle
        .admin()
        .alter_configs(&[alter], &opts)
        .await
        .map_err(|e| KafkaUiError::classify_rdkafka_error(&e))?;

    for res in results {
        if let Err((_spec, code)) = res {
            return Err(KafkaUiError::Kafka(format!(
                "AlterTopicConfigs failed: {code:?}"
            )));
        }
    }
    Ok(())
}

/// Clone topic structure & overridden configs (no message data copied).
pub async fn clone_topic(
    writable: &WritableCluster<'_>,
    source_topic: &str,
    new_topic_name: &str,
) -> Result<TopicDetails> {
    let details = get_topic_details(writable.handle(), source_topic).await?;
    let configs: BTreeMap<String, String> = details
        .configs
        .into_iter()
        .filter(|c| !c.is_default && !c.is_read_only)
        .filter_map(|c| c.value.map(|v| (c.name, v)))
        .collect();

    create_topic(
        writable,
        &CreateTopicRequest {
            name: new_topic_name.to_string(),
            partitions: details.summary.partition_count as i32,
            replication_factor: details.summary.replication_factor.max(1) as i32,
            configs,
        },
    )
    .await
}

/// Recreate topic (delete + retry create up to 15 x 1s).
/// This is the only way to wipe a `cleanup.policy=compact` topic.
pub async fn recreate_topic(
    writable: &WritableCluster<'_>,
    topic_name: &str,
) -> Result<TopicDetails> {
    let details = get_topic_details(writable.handle(), topic_name).await?;
    let configs: BTreeMap<String, String> = details
        .configs
        .into_iter()
        .filter(|c| !c.is_default && !c.is_read_only)
        .filter_map(|c| c.value.map(|v| (c.name, v)))
        .collect();

    let req = CreateTopicRequest {
        name: topic_name.to_string(),
        partitions: details.summary.partition_count as i32,
        replication_factor: details.summary.replication_factor.max(1) as i32,
        configs,
    };

    delete_topic(writable, topic_name).await?;

    let mut last_err = KafkaUiError::Kafka("Recreate topic timed out".into());
    for _ in 0..15 {
        tokio::time::sleep(Duration::from_secs(1)).await;
        match create_topic(writable, &req).await {
            Ok(created) => return Ok(created),
            Err(e) => last_err = e,
        }
    }
    Err(last_err)
}

/// Balanced Replication Factor reassignment planner (validates `1 <= target_rf <= broker_count`).
pub fn plan_balanced_rf_assignment(
    current_partitions: &[PartitionInfo],
    broker_ids: &[i32],
    target_rf: usize,
) -> Result<BTreeMap<i32, Vec<i32>>> {
    if target_rf == 0 || target_rf > broker_ids.len() {
        return Err(KafkaUiError::Validation(format!(
            "Target replication factor ({target_rf}) must be between 1 and broker count ({})",
            broker_ids.len()
        )));
    }
    let mut broker_load: HashMap<i32, usize> = broker_ids.iter().map(|&b| (b, 0)).collect();
    for p in current_partitions {
        for &r in &p.replicas {
            *broker_load.entry(r).or_default() += 1;
        }
    }

    let mut plan = BTreeMap::new();
    for p in current_partitions {
        let mut replicas = p.replicas.clone();
        if replicas.len() > target_rf {
            replicas.truncate(target_rf);
        } else {
            while replicas.len() < target_rf {
                let next_broker = broker_ids
                    .iter()
                    .copied()
                    .filter(|b| !replicas.contains(b))
                    .min_by_key(|b| broker_load.get(b).copied().unwrap_or(0))
                    .ok_or_else(|| {
                        KafkaUiError::Validation("Not enough distinct brokers".into())
                    })?;
                replicas.push(next_broker);
                *broker_load.entry(next_broker).or_default() += 1;
            }
        }
        plan.insert(p.partition, replicas);
    }
    Ok(plan)
}

fn validate_topic_configs(updates: &BTreeMap<String, String>) -> Result<()> {
    for (k, v) in updates {
        if v.is_empty() {
            continue;
        }
        match k.as_str() {
            "retention.ms" | "retention.bytes" | "segment.ms" | "segment.bytes"
            | "max.message.bytes" => {
                v.parse::<i64>().map_err(|_| {
                    KafkaUiError::Validation(format!(
                        "Config '{k}' requires an integer value, got '{v}'"
                    ))
                })?;
            }
            "min.insync.replicas" => {
                let n: i32 = v.parse().map_err(|_| {
                    KafkaUiError::Validation(format!("Config '{k}' must be a positive integer"))
                })?;
                if n < 1 {
                    return Err(KafkaUiError::Validation(
                        "min.insync.replicas must be >= 1".into(),
                    ));
                }
            }
            _ => {}
        }
    }
    Ok(())
}

fn extract_config_items(
    results: Vec<rdkafka::admin::ConfigResourceResult>,
) -> Result<Vec<ConfigItem>> {
    let mut items = Vec::new();
    for res in results {
        let resource =
            res.map_err(|code| KafkaUiError::Kafka(format!("DescribeConfigs failed: {code:?}")))?;
        for entry in resource.entries {
            items.push(map_config_entry(&entry));
        }
    }
    items.sort_by(|a, b| {
        a.is_default
            .cmp(&b.is_default)
            .then_with(|| a.name.cmp(&b.name))
    });
    Ok(items)
}

fn map_config_entry(e: &ConfigEntry) -> ConfigItem {
    let source = match e.source {
        ConfigSource::DynamicTopic => "DYNAMIC_TOPIC_CONFIG",
        ConfigSource::DynamicBroker => "DYNAMIC_BROKER_CONFIG",
        ConfigSource::DynamicDefaultBroker => "DYNAMIC_DEFAULT_BROKER_CONFIG",
        ConfigSource::StaticBroker => "STATIC_BROKER_CONFIG",
        ConfigSource::Default => "DEFAULT_CONFIG",
        _ => "UNKNOWN",
    };
    let value = e.value.as_deref().map(|v| sanitize_value(&e.name, v));
    ConfigItem {
        name: e.name.clone(),
        value,
        is_default: e.is_default,
        is_read_only: e.is_read_only,
        is_sensitive: e.is_sensitive,
        source: source.to_string(),
    }
}

// ============================================================================
// Phase 2.3: ACLs (with Presets & CSV Diff/Sync) and SCRAM Users
// ============================================================================

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AclBinding {
    pub principal: String,
    pub host: String,
    pub resource_type: String,
    pub resource_name: String,
    pub pattern_type: String,
    pub operation: String,
    pub permission: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AclPresetRequest {
    pub preset: String, // "consumer" | "producer" | "streams"
    pub principal: String,
    pub host: String,
    pub topic: String,
    pub topic_pattern_type: String, // "LITERAL" | "PREFIXED"
    pub consumer_group: Option<String>,
    pub group_pattern_type: Option<String>,
    pub transactional_id: Option<String>,
    pub idempotent: bool,
    pub application_id: Option<String>,
}

/// Generate ACL presets for Consumer, Producer, and Kafka Streams Apps.
pub fn expand_acl_preset(req: &AclPresetRequest) -> Result<Vec<AclBinding>> {
    let host = if req.host.trim().is_empty() {
        "*".to_string()
    } else {
        req.host.clone()
    };
    let topic_pat = if req.topic_pattern_type.is_empty() {
        "LITERAL".to_string()
    } else {
        req.topic_pattern_type.to_uppercase()
    };

    let mk = |rt: &str, rn: &str, pt: &str, op: &str| AclBinding {
        principal: req.principal.clone(),
        host: host.clone(),
        resource_type: rt.to_string(),
        resource_name: rn.to_string(),
        pattern_type: pt.to_string(),
        operation: op.to_string(),
        permission: "ALLOW".to_string(),
    };

    let mut bindings = Vec::new();
    match req.preset.to_ascii_lowercase().as_str() {
        "consumer" => {
            bindings.push(mk("TOPIC", &req.topic, &topic_pat, "READ"));
            bindings.push(mk("TOPIC", &req.topic, &topic_pat, "DESCRIBE"));
            if let Some(group) = &req.consumer_group {
                let gpat = req
                    .group_pattern_type
                    .as_deref()
                    .unwrap_or("LITERAL")
                    .to_uppercase();
                bindings.push(mk("GROUP", group, &gpat, "READ"));
            }
        }
        "producer" => {
            bindings.push(mk("TOPIC", &req.topic, &topic_pat, "WRITE"));
            bindings.push(mk("TOPIC", &req.topic, &topic_pat, "DESCRIBE"));
            if let Some(txn) = &req.transactional_id {
                if !txn.is_empty() {
                    bindings.push(mk("TRANSACTIONAL_ID", txn, "LITERAL", "WRITE"));
                    bindings.push(mk("TRANSACTIONAL_ID", txn, "LITERAL", "DESCRIBE"));
                }
            }
            if req.idempotent {
                bindings.push(mk(
                    "CLUSTER",
                    "kafka-cluster",
                    "LITERAL",
                    "IDEMPOTENT_WRITE",
                ));
            }
        }
        "streams" => {
            let app_id = req.application_id.as_deref().ok_or_else(|| {
                KafkaUiError::Validation(
                    "applicationId is required for Kafka Streams preset".into(),
                )
            })?;
            bindings.push(mk("TOPIC", &req.topic, &topic_pat, "READ"));
            bindings.push(mk("TOPIC", &req.topic, &topic_pat, "WRITE"));
            bindings.push(mk("TOPIC", &req.topic, &topic_pat, "DESCRIBE"));
            bindings.push(mk("GROUP", app_id, "PREFIXED", "READ"));
            bindings.push(mk("TOPIC", app_id, "PREFIXED", "ALL"));
            bindings.push(mk("TOPIC", app_id, "PREFIXED", "CREATE"));
        }
        other => {
            return Err(KafkaUiError::Validation(format!(
                "Unknown ACL preset '{other}'. Expected consumer, producer, or streams."
            )));
        }
    }
    Ok(bindings)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AclCsvSyncDiff {
    pub to_create: Vec<AclBinding>,
    pub to_delete: Vec<AclBinding>,
    pub unchanged: usize,
}

pub fn export_acls_csv(acls: &[AclBinding]) -> Result<String> {
    let mut wtr = csv::Writer::from_writer(Vec::new());
    wtr.write_record([
        "Principal",
        "ResourceType",
        "PatternType",
        "ResourceName",
        "Operation",
        "Permission",
        "Host",
    ])
    .map_err(|e| KafkaUiError::Kafka(e.to_string()))?;

    for a in acls {
        wtr.write_record([
            &a.principal,
            &a.resource_type,
            &a.pattern_type,
            &a.resource_name,
            &a.operation,
            &a.permission,
            &a.host,
        ])
        .map_err(|e| KafkaUiError::Kafka(e.to_string()))?;
    }
    let bytes = wtr
        .into_inner()
        .map_err(|e| KafkaUiError::Kafka(e.to_string()))?;
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

pub fn parse_acls_csv(csv_content: &str) -> Result<Vec<AclBinding>> {
    let mut rdr = csv::ReaderBuilder::new()
        .trim(csv::Trim::All)
        .from_reader(csv_content.as_bytes());
    let mut out = Vec::new();
    for rec in rdr.records() {
        let r = rec.map_err(|e| KafkaUiError::Validation(format!("Invalid ACL CSV: {e}")))?;
        if r.len() < 7 {
            return Err(KafkaUiError::Validation(
                "ACL CSV row must have 7 columns: Principal,ResourceType,PatternType,ResourceName,Operation,Permission,Host".into(),
            ));
        }
        out.push(AclBinding {
            principal: r[0].to_string(),
            resource_type: r[1].to_uppercase(),
            pattern_type: r[2].to_uppercase(),
            resource_name: r[3].to_string(),
            operation: r[4].to_uppercase(),
            permission: r[5].to_uppercase(),
            host: r[6].to_string(),
        });
    }
    Ok(out)
}

pub fn diff_acls_for_sync(current: &[AclBinding], desired: &[AclBinding]) -> AclCsvSyncDiff {
    let cur_set: HashSet<&AclBinding> = current.iter().collect();
    let des_set: HashSet<&AclBinding> = desired.iter().collect();

    let to_create: Vec<AclBinding> = desired
        .iter()
        .filter(|a| !cur_set.contains(a))
        .cloned()
        .collect();
    let to_delete: Vec<AclBinding> = current
        .iter()
        .filter(|a| !des_set.contains(a))
        .cloned()
        .collect();
    let unchanged = current.iter().filter(|a| des_set.contains(a)).count();

    AclCsvSyncDiff {
        to_create,
        to_delete,
        unchanged,
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScramUserInfo {
    pub username: String,
    pub mechanisms: Vec<ScramMechanismInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScramMechanismInfo {
    pub mechanism: String,
    pub iterations: i32,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn acl_presets_and_csv_sync_diff() {
        let preset = AclPresetRequest {
            preset: "consumer".into(),
            principal: "User:alice".into(),
            host: "*".into(),
            topic: "orders".into(),
            topic_pattern_type: "LITERAL".into(),
            consumer_group: Some("order-workers".into()),
            group_pattern_type: Some("LITERAL".into()),
            transactional_id: None,
            idempotent: false,
            application_id: None,
        };
        let bindings = expand_acl_preset(&preset).unwrap();
        assert_eq!(bindings.len(), 3);

        let csv_str = export_acls_csv(&bindings).unwrap();
        let reparsed = parse_acls_csv(&csv_str).unwrap();
        assert_eq!(reparsed, bindings);

        let diff = diff_acls_for_sync(&bindings[..2], &bindings[1..]);
        assert_eq!(diff.to_create.len(), 1);
        assert_eq!(diff.to_delete.len(), 1);
        assert_eq!(diff.unchanged, 1);
    }

    #[test]
    fn balanced_rf_planner_distributes_replicas() {
        let partitions = vec![
            PartitionInfo {
                partition: 0,
                leader: 1,
                replicas: vec![1],
                isr: vec![1],
                out_of_sync_replicas: vec![],
                earliest_offset: "0".into(),
                latest_offset: "10".into(),
                estimated_messages: "10".into(),
            },
            PartitionInfo {
                partition: 1,
                leader: 2,
                replicas: vec![2],
                isr: vec![2],
                out_of_sync_replicas: vec![],
                earliest_offset: "0".into(),
                latest_offset: "10".into(),
                estimated_messages: "10".into(),
            },
        ];
        let plan = plan_balanced_rf_assignment(&partitions, &[1, 2, 3], 2).unwrap();
        assert_eq!(plan[&0].len(), 2);
        assert_eq!(plan[&1].len(), 2);
        assert!(plan[&0].contains(&1));
        assert!(plan[&1].contains(&2));
    }
}
