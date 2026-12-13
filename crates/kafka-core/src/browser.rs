use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::{BufWriter, Write};
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::Engine;
use lru::LruCache;
use parking_lot::Mutex;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::message::{Headers, Message, Timestamp};
use rdkafka::{Offset, TopicPartitionList};
use serde::{Deserialize, Serialize};
use serde_engine::{decode_bytes, PayloadFormat, SchemaResolver, SerdeContext, TargetPart};
use tokio_util::sync::CancellationToken;

use crate::cluster::{build_rdkafka_config, ClusterHandle};
use crate::error::{KafkaUiError, Result};
use crate::filter::{CompiledFilter, FilterRecord, MessageFilterSpec};
use crate::ssh_tunnel::BrokerRewriteContext;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum PollingMode {
    Earliest,
    Latest,
    FromOffset,
    ToOffset,
    FromTimestamp,
    ToTimestamp,
    Tailing,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BrowseRequest {
    pub topic: String,
    pub mode: PollingMode,
    #[serde(default = "default_page_size")]
    pub page_size: usize,
    #[serde(default)]
    pub partitions: Vec<i32>,
    /// Partition -> offset map (as strings for 64-bit safety) for FROM_OFFSET / TO_OFFSET
    #[serde(default)]
    pub partition_offsets: BTreeMap<i32, String>,
    /// Timestamp in epoch millis (as string) for FROM_TIMESTAMP / TO_TIMESTAMP
    pub timestamp_ms: Option<String>,
    pub cursor_id: Option<String>,
    #[serde(default)]
    pub filter: MessageFilterSpec,
    #[serde(default = "default_serde")]
    pub key_serde: String,
    #[serde(default = "default_serde")]
    pub value_serde: String,
    #[serde(default = "default_isolation")]
    pub isolation_level: String,
    #[serde(default = "default_truncate")]
    pub value_truncate_bytes: usize,
    #[serde(default = "default_max_scan_messages")]
    pub max_scan_messages: usize,
    #[serde(default = "default_max_scan_ms")]
    pub max_scan_ms: u64,
}

fn default_page_size() -> usize {
    100
}
fn default_serde() -> String {
    "auto".to_string()
}
fn default_isolation() -> String {
    "read_uncommitted".to_string()
}
fn default_truncate() -> usize {
    65_536
}
fn default_max_scan_messages() -> usize {
    100_000
}
fn default_max_scan_ms() -> u64 {
    30_000
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MessageHeaderDto {
    pub key: String,
    pub value: Option<String>,
    pub is_binary: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KafkaMessageDto {
    pub partition: i32,
    pub offset: String,
    pub timestamp_ms: String,
    pub timestamp_type: String,
    pub key: Option<String>,
    pub key_format: PayloadFormat,
    pub key_serde: String,
    pub key_size: usize,
    pub key_schema_id: Option<u32>,
    pub value: Option<String>,
    pub value_format: PayloadFormat,
    pub value_serde: String,
    pub value_size: usize,
    pub value_schema_id: Option<u32>,
    pub value_truncated: bool,
    pub headers: Vec<MessageHeaderDto>,
    pub headers_size: usize,
    pub warning: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum MessageStreamEvent {
    Phase {
        stream_id: String,
        name: String,
    },
    Messages {
        stream_id: String,
        messages: Vec<KafkaMessageDto>,
    },
    Consuming {
        stream_id: String,
        bytes_consumed: String,
        messages_consumed: String,
        matched_count: String,
        elapsed_ms: String,
        filter_apply_errors: String,
        msg_per_sec: f64,
    },
    Done {
        stream_id: String,
        next_cursor: Option<String>,
        reached_scan_limit: bool,
    },
    Error {
        stream_id: String,
        error: crate::error::UiErrorPayload,
    },
}

#[derive(Debug, Clone)]
pub struct StoredCursor {
    pub topic: String,
    pub next_mode: PollingMode,
    pub partition_offsets: BTreeMap<i32, i64>,
}

/// Bounded LRU cursor store for message pagination.
pub struct CursorStore {
    inner: Mutex<LruCache<String, StoredCursor>>,
}

impl CursorStore {
    pub fn new(capacity: usize) -> Self {
        Self {
            inner: Mutex::new(LruCache::new(NonZeroUsize::new(capacity.max(16)).unwrap())),
        }
    }

    pub fn save(&self, cursor: StoredCursor) -> String {
        let id = uuid::Uuid::new_v4().to_string();
        self.inner.lock().put(id.clone(), cursor);
        id
    }

    pub fn get(&self, id: &str) -> Option<StoredCursor> {
        self.inner.lock().get(id).cloned()
    }
}

/// Common default `group.id` used by the read-only Message Browser consumer
/// when not overridden via cluster `advanced_properties`.
pub const DEFAULT_BROWSER_GROUP_ID: &str = "kafka-ui-browser";

/// Build a strictly NON-WRITING Message Browser consumer:
/// - `enable.auto.commit = false`
/// - `enable.auto.offset.store = false`
/// - `allow.auto.create.topics = false`
/// - Uses a common `group.id` (`DEFAULT_BROWSER_GROUP_ID`, unless already configured via
///   advanced properties) because librdkafka's high-level `assign()` API requires a non-empty
///   `group.id` to initialize its internal consumer state machine (otherwise `assign()` fails
///   with `Subscription error: Local: Unknown group`).
/// - NEVER calls `subscribe()` or `commit()`, ONLY `assign()` with explicit offsets,
///   so no consumer group is joined or committed on the broker.
pub fn create_readonly_browser_consumer(
    handle: &ClusterHandle,
    isolation_level: &str,
) -> Result<BaseConsumer<BrokerRewriteContext>> {
    let mut cfg = build_rdkafka_config(&handle.profile, handle.secrets(), "browser")?;
    let has_group_id = cfg
        .get("group.id")
        .is_some_and(|g| !g.trim().is_empty());
    if !has_group_id {
        cfg.set("group.id", DEFAULT_BROWSER_GROUP_ID);
    }
    cfg.set("enable.auto.commit", "false");
    cfg.set("enable.auto.offset.store", "false");
    cfg.set("allow.auto.create.topics", "false");
    cfg.set("enable.partition.eof", "false");
    cfg.set(
        "isolation.level",
        if isolation_level == "read_committed" {
            "read_committed"
        } else {
            "read_uncommitted"
        },
    );
    cfg.create_with_context(handle.rewrite_context())
        .map_err(|e| KafkaUiError::classify_rdkafka_error(&e))
}

/// Pure function implementing backward per-partition step range calculation
/// (exposed for property-based tests with `proptest`).
pub fn compute_backward_ranges(
    partition_bounds: &[(i32, i64, i64)], // (partition, begin, current_to)
    remaining_needed: usize,
) -> Vec<(i32, i64, i64)> {
    let active: Vec<_> = partition_bounds
        .iter()
        .copied()
        .filter(|&(_, begin, to)| to > begin)
        .collect();
    if active.is_empty() || remaining_needed == 0 {
        return Vec::new();
    }
    let per_partition = ((remaining_needed as f64) / (active.len() as f64)).ceil() as i64;
    let step = per_partition.max(1);
    active
        .into_iter()
        .map(|(p, begin, to)| {
            let from = (to - step).max(begin);
            (p, from, to)
        })
        .collect()
}

/// Clamp user-supplied offset to `[begin, end]`.
pub fn clamp_offset(offset: i64, begin: i64, end: i64) -> i64 {
    offset.clamp(begin, end)
}

/// Sort messages preserving offset order within the same partition, merging across partitions by timestamp.
pub fn sort_messages_for_sending(messages: &mut [KafkaMessageDto], descending: bool) {
    messages.sort_by(|a, b| {
        if a.partition == b.partition {
            let oa = a.offset.parse::<i64>().unwrap_or(0);
            let ob = b.offset.parse::<i64>().unwrap_or(0);
            if descending {
                ob.cmp(&oa)
            } else {
                oa.cmp(&ob)
            }
        } else {
            let ta = a.timestamp_ms.parse::<i64>().unwrap_or(0);
            let tb = b.timestamp_ms.parse::<i64>().unwrap_or(0);
            if descending {
                tb.cmp(&ta)
            } else {
                ta.cmp(&tb)
            }
        }
    });
}

/// Stream messages with batching (100ms or 500 msgs), Rust-side filtering, value truncation,
/// per-cluster polling throttling, cursor tracking, and Pause/Cancel support.
#[allow(clippy::too_many_arguments)]
pub async fn stream_messages<F>(
    handle: Arc<ClusterHandle>,
    stream_id: String,
    mut req: BrowseRequest,
    cursors: Arc<CursorStore>,
    schema_resolver: Option<Arc<dyn SchemaResolver>>,
    cancel: CancellationToken,
    paused: Arc<AtomicBool>,
    mut emit: F,
) where
    F: FnMut(MessageStreamEvent) + Send + 'static,
{
    emit(MessageStreamEvent::Phase {
        stream_id: stream_id.clone(),
        name: "Creating read-only browser consumer".to_string(),
    });

    // Resolve cursor if provided
    if let Some(cid) = &req.cursor_id {
        if let Some(stored) = cursors.get(cid) {
            req.mode = stored.next_mode;
            req.partition_offsets = stored
                .partition_offsets
                .into_iter()
                .map(|(p, o)| (p, o.to_string()))
                .collect();
        }
    }

    let filter = match CompiledFilter::compile(&req.filter) {
        Ok(f) => f,
        Err(e) => {
            emit(MessageStreamEvent::Error {
                stream_id,
                error: e.to_ui_payload(),
            });
            return;
        }
    };

    let consumer = match create_readonly_browser_consumer(&handle, &req.isolation_level) {
        Ok(c) => c,
        Err(e) => {
            emit(MessageStreamEvent::Error {
                stream_id,
                error: e.to_ui_payload(),
            });
            return;
        }
    };

    let timeout = handle.timeout();
    let md = match consumer.fetch_metadata(Some(&req.topic), timeout) {
        Ok(m) => m,
        Err(e) => {
            emit(MessageStreamEvent::Error {
                stream_id,
                error: KafkaUiError::classify_rdkafka_error(&e).to_ui_payload(),
            });
            return;
        }
    };

    let Some(topic_md) = md.topics().iter().find(|t| t.name() == req.topic) else {
        emit(MessageStreamEvent::Error {
            stream_id,
            error: KafkaUiError::Kafka(format!("Topic '{}' not found", req.topic)).to_ui_payload(),
        });
        return;
    };

    let all_partitions: Vec<i32> = if req.partitions.is_empty() {
        topic_md.partitions().iter().map(|p| p.id()).collect()
    } else {
        req.partitions.clone()
    };

    emit(MessageStreamEvent::Phase {
        stream_id: stream_id.clone(),
        name: format!("Resolving offsets for {} partitions", all_partitions.len()),
    });

    // Discover real begin (using offsets_for_times(0) fallback to watermarks) and end offsets
    let mut bounds: BTreeMap<i32, (i64, i64)> = BTreeMap::new();
    let mut ts_zero_tpl = TopicPartitionList::new();
    for &p in &all_partitions {
        let _ = ts_zero_tpl.add_partition_offset(&req.topic, p, Offset::Offset(0));
    }
    let offsets_for_zero = consumer
        .offsets_for_times(ts_zero_tpl, Duration::from_secs(3))
        .ok();

    for &p in &all_partitions {
        if let Ok((low, high)) = consumer.fetch_watermarks(&req.topic, p, Duration::from_secs(3)) {
            let real_low = offsets_for_zero
                .as_ref()
                .and_then(|tpl| tpl.find_partition(&req.topic, p))
                .and_then(|elem| match elem.offset() {
                    Offset::Offset(o) if o >= low && o <= high => Some(o),
                    _ => None,
                })
                .unwrap_or(low);

            if req.mode == PollingMode::Tailing || real_low < high {
                bounds.insert(p, (real_low, high));
            }
        }
    }

    if bounds.is_empty() && req.mode != PollingMode::Tailing {
        emit(MessageStreamEvent::Done {
            stream_id,
            next_cursor: None,
            reached_scan_limit: false,
        });
        return;
    }

    let start_time = Instant::now();
    let mut bytes_consumed: u64 = 0;
    let mut messages_consumed: u64 = 0;
    let mut matched_count: u64 = 0;
    let mut filter_apply_errors: u64 = 0;
    let mut reached_scan_limit = false;
    let mut batch: Vec<KafkaMessageDto> = Vec::new();
    let mut last_flush = Instant::now();

    let is_backward = matches!(
        req.mode,
        PollingMode::Latest | PollingMode::ToOffset | PollingMode::ToTimestamp
    );

    // Resolve timestamp targets when needed
    let mut ts_offsets: HashMap<i32, i64> = HashMap::new();
    if matches!(
        req.mode,
        PollingMode::FromTimestamp | PollingMode::ToTimestamp
    ) {
        if let Some(ts_val) = req
            .timestamp_ms
            .as_deref()
            .and_then(|s| s.parse::<i64>().ok())
        {
            let mut tpl = TopicPartitionList::new();
            for &p in bounds.keys() {
                let _ = tpl.add_partition_offset(&req.topic, p, Offset::Offset(ts_val));
            }
            if let Ok(resolved) = consumer.offsets_for_times(tpl, Duration::from_secs(5)) {
                for &p in bounds.keys() {
                    let (begin, end) = bounds[&p];
                    let off = resolved
                        .find_partition(&req.topic, p)
                        .and_then(|e| match e.offset() {
                            Offset::Offset(o) => Some(clamp_offset(o, begin, end)),
                            _ => None,
                        })
                        .unwrap_or(end); // If no offset found (all messages older), use end
                    ts_offsets.insert(p, off);
                }
            }
        }
    }

    let mut tracked_offsets: BTreeMap<i32, i64> = BTreeMap::new();

    if is_backward {
        // Backward per-partition stepping algorithm
        let mut current_to: BTreeMap<i32, i64> = BTreeMap::new();
        for (&p, &(begin, end)) in &bounds {
            let to = match req.mode {
                PollingMode::ToOffset => req
                    .partition_offsets
                    .get(&p)
                    .and_then(|s| s.parse::<i64>().ok())
                    .map(|o| clamp_offset(o, begin, end))
                    .unwrap_or(end),
                PollingMode::ToTimestamp => ts_offsets.get(&p).copied().unwrap_or(end),
                _ => end,
            };
            current_to.insert(p, to);
        }

        let mut collected: Vec<KafkaMessageDto> = Vec::new();
        while collected.len() < req.page_size && !cancel.is_cancelled() {
            if messages_consumed as usize >= req.max_scan_messages
                || start_time.elapsed().as_millis() as u64 >= req.max_scan_ms
            {
                reached_scan_limit = true;
                break;
            }

            let remaining = req.page_size.saturating_sub(collected.len());
            let step_bounds: Vec<(i32, i64, i64)> = current_to
                .iter()
                .map(|(&p, &to)| (p, bounds[&p].0, to))
                .collect();
            let ranges = compute_backward_ranges(&step_bounds, remaining);
            if ranges.is_empty() {
                break;
            }

            let mut tpl = TopicPartitionList::new();
            let mut end_targets: HashMap<i32, i64> = HashMap::new();
            for &(p, from, to) in &ranges {
                let _ = tpl.add_partition_offset(&req.topic, p, Offset::Offset(from));
                end_targets.insert(p, to);
                current_to.insert(p, from);
                tracked_offsets.insert(p, from);
            }
            if let Err(e) = consumer.assign(&tpl) {
                emit(MessageStreamEvent::Error {
                    stream_id,
                    error: KafkaUiError::classify_rdkafka_error(&e).to_ui_payload(),
                });
                return;
            }

            let mut active_parts = end_targets.len();
            let mut idle_polls = 0usize;

            while active_parts > 0 && !cancel.is_cancelled() {
                if let Some(res) = consumer.poll(Duration::from_millis(80)) {
                    idle_polls = 0;
                    match res {
                        Ok(msg) => {
                            let p = msg.partition();
                            let off = msg.offset();
                            let target_to = end_targets.get(&p).copied().unwrap_or(0);
                            if off >= target_to {
                                let mut pause_tpl = TopicPartitionList::new();
                                pause_tpl.add_partition(&req.topic, p);
                                let _ = consumer.pause(&pause_tpl);
                                end_targets.remove(&p);
                                active_parts = end_targets.len();
                                continue;
                            }

                            let payload_bytes = msg.payload().map(|b| b.len()).unwrap_or(0)
                                + msg.key().map(|b| b.len()).unwrap_or(0);
                            bytes_consumed += payload_bytes as u64;
                            messages_consumed += 1;
                            handle.throttler.consume(payload_bytes as u64).await;

                            let dto = decode_kafka_message(&msg, &req, schema_resolver.as_deref());
                            match match_dto(&filter, &dto) {
                                Ok(true) => {
                                    matched_count += 1;
                                    collected.push(dto);
                                }
                                Ok(false) => {}
                                Err(_) => {
                                    filter_apply_errors += 1;
                                }
                            }

                            if off + 1 >= target_to {
                                let mut pause_tpl = TopicPartitionList::new();
                                pause_tpl.add_partition(&req.topic, p);
                                let _ = consumer.pause(&pause_tpl);
                                end_targets.remove(&p);
                                active_parts = end_targets.len();
                            }
                        }
                        Err(e) => {
                            tracing::warn!(error = %e, "Poll error during backward browse");
                        }
                    }
                } else {
                    idle_polls += 1;
                    if idle_polls > 12 {
                        break;
                    }
                }

                if last_flush.elapsed() >= Duration::from_millis(150) {
                    emit_progress(
                        &mut emit,
                        &stream_id,
                        bytes_consumed,
                        messages_consumed,
                        matched_count,
                        filter_apply_errors,
                        start_time,
                    );
                    last_flush = Instant::now();
                }
            }
        }

        sort_messages_for_sending(&mut collected, true);
        if collected.len() > req.page_size {
            collected.truncate(req.page_size);
        }
        if !collected.is_empty() {
            emit(MessageStreamEvent::Messages {
                stream_id: stream_id.clone(),
                messages: collected,
            });
        }

        let has_more = current_to.iter().any(|(&p, &to)| to > bounds[&p].0);
        let next_cursor = if has_more {
            Some(cursors.save(StoredCursor {
                topic: req.topic.clone(),
                next_mode: PollingMode::ToOffset,
                partition_offsets: current_to,
            }))
        } else {
            None
        };

        emit_progress(
            &mut emit,
            &stream_id,
            bytes_consumed,
            messages_consumed,
            matched_count,
            filter_apply_errors,
            start_time,
        );
        emit(MessageStreamEvent::Done {
            stream_id,
            next_cursor,
            reached_scan_limit,
        });
        return;
    }

    // Forward & Tailing modes
    let mut tpl = TopicPartitionList::new();
    let mut end_targets: HashMap<i32, i64> = HashMap::new();
    for (&p, &(begin, end)) in &bounds {
        let start_off = match req.mode {
            PollingMode::Tailing => end,
            PollingMode::FromOffset => req
                .partition_offsets
                .get(&p)
                .and_then(|s| s.parse::<i64>().ok())
                .map(|o| clamp_offset(o, begin, end))
                .unwrap_or(begin),
            PollingMode::FromTimestamp => ts_offsets.get(&p).copied().unwrap_or(begin),
            _ => begin,
        };
        if req.mode != PollingMode::Tailing && start_off >= end {
            continue;
        }
        let _ = tpl.add_partition_offset(&req.topic, p, Offset::Offset(start_off));
        end_targets.insert(p, end);
        tracked_offsets.insert(p, start_off);
    }

    if tpl.count() == 0 {
        emit(MessageStreamEvent::Done {
            stream_id,
            next_cursor: None,
            reached_scan_limit: false,
        });
        return;
    }

    if let Err(e) = consumer.assign(&tpl) {
        emit(MessageStreamEvent::Error {
            stream_id,
            error: KafkaUiError::classify_rdkafka_error(&e).to_ui_payload(),
        });
        return;
    }

    emit(MessageStreamEvent::Phase {
        stream_id: stream_id.clone(),
        name: if req.mode == PollingMode::Tailing {
            "Live Tailing active".to_string()
        } else {
            "Polling messages".to_string()
        },
    });

    let mut idle_polls = 0usize;
    while !cancel.is_cancelled() {
        if paused.load(Ordering::Relaxed) {
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        }

        if req.mode != PollingMode::Tailing {
            if matched_count as usize >= req.page_size {
                break;
            }
            if messages_consumed as usize >= req.max_scan_messages
                || start_time.elapsed().as_millis() as u64 >= req.max_scan_ms
            {
                reached_scan_limit = true;
                break;
            }
            if end_targets.is_empty() {
                break;
            }
        }

        if let Some(res) = consumer.poll(Duration::from_millis(50)) {
            idle_polls = 0;
            if let Ok(msg) = res {
                let p = msg.partition();
                let off = msg.offset();
                tracked_offsets.insert(p, off + 1);

                let payload_bytes = msg.payload().map(|b| b.len()).unwrap_or(0)
                    + msg.key().map(|b| b.len()).unwrap_or(0);
                bytes_consumed += payload_bytes as u64;
                messages_consumed += 1;
                handle.throttler.consume(payload_bytes as u64).await;

                let dto = decode_kafka_message(&msg, &req, schema_resolver.as_deref());
                match match_dto(&filter, &dto) {
                    Ok(true) => {
                        matched_count += 1;
                        batch.push(dto);
                    }
                    Ok(false) => {}
                    Err(_) => {
                        filter_apply_errors += 1;
                    }
                }

                if req.mode != PollingMode::Tailing {
                    if let Some(&target_end) = end_targets.get(&p) {
                        if off + 1 >= target_end {
                            let mut pause_tpl = TopicPartitionList::new();
                            pause_tpl.add_partition(&req.topic, p);
                            let _ = consumer.pause(&pause_tpl);
                            end_targets.remove(&p);
                        }
                    }
                }
            }
        } else {
            idle_polls += 1;
            if req.mode != PollingMode::Tailing && idle_polls > 25 {
                break;
            }
        }

        // Batch flush every 100ms or 500 messages
        if batch.len() >= 500 || last_flush.elapsed() >= Duration::from_millis(100) {
            if !batch.is_empty() {
                let mut to_send = std::mem::take(&mut batch);
                if req.mode != PollingMode::Tailing {
                    sort_messages_for_sending(&mut to_send, false);
                }
                emit(MessageStreamEvent::Messages {
                    stream_id: stream_id.clone(),
                    messages: to_send,
                });
            }
            emit_progress(
                &mut emit,
                &stream_id,
                bytes_consumed,
                messages_consumed,
                matched_count,
                filter_apply_errors,
                start_time,
            );
            last_flush = Instant::now();
        }
    }

    if !batch.is_empty() {
        sort_messages_for_sending(&mut batch, false);
        emit(MessageStreamEvent::Messages {
            stream_id: stream_id.clone(),
            messages: batch,
        });
    }

    let has_more = req.mode != PollingMode::Tailing
        && tracked_offsets
            .iter()
            .any(|(&p, &next_o)| bounds.get(&p).is_some_and(|&(_, end)| next_o < end));
    let next_cursor = if has_more {
        Some(cursors.save(StoredCursor {
            topic: req.topic.clone(),
            next_mode: PollingMode::FromOffset,
            partition_offsets: tracked_offsets,
        }))
    } else {
        None
    };

    emit_progress(
        &mut emit,
        &stream_id,
        bytes_consumed,
        messages_consumed,
        matched_count,
        filter_apply_errors,
        start_time,
    );
    emit(MessageStreamEvent::Done {
        stream_id,
        next_cursor,
        reached_scan_limit,
    });
}

/// Fetch a single message in full (no truncation) by exact `(partition, offset)`.
pub async fn get_message_full(
    handle: &ClusterHandle,
    topic: &str,
    partition: i32,
    offset: i64,
    key_serde: &str,
    value_serde: &str,
    schema_resolver: Option<&dyn SchemaResolver>,
) -> Result<KafkaMessageDto> {
    let consumer = create_readonly_browser_consumer(handle, "read_uncommitted")?;
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(topic, partition, Offset::Offset(offset))
        .map_err(|e| KafkaUiError::Kafka(e.to_string()))?;
    consumer
        .assign(&tpl)
        .map_err(|e| KafkaUiError::classify_rdkafka_error(&e))?;

    let req = BrowseRequest {
        topic: topic.to_string(),
        mode: PollingMode::FromOffset,
        page_size: 1,
        partitions: vec![partition],
        partition_offsets: BTreeMap::new(),
        timestamp_ms: None,
        cursor_id: None,
        filter: MessageFilterSpec::default(),
        key_serde: key_serde.to_string(),
        value_serde: value_serde.to_string(),
        isolation_level: "read_uncommitted".to_string(),
        value_truncate_bytes: usize::MAX,
        max_scan_messages: 10,
        max_scan_ms: 5_000,
    };

    for _ in 0..30 {
        if let Some(Ok(msg)) = consumer.poll(Duration::from_millis(150)) {
            if msg.offset() == offset {
                return Ok(decode_kafka_message(&msg, &req, schema_resolver));
            }
            if msg.offset() > offset {
                break;
            }
        }
    }
    Err(KafkaUiError::Kafka(format!(
        "Message not found at {topic}[{partition}]@{offset}"
    )))
}

/// Export messages directly from Rust to JSON, JSONL, or CSV file (never routes large datasets through FE).
pub fn export_messages_to_file(
    messages: &[KafkaMessageDto],
    format: &str,
    path: &Path,
) -> Result<usize> {
    let file = File::create(path)?;
    let mut writer = BufWriter::new(file);

    match format.to_ascii_lowercase().as_str() {
        "json" => {
            serde_json::to_writer_pretty(&mut writer, messages)
                .map_err(|e| KafkaUiError::Kafka(e.to_string()))?;
        }
        "jsonl" | "ndjson" => {
            for m in messages {
                let line =
                    serde_json::to_string(m).map_err(|e| KafkaUiError::Kafka(e.to_string()))?;
                writeln!(writer, "{line}")?;
            }
        }
        "csv" => {
            let mut csv_w = csv::Writer::from_writer(writer);
            csv_w
                .write_record([
                    "partition",
                    "offset",
                    "timestamp_ms",
                    "key",
                    "value",
                    "headers",
                ])
                .map_err(|e| KafkaUiError::Kafka(e.to_string()))?;
            for m in messages {
                let hdrs = serde_json::to_string(&m.headers).unwrap_or_default();
                csv_w
                    .write_record([
                        m.partition.to_string(),
                        m.offset.clone(),
                        m.timestamp_ms.clone(),
                        m.key.clone().unwrap_or_default(),
                        m.value.clone().unwrap_or_default(),
                        hdrs,
                    ])
                    .map_err(|e| KafkaUiError::Kafka(e.to_string()))?;
            }
            csv_w
                .flush()
                .map_err(|e| KafkaUiError::Kafka(e.to_string()))?;
            return Ok(messages.len());
        }
        other => {
            return Err(KafkaUiError::Validation(format!(
                "Unsupported export format '{other}'. Use json, jsonl, or csv."
            )));
        }
    }
    writer.flush()?;
    Ok(messages.len())
}

fn emit_progress<F: FnMut(MessageStreamEvent)>(
    emit: &mut F,
    stream_id: &str,
    bytes: u64,
    consumed: u64,
    matched: u64,
    filter_errors: u64,
    start: Instant,
) {
    let elapsed_ms = start.elapsed().as_millis() as u64;
    let rate = if elapsed_ms > 0 {
        (consumed as f64) / (elapsed_ms as f64 / 1000.0)
    } else {
        0.0
    };
    emit(MessageStreamEvent::Consuming {
        stream_id: stream_id.to_string(),
        bytes_consumed: bytes.to_string(),
        messages_consumed: consumed.to_string(),
        matched_count: matched.to_string(),
        elapsed_ms: elapsed_ms.to_string(),
        filter_apply_errors: filter_errors.to_string(),
        msg_per_sec: (rate * 10.0).round() / 10.0,
    });
}

fn decode_kafka_message(
    msg: &rdkafka::message::BorrowedMessage<'_>,
    req: &BrowseRequest,
    schema_resolver: Option<&dyn SchemaResolver>,
) -> KafkaMessageDto {
    let (ts_ms, ts_type) = match msg.timestamp() {
        Timestamp::CreateTime(ms) => (ms, "CreateTime"),
        Timestamp::LogAppendTime(ms) => (ms, "LogAppendTime"),
        Timestamp::NotAvailable => (0, "NotAvailable"),
    };

    let key_raw = msg.key();
    let val_raw = msg.payload();

    let key_ctx = SerdeContext {
        topic: &req.topic,
        part: TargetPart::Key,
        schema_resolver,
        protobuf_local: None,
        wasm_plugins: None,
        uuid_msb_first: true,
    };
    let val_ctx = SerdeContext {
        topic: &req.topic,
        part: TargetPart::Value,
        schema_resolver,
        protobuf_local: None,
        wasm_plugins: None,
        uuid_msb_first: true,
    };

    let decoded_key = decode_bytes(&req.key_serde, key_raw, &key_ctx);
    let decoded_val = decode_bytes(&req.value_serde, val_raw, &val_ctx);

    let mut value_truncated = false;
    let value_str = decoded_val.value.map(|s| {
        if s.len() > req.value_truncate_bytes {
            value_truncated = true;
            let mut end = req.value_truncate_bytes;
            while !s.is_char_boundary(end) && end > 0 {
                end -= 1;
            }
            s[..end].to_string()
        } else {
            s
        }
    });

    let mut headers = Vec::new();
    let mut headers_size = 0usize;
    if let Some(hdrs) = msg.headers() {
        for h in hdrs.iter() {
            headers_size += h.key.len() + h.value.map(|v| v.len()).unwrap_or(0);
            let (val, is_bin) = match h.value {
                None => (None, false),
                Some(b) => match std::str::from_utf8(b) {
                    Ok(s)
                        if !s
                            .chars()
                            .any(|c| c.is_control() && !matches!(c, '\n' | '\r' | '\t')) =>
                    {
                        (Some(s.to_string()), false)
                    }
                    _ => (
                        Some(base64::engine::general_purpose::STANDARD.encode(b)),
                        true,
                    ),
                },
            };
            headers.push(MessageHeaderDto {
                key: h.key.to_string(),
                value: val,
                is_binary: is_bin,
            });
        }
    }

    let warning = decoded_val.warning.or(decoded_key.warning);

    KafkaMessageDto {
        partition: msg.partition(),
        offset: msg.offset().to_string(),
        timestamp_ms: ts_ms.to_string(),
        timestamp_type: ts_type.to_string(),
        key: decoded_key.value,
        key_format: decoded_key.format,
        key_serde: decoded_key.serde_used,
        key_size: key_raw.map(|b| b.len()).unwrap_or(0),
        key_schema_id: decoded_key.schema_id,
        value: value_str,
        value_format: decoded_val.format,
        value_serde: decoded_val.serde_used,
        value_size: val_raw.map(|b| b.len()).unwrap_or(0),
        value_schema_id: decoded_val.schema_id,
        value_truncated,
        headers,
        headers_size,
        warning,
    }
}

fn match_dto(filter: &CompiledFilter, dto: &KafkaMessageDto) -> Result<bool> {
    let hdr_pairs: Vec<(String, String)> = dto
        .headers
        .iter()
        .map(|h| (h.key.clone(), h.value.clone().unwrap_or_default()))
        .collect();
    let rec = FilterRecord {
        partition: dto.partition,
        offset: dto.offset.parse::<i64>().unwrap_or(0),
        timestamp_ms: dto.timestamp_ms.parse::<i64>().unwrap_or(0),
        key_text: dto.key.as_deref(),
        value_text: dto.value.as_deref(),
        headers: &hdr_pairs,
    };
    filter.matches(&rec)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn backward_ranges_never_underflow_begin(
            begin in 0i64..1000,
            len in 1i64..500,
            page in 1usize..200,
        ) {
            let to = begin + len;
            let ranges = compute_backward_ranges(&[(0, begin, to)], page);
            prop_assert_eq!(ranges.len(), 1);
            let (_, from, end) = ranges[0];
            prop_assert!(from >= begin);
            prop_assert!(from < end);
            prop_assert_eq!(end, to);
        }

        #[test]
        fn clamp_always_within_bounds(
            val in -1000i64..10000,
            begin in 0i64..500,
            delta in 0i64..500,
        ) {
            let end = begin + delta;
            let clamped = clamp_offset(val, begin, end);
            prop_assert!(clamped >= begin && clamped <= end);
        }
    }
}
