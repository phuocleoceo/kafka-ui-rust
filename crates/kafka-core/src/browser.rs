use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashMap, HashSet};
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
use rdkafka::message::{BorrowedMessage, Headers, Message, Timestamp};
use rdkafka::{Offset, TopicPartitionList};
use serde::{Deserialize, Serialize};
use serde_engine::wasm::WasmSerdeRegistry;
use serde_engine::{
    decode_bytes, parse_confluent_wire_header, topic_bound_serde, DecodedPayload, PayloadFormat,
    SchemaResolver, SerdeContext, TargetPart,
};
use tokio_util::sync::CancellationToken;

use crate::admin::fetch_watermarks_batch;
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

/// Largest page the backend serves (kafbat caps it at 500 too).
pub const MAX_PAGE_SIZE: usize = 500;
/// Upper bound for `max_scan_messages`.
pub const MAX_SCAN_MESSAGES: usize = 1_000_000;
/// Upper bound for `max_scan_ms`.
pub const MAX_SCAN_MS: u64 = 120_000;

impl BrowseRequest {
    /// Clamp client-supplied limits to the backend maxima.
    pub fn clamp_limits(&mut self) {
        self.page_size = self.page_size.clamp(1, MAX_PAGE_SIZE);
        self.max_scan_messages = self.max_scan_messages.clamp(1, MAX_SCAN_MESSAGES);
        self.max_scan_ms = self.max_scan_ms.clamp(1, MAX_SCAN_MS);
    }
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
    let has_group_id = cfg.get("group.id").is_some_and(|g| !g.trim().is_empty());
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

/// Order messages for sending: offsets stay ordered within each partition, and partitions are
/// interleaved by `(timestamp, partition, offset)` with a k-way merge (like kafbat's
/// `MessagesProcessing`). Numbers are parsed once and the merge key is a total order, so this
/// never panics. `descending` reverses both orders (newest first).
pub fn sort_messages_for_sending(
    messages: Vec<KafkaMessageDto>,
    descending: bool,
) -> Vec<KafkaMessageDto> {
    if messages.len() < 2 {
        return messages;
    }
    // partition -> [(offset, timestamp, index)]
    let mut per_partition: BTreeMap<i32, Vec<(i64, i64, usize)>> = BTreeMap::new();
    for (idx, m) in messages.iter().enumerate() {
        let offset = m.offset.parse::<i64>().unwrap_or(0);
        let ts = m.timestamp_ms.parse::<i64>().unwrap_or(0);
        per_partition
            .entry(m.partition)
            .or_default()
            .push((offset, ts, idx));
    }
    for list in per_partition.values_mut() {
        list.sort_unstable_by_key(|&(offset, _, idx)| (offset, idx));
        if descending {
            list.reverse();
        }
    }

    let order = if descending {
        merge_sorted_lists(
            per_partition
                .iter()
                .map(|(&p, list)| {
                    list.iter()
                        .map(|&(o, ts, i)| ((ts, p, o), i))
                        .collect::<Vec<_>>()
                })
                .collect(),
        )
    } else {
        merge_sorted_lists(
            per_partition
                .iter()
                .map(|(&p, list)| {
                    list.iter()
                        .map(|&(o, ts, i)| (Reverse((ts, p, o)), i))
                        .collect::<Vec<_>>()
                })
                .collect(),
        )
    };

    let mut slots: Vec<Option<KafkaMessageDto>> = messages.into_iter().map(Some).collect();
    order
        .into_iter()
        .filter_map(|idx| slots.get_mut(idx).and_then(Option::take))
        .collect()
}

/// K-way merge of lists that are each already in output order: repeatedly emits the head with
/// the greatest key. Returns the payload indices in merged order.
fn merge_sorted_lists<K: Ord + Copy>(lists: Vec<Vec<(K, usize)>>) -> Vec<usize> {
    let total = lists.iter().map(Vec::len).sum();
    let mut order = Vec::with_capacity(total);
    let mut next = vec![0usize; lists.len()];
    let mut heap: BinaryHeap<(K, usize)> = lists
        .iter()
        .enumerate()
        .filter_map(|(li, list)| list.first().map(|&(key, _)| (key, li)))
        .collect();
    while let Some((_, li)) = heap.pop() {
        let pos = next[li];
        order.push(lists[li][pos].1);
        next[li] = pos + 1;
        if let Some(&(key, _)) = lists[li].get(pos + 1) {
            heap.push((key, li));
        }
    }
    order
}

/// Pause fetching one partition of the assigned set.
fn pause_partition(consumer: &BaseConsumer<BrokerRewriteContext>, topic: &str, partition: i32) {
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition(topic, partition);
    let _ = consumer.pause(&tpl);
}

/// Partitions whose consumer POSITION already reached their end target (like kafbat's
/// `RangePollingEmitter`). The position also moves past transaction markers and compaction
/// gaps, which never surface as messages, so the end is detected without an idle timeout.
fn partitions_at_end(
    consumer: &BaseConsumer<BrokerRewriteContext>,
    topic: &str,
    end_targets: &HashMap<i32, i64>,
) -> Vec<(i32, i64)> {
    let Ok(positions) = consumer.position() else {
        return Vec::new();
    };
    positions
        .elements_for_topic(topic)
        .into_iter()
        .filter_map(|elem| match elem.offset() {
            Offset::Offset(pos) => end_targets
                .get(&elem.partition())
                .filter(|&&target| pos >= target)
                .map(|_| (elem.partition(), pos)),
            _ => None,
        })
        .collect()
}

/// How long a poll loop may see no message before giving up on the partitions still active.
/// The first fetch of a fresh consumer (connect + auth) gets more time.
fn idle_limit(received_any: bool) -> Duration {
    if received_any {
        Duration::from_millis(1_250)
    } else {
        Duration::from_secs(5)
    }
}

/// Interval at which poll loops check consumer positions while messages keep arriving.
const POSITION_CHECK_INTERVAL: Duration = Duration::from_millis(100);

/// Stream messages with batching (100ms or 500 msgs), Rust-side filtering, value truncation,
/// per-cluster polling throttling, cursor tracking, and Pause/Cancel support.
///
/// The librdkafka calls in here (metadata, ListOffsets, `poll`) block: drive this future on a
/// dedicated blocking thread (e.g. `spawn_blocking` + `block_on`), never on an async worker.
#[allow(clippy::too_many_arguments)]
pub async fn stream_messages<F>(
    handle: Arc<ClusterHandle>,
    stream_id: String,
    mut req: BrowseRequest,
    cursors: Arc<CursorStore>,
    schema_resolver: Option<Arc<dyn SchemaResolver>>,
    wasm_plugins: Option<Arc<WasmSerdeRegistry>>,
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
    handle.touch();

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
    req.clamp_limits();

    let decode_ctx = DecodeCtx {
        schema_resolver: schema_resolver.as_deref(),
        wasm_plugins: wasm_plugins.as_deref(),
    };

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

    // Discover real begin (offsets_for_times(0), falling back to the low watermark) and end
    // offsets. Watermarks come from one batched ListOffsets per leader broker.
    let mut bounds: BTreeMap<i32, (i64, i64)> = BTreeMap::new();
    let mut ts_zero_tpl = TopicPartitionList::new();
    for &p in &all_partitions {
        let _ = ts_zero_tpl.add_partition_offset(&req.topic, p, Offset::Offset(0));
    }
    let offsets_for_zero = consumer
        .offsets_for_times(ts_zero_tpl, Duration::from_secs(3))
        .ok();

    let watermark_keys: Vec<(&str, i32)> = all_partitions
        .iter()
        .map(|&p| (req.topic.as_str(), p))
        .collect();
    let watermarks = fetch_watermarks_batch(&handle, &watermark_keys);

    for &p in &all_partitions {
        let Some(&(low, high)) = watermarks.get(&(req.topic.clone(), p)) else {
            continue;
        };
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
    let mut received_any = false;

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

        // Partitions whose step could not be finished on this page (no data within the idle
        // limit, or cancelled). Their cursor is rewound and they are not stepped again.
        let mut stalled: HashSet<i32> = HashSet::new();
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
                .filter(|&(p, _)| !stalled.contains(p))
                .map(|(&p, &to)| (p, bounds[&p].0, to))
                .collect();
            let ranges = compute_backward_ranges(&step_bounds, remaining);
            if ranges.is_empty() {
                break;
            }

            let mut tpl = TopicPartitionList::new();
            let mut step_from: HashMap<i32, i64> = HashMap::new();
            let mut end_targets: HashMap<i32, i64> = HashMap::new();
            for &(p, from, to) in &ranges {
                let _ = tpl.add_partition_offset(&req.topic, p, Offset::Offset(from));
                step_from.insert(p, from);
                end_targets.insert(p, to);
                current_to.insert(p, from);
            }
            if let Err(e) = consumer.assign(&tpl) {
                emit(MessageStreamEvent::Error {
                    stream_id,
                    error: KafkaUiError::classify_rdkafka_error(&e).to_ui_payload(),
                });
                return;
            }

            let mut idle_since: Option<Instant> = None;
            let mut last_position_check = Instant::now();
            while !end_targets.is_empty() && !cancel.is_cancelled() {
                let polled = consumer.poll(Duration::from_millis(80));
                let idle = polled.is_none();
                match polled {
                    Some(Ok(msg)) => {
                        received_any = true;
                        idle_since = None;
                        let p = msg.partition();
                        let off = msg.offset();
                        match end_targets.get(&p).copied() {
                            Some(target_to) if off < target_to => {
                                let payload_bytes = msg.payload().map(|b| b.len()).unwrap_or(0)
                                    + msg.key().map(|b| b.len()).unwrap_or(0);
                                bytes_consumed += payload_bytes as u64;
                                messages_consumed += 1;
                                handle.throttler.consume(payload_bytes as u64).await;

                                match decode_and_filter(&msg, &req, &decode_ctx, &filter) {
                                    FilterOutcome::Matched(dto) => {
                                        matched_count += 1;
                                        collected.push(*dto);
                                    }
                                    FilterOutcome::Skipped => {}
                                    FilterOutcome::FilterError => filter_apply_errors += 1,
                                }

                                if off + 1 >= target_to {
                                    pause_partition(&consumer, &req.topic, p);
                                    end_targets.remove(&p);
                                }
                            }
                            // Past the step's range (e.g. compaction gap): this step is done.
                            Some(_) => {
                                pause_partition(&consumer, &req.topic, p);
                                end_targets.remove(&p);
                            }
                            None => {}
                        }
                    }
                    Some(Err(e)) => {
                        tracing::warn!(error = %e, "Poll error during backward browse");
                    }
                    None => {}
                }

                if !end_targets.is_empty()
                    && (idle || last_position_check.elapsed() >= POSITION_CHECK_INTERVAL)
                {
                    for (p, _) in partitions_at_end(&consumer, &req.topic, &end_targets) {
                        pause_partition(&consumer, &req.topic, p);
                        end_targets.remove(&p);
                    }
                    last_position_check = Instant::now();
                }

                if idle {
                    let since = *idle_since.get_or_insert_with(Instant::now);
                    if since.elapsed() >= idle_limit(received_any) {
                        break;
                    }
                }

                if last_flush.elapsed() >= Duration::from_millis(150) {
                    handle.touch();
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

            // Steps that did not reach their end: drop what this step read from them and
            // rewind their cursor to the step's upper bound, so no message is ever skipped.
            if !end_targets.is_empty() {
                collected.retain(|m| {
                    let unfinished_from = end_targets
                        .get(&m.partition)
                        .and(step_from.get(&m.partition))
                        .copied();
                    match unfinished_from {
                        Some(from) => m.offset.parse::<i64>().is_ok_and(|o| o < from),
                        None => true,
                    }
                });
                for (&p, &to) in &end_targets {
                    current_to.insert(p, to);
                    stalled.insert(p);
                }
            }
        }

        let mut to_send = sort_messages_for_sending(collected, true);
        if to_send.len() > req.page_size {
            // Newest first, offsets descending per partition: the overflow is the oldest
            // messages of each partition. Resume the next page right above the newest of them.
            for m in to_send.split_off(req.page_size) {
                let off = m.offset.parse::<i64>().unwrap_or(0);
                let resume = current_to.entry(m.partition).or_insert(off + 1);
                if *resume <= off {
                    *resume = off + 1;
                }
            }
        }
        if !to_send.is_empty() {
            emit(MessageStreamEvent::Messages {
                stream_id: stream_id.clone(),
                messages: to_send,
            });
        }

        let has_more = current_to
            .iter()
            .any(|(p, &to)| bounds.get(p).is_some_and(|&(begin, _)| to > begin));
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
    let is_tailing = req.mode == PollingMode::Tailing;
    let mut tracked_offsets: BTreeMap<i32, i64> = BTreeMap::new();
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
        if !is_tailing && start_off >= end {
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
        name: if is_tailing {
            "Live Tailing active".to_string()
        } else {
            "Polling messages".to_string()
        },
    });

    let mut idle_since: Option<Instant> = None;
    let mut last_position_check = Instant::now();
    while !cancel.is_cancelled() {
        if paused.load(Ordering::Relaxed) {
            handle.touch();
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        }

        if !is_tailing {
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

        let polled = consumer.poll(Duration::from_millis(50));
        let idle = polled.is_none();
        match polled {
            Some(Ok(msg)) => {
                received_any = true;
                idle_since = None;
                let p = msg.partition();
                let off = msg.offset();
                tracked_offsets.insert(p, off + 1);

                let payload_bytes = msg.payload().map(|b| b.len()).unwrap_or(0)
                    + msg.key().map(|b| b.len()).unwrap_or(0);
                bytes_consumed += payload_bytes as u64;
                messages_consumed += 1;
                handle.throttler.consume(payload_bytes as u64).await;

                match decode_and_filter(&msg, &req, &decode_ctx, &filter) {
                    FilterOutcome::Matched(dto) => {
                        matched_count += 1;
                        batch.push(*dto);
                    }
                    FilterOutcome::Skipped => {}
                    FilterOutcome::FilterError => filter_apply_errors += 1,
                }

                if !is_tailing && end_targets.get(&p).is_some_and(|&end| off + 1 >= end) {
                    pause_partition(&consumer, &req.topic, p);
                    end_targets.remove(&p);
                }
            }
            Some(Err(e)) => {
                tracing::debug!(error = %e, "Poll error during forward browse");
            }
            None => {}
        }

        if !is_tailing {
            if !end_targets.is_empty()
                && (idle || last_position_check.elapsed() >= POSITION_CHECK_INTERVAL)
            {
                for (p, pos) in partitions_at_end(&consumer, &req.topic, &end_targets) {
                    pause_partition(&consumer, &req.topic, p);
                    end_targets.remove(&p);
                    let next = tracked_offsets.entry(p).or_insert(pos);
                    *next = (*next).max(pos);
                }
                last_position_check = Instant::now();
            }
            if idle {
                let since = *idle_since.get_or_insert_with(Instant::now);
                if since.elapsed() >= idle_limit(received_any) {
                    break;
                }
            }
        }

        // Batch flush every 100ms or 500 messages
        if batch.len() >= 500 || last_flush.elapsed() >= Duration::from_millis(100) {
            if !batch.is_empty() {
                let mut to_send = std::mem::take(&mut batch);
                if !is_tailing {
                    to_send = sort_messages_for_sending(to_send, false);
                }
                emit(MessageStreamEvent::Messages {
                    stream_id: stream_id.clone(),
                    messages: to_send,
                });
            }
            handle.touch();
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
        emit(MessageStreamEvent::Messages {
            stream_id: stream_id.clone(),
            messages: sort_messages_for_sending(batch, false),
        });
    }

    let has_more = !is_tailing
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
#[allow(clippy::too_many_arguments)]
pub async fn get_message_full(
    handle: &ClusterHandle,
    topic: &str,
    partition: i32,
    offset: i64,
    key_serde: &str,
    value_serde: &str,
    schema_resolver: Option<&dyn SchemaResolver>,
    wasm_plugins: Option<&WasmSerdeRegistry>,
) -> Result<KafkaMessageDto> {
    handle.touch();
    let ctx = DecodeCtx {
        schema_resolver,
        wasm_plugins,
    };
    // Consumer creation, assign and poll all block: keep them off the async workers.
    crate::blocking::run_blocking(|| -> Result<KafkaMessageDto> {
        let consumer = create_readonly_browser_consumer(handle, "read_uncommitted")?;
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset(topic, partition, Offset::Offset(offset))
            .map_err(|e| KafkaUiError::Kafka(e.to_string()))?;
        consumer
            .assign(&tpl)
            .map_err(|e| KafkaUiError::classify_rdkafka_error(&e))?;

        for _ in 0..30 {
            if let Some(Ok(msg)) = consumer.poll(Duration::from_millis(150)) {
                if msg.offset() == offset {
                    // Full, untruncated value with the regular (pretty-printing) decoders.
                    return Ok(decode_kafka_message(
                        &msg,
                        topic,
                        key_serde,
                        value_serde,
                        &ctx,
                        false,
                    ));
                }
                if msg.offset() > offset {
                    break;
                }
            }
        }
        Err(KafkaUiError::Kafka(format!(
            "Message not found at {topic}[{partition}]@{offset}"
        )))
    })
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

/// Decoder dependencies shared by every message of a stream.
struct DecodeCtx<'a> {
    schema_resolver: Option<&'a dyn SchemaResolver>,
    wasm_plugins: Option<&'a WasmSerdeRegistry>,
}

enum FilterOutcome {
    /// Boxed: a DTO is far larger than the other variants.
    Matched(Box<KafkaMessageDto>),
    Skipped,
    FilterError,
}

/// Decode one record, run the filter on the FULL decoded text, and only then truncate the
/// value that is sent to the UI (so matches beyond `value_truncate_bytes` are not missed).
fn decode_and_filter(
    msg: &BorrowedMessage<'_>,
    req: &BrowseRequest,
    ctx: &DecodeCtx<'_>,
    filter: &CompiledFilter,
) -> FilterOutcome {
    let mut dto =
        decode_kafka_message(msg, &req.topic, &req.key_serde, &req.value_serde, ctx, true);
    match match_dto(filter, &dto, msg.offset()) {
        Ok(true) => {
            truncate_value(&mut dto, req.value_truncate_bytes);
            FilterOutcome::Matched(Box::new(dto))
        }
        Ok(false) => FilterOutcome::Skipped,
        Err(_) => FilterOutcome::FilterError,
    }
}

/// Truncate the value to at most `max_bytes` bytes on a UTF-8 character boundary.
fn truncate_value(dto: &mut KafkaMessageDto, max_bytes: usize) {
    if let Some(value) = dto.value.as_mut() {
        if value.len() > max_bytes {
            let mut end = max_bytes;
            while end > 0 && !value.is_char_boundary(end) {
                end -= 1;
            }
            value.truncate(end);
            value.shrink_to_fit();
            dto.value_truncated = true;
        }
    }
}

/// Fast path for JSON values in the stream: validate without building a `serde_json::Value`
/// and keep the producer's own (usually compact) text instead of pretty-printing it. The UI
/// re-formats JSON itself (lossless-json). Returns `None` whenever the regular decoder chain
/// must decide (other SerDes, Confluent wire format, Avro container, invalid JSON).
fn decode_json_compact(serde_name: &str, topic: &str, bytes: &[u8]) -> Option<DecodedPayload> {
    let effective = if serde_name == "auto" {
        topic_bound_serde(topic).unwrap_or("auto")
    } else {
        serde_name
    };
    match effective {
        "json" => {}
        "auto" => {
            if parse_confluent_wire_header(bytes).is_some() || bytes.starts_with(b"Obj\x01") {
                return None;
            }
        }
        _ => return None,
    }
    let text = std::str::from_utf8(bytes).ok()?.trim();
    if text.is_empty() {
        return None;
    }
    serde_json::from_str::<serde::de::IgnoredAny>(text).ok()?;
    Some(DecodedPayload {
        value: Some(text.to_string()),
        format: PayloadFormat::Json,
        serde_used: "json".to_string(),
        schema_id: None,
        warning: None,
    })
}

/// Decode one record into a DTO with the FULL value (`value_truncated == false`).
/// `compact_json` enables [`decode_json_compact`] for the value (stream path).
fn decode_kafka_message(
    msg: &BorrowedMessage<'_>,
    topic: &str,
    key_serde: &str,
    value_serde: &str,
    ctx: &DecodeCtx<'_>,
    compact_json: bool,
) -> KafkaMessageDto {
    let (ts_ms, ts_type) = match msg.timestamp() {
        Timestamp::CreateTime(ms) => (ms, "CreateTime"),
        Timestamp::LogAppendTime(ms) => (ms, "LogAppendTime"),
        Timestamp::NotAvailable => (0, "NotAvailable"),
    };

    let key_raw = msg.key();
    let val_raw = msg.payload();

    // `protobuf_file` needs a local .proto registry, which the app does not hold yet.
    let key_ctx = SerdeContext {
        topic,
        part: TargetPart::Key,
        schema_resolver: ctx.schema_resolver,
        protobuf_local: None,
        wasm_plugins: ctx.wasm_plugins,
        uuid_msb_first: true,
    };
    let val_ctx = SerdeContext {
        topic,
        part: TargetPart::Value,
        schema_resolver: ctx.schema_resolver,
        protobuf_local: None,
        wasm_plugins: ctx.wasm_plugins,
        uuid_msb_first: true,
    };

    let decoded_key = decode_bytes(key_serde, key_raw, &key_ctx);
    let compact = if compact_json {
        val_raw.and_then(|b| decode_json_compact(value_serde, topic, b))
    } else {
        None
    };
    let decoded_val = compact.unwrap_or_else(|| decode_bytes(value_serde, val_raw, &val_ctx));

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
        value: decoded_val.value,
        value_format: decoded_val.format,
        value_serde: decoded_val.serde_used,
        value_size: val_raw.map(|b| b.len()).unwrap_or(0),
        value_schema_id: decoded_val.schema_id,
        value_truncated: false,
        headers,
        headers_size,
        warning,
    }
}

fn match_dto(filter: &CompiledFilter, dto: &KafkaMessageDto, offset: i64) -> Result<bool> {
    if filter.is_noop() {
        return Ok(true);
    }
    // Borrowed header pairs, built only when the filter reads headers.
    let headers: Vec<(&str, &str)> = if filter.uses_headers() {
        dto.headers
            .iter()
            .map(|h| (h.key.as_str(), h.value.as_deref().unwrap_or("")))
            .collect()
    } else {
        Vec::new()
    };
    let rec = FilterRecord {
        partition: dto.partition,
        offset,
        timestamp_ms: dto.timestamp_ms.parse::<i64>().unwrap_or(0),
        key_text: dto.key.as_deref(),
        value_text: dto.value.as_deref(),
        headers: &headers,
    };
    filter.matches(&rec)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn dto(partition: i32, offset: i64, ts: i64) -> KafkaMessageDto {
        KafkaMessageDto {
            partition,
            offset: offset.to_string(),
            timestamp_ms: ts.to_string(),
            timestamp_type: "CreateTime".to_string(),
            key: None,
            key_format: PayloadFormat::Null,
            key_serde: "string".to_string(),
            key_size: 0,
            key_schema_id: None,
            value: Some("é".repeat(10)),
            value_format: PayloadFormat::Text,
            value_serde: "string".to_string(),
            value_size: 20,
            value_schema_id: None,
            value_truncated: false,
            headers: Vec::new(),
            headers_size: 0,
            warning: None,
        }
    }

    fn positions(msgs: &[KafkaMessageDto]) -> Vec<(i32, String)> {
        msgs.iter()
            .map(|m| (m.partition, m.offset.clone()))
            .collect()
    }

    #[test]
    fn sort_keeps_partition_order_and_merges_by_timestamp() {
        let msgs = || {
            vec![
                dto(0, 5, 100),
                dto(1, 1, 50),
                dto(0, 4, 200),
                dto(1, 2, 300),
            ]
        };
        let asc = sort_messages_for_sending(msgs(), false);
        let expected_asc = [(1, "1"), (0, "4"), (0, "5"), (1, "2")];
        let expected_asc: Vec<(i32, String)> = expected_asc
            .iter()
            .map(|&(p, o)| (p, o.to_string()))
            .collect();
        assert_eq!(positions(&asc), expected_asc);

        let desc = sort_messages_for_sending(msgs(), true);
        let expected_desc = [(1, "2"), (0, "5"), (0, "4"), (1, "1")];
        let expected_desc: Vec<(i32, String)> = expected_desc
            .iter()
            .map(|&(p, o)| (p, o.to_string()))
            .collect();
        assert_eq!(positions(&desc), expected_desc);
    }

    #[test]
    fn truncate_value_respects_char_boundaries() {
        let mut m = dto(0, 0, 0);
        truncate_value(&mut m, 5);
        assert_eq!(m.value.as_deref(), Some("éé"));
        assert!(m.value_truncated);
    }

    #[test]
    fn compact_json_fast_path_keeps_raw_text() {
        let decoded = decode_json_compact("auto", "orders", br#" {"a": 1, "b": [1, 2]} "#).unwrap();
        assert_eq!(decoded.value.as_deref(), Some(r#"{"a": 1, "b": [1, 2]}"#));
        assert!(matches!(decoded.format, PayloadFormat::Json));
        assert!(decode_json_compact("auto", "orders", b"not json").is_none());
        assert!(decode_json_compact("string", "orders", b"{}").is_none());
    }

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
