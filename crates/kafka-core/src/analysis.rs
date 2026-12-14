use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, Instant};

use rdkafka::consumer::Consumer;
use rdkafka::message::Message;
use rdkafka::{Offset, TopicPartitionList};
use serde::{Deserialize, Serialize};

use crate::admin::fetch_watermarks_batch;
use crate::browser::create_readonly_browser_consumer;
use crate::cluster::ClusterHandle;
use crate::error::{KafkaUiError, Result};

/// Phase 3: Topic Analysis statistics (message size percentiles, null-key ratio, key skew, partition skew).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TopicAnalysisReport {
    pub topic: String,
    pub messages_sampled: usize,
    pub total_bytes: String,
    pub null_key_count: usize,
    pub null_key_ratio: f64,
    pub null_value_count: usize,
    pub tombstone_ratio: f64,
    pub key_size_stats: SizeStats,
    pub value_size_stats: SizeStats,
    pub top_keys: Vec<KeyFrequency>,
    pub partition_stats: Vec<PartitionSkewStat>,
    pub elapsed_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct SizeStats {
    pub min: usize,
    pub max: usize,
    pub avg: f64,
    pub p50: usize,
    pub p95: usize,
    pub p99: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KeyFrequency {
    pub key: String,
    pub count: usize,
    pub share_pct: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PartitionSkewStat {
    pub partition: i32,
    pub message_count: usize,
    pub bytes: String,
    pub share_pct: f64,
}

pub fn compute_size_stats(sizes: &mut [usize]) -> SizeStats {
    if sizes.is_empty() {
        return SizeStats::default();
    }
    sizes.sort_unstable();
    let n = sizes.len();
    let sum: usize = sizes.iter().sum();
    let pct = |p: f64| -> usize {
        let idx = ((p / 100.0) * ((n - 1) as f64)).round() as usize;
        sizes[idx.min(n - 1)]
    };
    SizeStats {
        min: sizes[0],
        max: sizes[n - 1],
        avg: (sum as f64 / n as f64 * 100.0).round() / 100.0,
        p50: pct(50.0),
        p95: pct(95.0),
        p99: pct(99.0),
    }
}

/// Truncate `s` to at most `max_bytes` bytes without splitting a UTF-8 character.
fn truncate_at_char_boundary(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

pub async fn analyze_topic(
    handle: &ClusterHandle,
    topic: &str,
    max_messages: usize,
    max_duration_ms: u64,
) -> Result<TopicAnalysisReport> {
    // Metadata, ListOffsets and the poll loop are all blocking librdkafka calls.
    crate::blocking::run_blocking(|| {
        analyze_topic_blocking(handle, topic, max_messages, max_duration_ms)
    })
}

fn analyze_topic_blocking(
    handle: &ClusterHandle,
    topic: &str,
    max_messages: usize,
    max_duration_ms: u64,
) -> Result<TopicAnalysisReport> {
    let start = Instant::now();
    let consumer = create_readonly_browser_consumer(handle, "read_uncommitted")?;
    let md = consumer
        .fetch_metadata(Some(topic), handle.timeout())
        .map_err(|e| KafkaUiError::classify_rdkafka_error(&e))?;

    let topic_md = md
        .topics()
        .iter()
        .find(|t| t.name() == topic)
        .ok_or_else(|| KafkaUiError::Kafka(format!("Topic '{topic}' not found")))?;

    let partitions: Vec<(&str, i32)> = topic_md
        .partitions()
        .iter()
        .map(|p| (topic, p.id()))
        .collect();
    let watermarks = fetch_watermarks_batch(handle, &partitions);
    let per_part = (max_messages / partitions.len().max(1)).max(1) as i64;

    let mut tpl = TopicPartitionList::new();
    let mut end_offsets: HashMap<i32, i64> = HashMap::new();
    for &(_, p) in &partitions {
        if let Some(&(low, high)) = watermarks.get(&(topic.to_string(), p)) {
            if high > low {
                let from = (high - per_part).max(low);
                let _ = tpl.add_partition_offset(topic, p, Offset::Offset(from));
                end_offsets.insert(p, high);
            }
        }
    }

    if tpl.count() == 0 {
        return Ok(TopicAnalysisReport {
            topic: topic.to_string(),
            messages_sampled: 0,
            total_bytes: "0".to_string(),
            null_key_count: 0,
            null_key_ratio: 0.0,
            null_value_count: 0,
            tombstone_ratio: 0.0,
            key_size_stats: SizeStats::default(),
            value_size_stats: SizeStats::default(),
            top_keys: Vec::new(),
            partition_stats: Vec::new(),
            elapsed_ms: start.elapsed().as_millis() as u64,
        });
    }

    consumer
        .assign(&tpl)
        .map_err(|e| KafkaUiError::classify_rdkafka_error(&e))?;

    let mut key_sizes = Vec::new();
    let mut val_sizes = Vec::new();
    let mut null_keys = 0usize;
    let mut null_vals = 0usize;
    let mut total_bytes: u64 = 0;
    let mut key_counts: HashMap<String, usize> = HashMap::new();
    let mut part_counts: BTreeMap<i32, (usize, u64)> = BTreeMap::new();
    let mut sampled = 0usize;
    let mut idle = 0usize;

    while sampled < max_messages
        && (start.elapsed().as_millis() as u64) < max_duration_ms
        && !end_offsets.is_empty()
    {
        if let Some(Ok(msg)) = consumer.poll(Duration::from_millis(50)) {
            idle = 0;
            sampled += 1;
            let p = msg.partition();
            let klen = match msg.key() {
                None => {
                    null_keys += 1;
                    0
                }
                Some(b) => {
                    let ks = String::from_utf8_lossy(&b[..b.len().min(256)]);
                    let truncated = truncate_at_char_boundary(&ks, 64).to_string();
                    if key_counts.len() < 10_000 || key_counts.contains_key(&truncated) {
                        *key_counts.entry(truncated).or_default() += 1;
                    }
                    b.len()
                }
            };
            let vlen = match msg.payload() {
                None => {
                    null_vals += 1;
                    0
                }
                Some(b) => b.len(),
            };
            key_sizes.push(klen);
            val_sizes.push(vlen);
            let msg_bytes = (klen + vlen) as u64;
            total_bytes += msg_bytes;

            let entry = part_counts.entry(p).or_default();
            entry.0 += 1;
            entry.1 += msg_bytes;

            if let Some(&end) = end_offsets.get(&p) {
                if msg.offset() + 1 >= end {
                    end_offsets.remove(&p);
                }
            }
        } else {
            idle += 1;
            if idle > 20 {
                break;
            }
        }
    }

    let mut top_keys_vec: Vec<(String, usize)> = key_counts.into_iter().collect();
    top_keys_vec.sort_by_key(|a| std::cmp::Reverse(a.1));
    top_keys_vec.truncate(15);

    let denom = sampled.max(1) as f64;
    let top_keys = top_keys_vec
        .into_iter()
        .map(|(key, count)| KeyFrequency {
            key,
            count,
            share_pct: ((count as f64 / denom) * 10_000.0).round() / 100.0,
        })
        .collect();

    let partition_stats = part_counts
        .into_iter()
        .map(|(partition, (count, bytes))| PartitionSkewStat {
            partition,
            message_count: count,
            bytes: bytes.to_string(),
            share_pct: ((count as f64 / denom) * 10_000.0).round() / 100.0,
        })
        .collect();

    Ok(TopicAnalysisReport {
        topic: topic.to_string(),
        messages_sampled: sampled,
        total_bytes: total_bytes.to_string(),
        null_key_count: null_keys,
        null_key_ratio: ((null_keys as f64 / denom) * 10_000.0).round() / 100.0,
        null_value_count: null_vals,
        tombstone_ratio: ((null_vals as f64 / denom) * 10_000.0).round() / 100.0,
        key_size_stats: compute_size_stats(&mut key_sizes),
        value_size_stats: compute_size_stats(&mut val_sizes),
        top_keys,
        partition_stats,
        elapsed_ms: start.elapsed().as_millis() as u64,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_truncation_never_splits_utf8() {
        let s = "é".repeat(40); // 80 bytes, 2 bytes per char
        let t = truncate_at_char_boundary(&s, 63);
        assert_eq!(t.len(), 62);
        assert_eq!(truncate_at_char_boundary("abc", 64), "abc");
    }

    #[test]
    fn size_stats_percentiles_accurate() {
        let mut sizes: Vec<usize> = (1..=100).collect();
        let stats = compute_size_stats(&mut sizes);
        assert_eq!(stats.min, 1);
        assert_eq!(stats.max, 100);
        assert_eq!(stats.p50, 51);
        assert_eq!(stats.p95, 95);
        assert_eq!(stats.p99, 99);
    }
}
