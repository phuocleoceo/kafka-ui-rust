use std::collections::BTreeMap;
use std::time::Duration;

use rdkafka::admin::AdminOptions;
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::FutureRecord;
use rdkafka::{Offset, TopicPartitionList};
use serde::{Deserialize, Serialize};
use serde_engine::{encode_string, SerdeContext, TargetPart};

use crate::admin::get_topic_details;
use crate::cluster::WritableCluster;
use crate::error::{KafkaUiError, Result};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProduceMessageRequest {
    pub topic: String,
    pub partition: Option<i32>,
    pub key: Option<String>,
    pub value: Option<String>,
    #[serde(default = "default_serde")]
    pub key_serde: String,
    #[serde(default = "default_serde")]
    pub value_serde: String,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    pub timestamp_ms: Option<String>,
}

fn default_serde() -> String {
    "string".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProduceResult {
    pub partition: i32,
    pub offset: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BatchProduceResult {
    pub total: usize,
    pub succeeded: usize,
    pub failed: usize,
    pub line_errors: Vec<BatchLineError>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BatchLineError {
    pub line: usize,
    pub error: String,
}

/// Produce a single message (including tombstones with `value: None`).
/// Enforces Production Guard via `&WritableCluster<'_>` and validates partition index.
pub async fn produce_message(
    writable: &WritableCluster<'_>,
    req: &ProduceMessageRequest,
) -> Result<ProduceResult> {
    let handle = writable.handle();

    if let Some(p) = req.partition {
        let details = get_topic_details(handle, &req.topic).await?;
        let pcount = details.summary.partition_count as i32;
        if p < 0 || p >= pcount {
            return Err(KafkaUiError::InvalidPartition {
                topic: req.topic.clone(),
                partition: p,
                partition_count: pcount,
            });
        }
    }

    let key_ctx = SerdeContext::simple(&req.topic, TargetPart::Key);
    let val_ctx = SerdeContext::simple(&req.topic, TargetPart::Value);
    let key_bytes = encode_string(&req.key_serde, req.key.as_deref(), &key_ctx)?;
    let val_bytes = encode_string(&req.value_serde, req.value.as_deref(), &val_ctx)?;

    let mut headers = OwnedHeaders::new();
    for (k, v) in &req.headers {
        headers = headers.insert(Header {
            key: k.as_str(),
            value: Some(v.as_bytes()),
        });
    }

    let mut record = FutureRecord::to(&req.topic).headers(headers);
    if let Some(p) = req.partition {
        record = record.partition(p);
    }
    if let Some(kb) = &key_bytes {
        record = record.key(kb.as_slice());
    }
    if let Some(vb) = &val_bytes {
        record = record.payload(vb.as_slice());
    }
    if let Some(ts) = req
        .timestamp_ms
        .as_deref()
        .and_then(|s| s.parse::<i64>().ok())
    {
        record = record.timestamp(ts);
    }

    let (partition, offset) = handle
        .producer()
        .send(record, handle.timeout())
        .await
        .map_err(|(e, _)| KafkaUiError::classify_rdkafka_error(&e))?;

    Ok(ProduceResult {
        partition,
        offset: offset.to_string(),
    })
}

/// Batch produce from JSONL or JSON array content, reporting line-by-line errors.
pub async fn produce_batch(
    writable: &WritableCluster<'_>,
    topic: &str,
    content: &str,
    key_serde: &str,
    value_serde: &str,
) -> Result<BatchProduceResult> {
    let trimmed = content.trim();
    let entries: Vec<(usize, serde_json::Value)> = if trimmed.starts_with('[') {
        let arr: Vec<serde_json::Value> = serde_json::from_str(trimmed)
            .map_err(|e| KafkaUiError::Validation(format!("Invalid JSON array: {e}")))?;
        arr.into_iter()
            .enumerate()
            .map(|(i, v)| (i + 1, v))
            .collect()
    } else {
        trimmed
            .lines()
            .enumerate()
            .filter(|(_, l)| !l.trim().is_empty())
            .map(|(i, l)| {
                let parsed = serde_json::from_str::<serde_json::Value>(l)
                    .unwrap_or_else(|_| serde_json::Value::String(l.to_string()));
                (i + 1, parsed)
            })
            .collect()
    };

    let total = entries.len();
    let mut succeeded = 0usize;
    let mut line_errors = Vec::new();

    for (line, item) in entries {
        let req = if let Some(obj) = item.as_object() {
            if obj.contains_key("value") || obj.contains_key("key") {
                let key = obj.get("key").and_then(|v| {
                    if v.is_null() {
                        None
                    } else if let Some(s) = v.as_str() {
                        Some(s.to_string())
                    } else {
                        Some(v.to_string())
                    }
                });
                let value = obj.get("value").and_then(|v| {
                    if v.is_null() {
                        None
                    } else if let Some(s) = v.as_str() {
                        Some(s.to_string())
                    } else {
                        Some(v.to_string())
                    }
                });
                let partition = obj
                    .get("partition")
                    .and_then(|v| v.as_i64())
                    .map(|n| n as i32);
                let mut headers = BTreeMap::new();
                if let Some(hm) = obj.get("headers").and_then(|v| v.as_object()) {
                    for (hk, hv) in hm {
                        headers.insert(
                            hk.clone(),
                            hv.as_str().unwrap_or(&hv.to_string()).to_string(),
                        );
                    }
                }
                ProduceMessageRequest {
                    topic: topic.to_string(),
                    partition,
                    key,
                    value,
                    key_serde: key_serde.to_string(),
                    value_serde: value_serde.to_string(),
                    headers,
                    timestamp_ms: None,
                }
            } else {
                ProduceMessageRequest {
                    topic: topic.to_string(),
                    partition: None,
                    key: None,
                    value: Some(item.to_string()),
                    key_serde: key_serde.to_string(),
                    value_serde: value_serde.to_string(),
                    headers: BTreeMap::new(),
                    timestamp_ms: None,
                }
            }
        } else {
            ProduceMessageRequest {
                topic: topic.to_string(),
                partition: None,
                key: None,
                value: Some(item.to_string()),
                key_serde: key_serde.to_string(),
                value_serde: value_serde.to_string(),
                headers: BTreeMap::new(),
                timestamp_ms: None,
            }
        };

        match produce_message(writable, &req).await {
            Ok(_) => succeeded += 1,
            Err(e) => line_errors.push(BatchLineError {
                line,
                error: e.to_string(),
            }),
        }
    }

    Ok(BatchProduceResult {
        total,
        succeeded,
        failed: line_errors.len(),
        line_errors,
    })
}

/// Purge / Delete Records up to latest offset (or specified per-partition offsets).
/// Rejects `cleanup.policy=compact`-only topics with a clear error guiding user to Recreate Topic.
pub async fn purge_topic_records(
    writable: &WritableCluster<'_>,
    topic: &str,
    partitions_to_offset: Option<BTreeMap<i32, i64>>,
) -> Result<usize> {
    let handle = writable.handle();
    let details = get_topic_details(handle, topic).await?;

    if let Some(policy) = details.summary.cleanup_policy.as_deref() {
        let policies: Vec<&str> = policy.split(',').map(str::trim).collect();
        if policies.iter().all(|p| p.eq_ignore_ascii_case("compact")) {
            return Err(KafkaUiError::CompactTopicPurgeNotSupported(
                topic.to_string(),
            ));
        }
    }

    let mut tpl = TopicPartitionList::new();
    let mut non_empty_count = 0usize;

    match partitions_to_offset {
        Some(custom) => {
            for (p, off) in custom {
                tpl.add_partition_offset(topic, p, Offset::Offset(off))
                    .map_err(|e| KafkaUiError::Kafka(e.to_string()))?;
                non_empty_count += 1;
            }
        }
        None => {
            for p in &details.partitions {
                let low = p.earliest_offset.parse::<i64>().unwrap_or(0);
                let high = p.latest_offset.parse::<i64>().unwrap_or(0);
                if high > low {
                    tpl.add_partition_offset(topic, p.partition, Offset::Offset(high))
                        .map_err(|e| KafkaUiError::Kafka(e.to_string()))?;
                    non_empty_count += 1;
                }
            }
        }
    }

    if non_empty_count == 0 {
        return Ok(0);
    }

    let opts = AdminOptions::new().operation_timeout(Some(handle.timeout()));
    let _res = handle
        .admin()
        .delete_records(&tpl, &opts)
        .await
        .map_err(|e| KafkaUiError::classify_rdkafka_error(&e))?;

    handle.invalidate_overview_cache();
    Ok(non_empty_count)
}

/// Replay a message (preserving raw key/value/headers and optional timestamp) to a target topic/cluster.
/// Target cluster's `WritableCluster` guard is strictly enforced!
pub async fn replay_message(
    target_writable: &WritableCluster<'_>,
    target_topic: &str,
    target_partition: Option<i32>,
    key_raw: Option<&[u8]>,
    value_raw: Option<&[u8]>,
    headers: &[(String, Option<Vec<u8>>)],
    preserve_timestamp_ms: Option<i64>,
) -> Result<ProduceResult> {
    let handle = target_writable.handle();
    let mut owned_headers = OwnedHeaders::new();
    for (k, v) in headers {
        owned_headers = owned_headers.insert(Header {
            key: k.as_str(),
            value: v.as_deref(),
        });
    }

    let mut record = FutureRecord::to(target_topic).headers(owned_headers);
    if let Some(p) = target_partition {
        record = record.partition(p);
    }
    if let Some(kb) = key_raw {
        record = record.key(kb);
    }
    if let Some(vb) = value_raw {
        record = record.payload(vb);
    }
    if let Some(ts) = preserve_timestamp_ms {
        record = record.timestamp(ts);
    }

    let (partition, offset) = handle
        .producer()
        .send(
            record,
            Duration::from_millis(handle.profile.admin_timeout_ms),
        )
        .await
        .map_err(|(e, _)| KafkaUiError::classify_rdkafka_error(&e))?;

    Ok(ProduceResult {
        partition,
        offset: offset.to_string(),
    })
}
