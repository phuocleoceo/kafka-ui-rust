use std::collections::{BTreeMap, VecDeque};
use std::time::{Duration, Instant};

use rdkafka::admin::AdminOptions;
use rdkafka::consumer::Consumer;
use rdkafka::error::RDKafkaErrorCode;
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::future_producer::DeliveryFuture;
use rdkafka::producer::FutureRecord;
use rdkafka::{Offset, TopicPartitionList};
use serde::{Deserialize, Serialize};
use serde_engine::{encode_string, SerdeContext, TargetPart};

use crate::admin::get_topic_details;
use crate::cluster::{ClusterHandle, WritableCluster};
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

/// Max deliveries awaited concurrently by [`produce_batch`] (librdkafka batches them itself).
const BATCH_MAX_IN_FLIGHT: usize = 64;

/// Partition count of `topic` from one metadata request (blocking call, run off the reactor).
fn topic_partition_count(handle: &ClusterHandle, topic: &str) -> Result<i32> {
    crate::blocking::run_blocking(|| -> Result<i32> {
        let md = handle
            .metadata_consumer()
            .fetch_metadata(Some(topic), handle.timeout())
            .map_err(|e| KafkaUiError::classify_rdkafka_error(&e))?;
        md.topics()
            .iter()
            .find(|t| t.name() == topic)
            .map(|t| t.partitions().len() as i32)
            .ok_or_else(|| KafkaUiError::Kafka(format!("Topic '{topic}' not found")))
    })
}

fn check_partition(topic: &str, partition: Option<i32>, partition_count: i32) -> Result<()> {
    match partition {
        Some(p) if p < 0 || p >= partition_count => Err(KafkaUiError::InvalidPartition {
            topic: topic.to_string(),
            partition: p,
            partition_count,
        }),
        _ => Ok(()),
    }
}

/// A request encoded with its SerDes, owning the bytes a `FutureRecord` borrows.
struct EncodedMessage {
    key: Option<Vec<u8>>,
    value: Option<Vec<u8>>,
    headers: OwnedHeaders,
}

fn encode_request(req: &ProduceMessageRequest) -> Result<EncodedMessage> {
    let key_ctx = SerdeContext::simple(&req.topic, TargetPart::Key);
    let val_ctx = SerdeContext::simple(&req.topic, TargetPart::Value);
    let key = encode_string(&req.key_serde, req.key.as_deref(), &key_ctx)?;
    let value = encode_string(&req.value_serde, req.value.as_deref(), &val_ctx)?;

    let mut headers = OwnedHeaders::new();
    for (k, v) in &req.headers {
        headers = headers.insert(Header {
            key: k.as_str(),
            value: Some(v.as_bytes()),
        });
    }
    Ok(EncodedMessage {
        key,
        value,
        headers,
    })
}

fn build_record<'a>(
    req: &'a ProduceMessageRequest,
    key: Option<&'a [u8]>,
    value: Option<&'a [u8]>,
    headers: OwnedHeaders,
) -> FutureRecord<'a, [u8], [u8]> {
    let mut record: FutureRecord<'a, [u8], [u8]> = FutureRecord::to(&req.topic).headers(headers);
    if let Some(p) = req.partition {
        record = record.partition(p);
    }
    if let Some(kb) = key {
        record = record.key(kb);
    }
    if let Some(vb) = value {
        record = record.payload(vb);
    }
    if let Some(ts) = req
        .timestamp_ms
        .as_deref()
        .and_then(|s| s.parse::<i64>().ok())
    {
        record = record.timestamp(ts);
    }
    record
}

/// Produce a single message (including tombstones with `value: None`).
/// Enforces Production Guard via `&WritableCluster<'_>` and validates partition index.
pub async fn produce_message(
    writable: &WritableCluster<'_>,
    req: &ProduceMessageRequest,
) -> Result<ProduceResult> {
    let handle = writable.handle();

    if req.partition.is_some() {
        let count = topic_partition_count(handle, &req.topic)?;
        check_partition(&req.topic, req.partition, count)?;
    }

    let EncodedMessage {
        key,
        value,
        headers,
    } = encode_request(req)?;
    let record = build_record(req, key.as_deref(), value.as_deref(), headers);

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

/// Build the request for one batch entry (`{"key", "value", "partition", "headers"}` object,
/// or any other JSON value produced as the message value).
fn batch_entry_request(
    topic: &str,
    item: &serde_json::Value,
    key_serde: &str,
    value_serde: &str,
) -> ProduceMessageRequest {
    let text_of = |v: &serde_json::Value| -> Option<String> {
        if v.is_null() {
            None
        } else if let Some(s) = v.as_str() {
            Some(s.to_string())
        } else {
            Some(v.to_string())
        }
    };
    let mut req = ProduceMessageRequest {
        topic: topic.to_string(),
        partition: None,
        key: None,
        value: None,
        key_serde: key_serde.to_string(),
        value_serde: value_serde.to_string(),
        headers: BTreeMap::new(),
        timestamp_ms: None,
    };
    let Some(obj) = item
        .as_object()
        .filter(|o| o.contains_key("value") || o.contains_key("key"))
    else {
        // Any other JSON value is produced as-is as the message value.
        req.value = Some(item.to_string());
        return req;
    };
    req.key = obj.get("key").and_then(text_of);
    req.value = obj.get("value").and_then(text_of);
    req.partition = obj
        .get("partition")
        .and_then(|v| v.as_i64())
        .map(|n| n as i32);
    if let Some(hm) = obj.get("headers").and_then(|v| v.as_object()) {
        for (hk, hv) in hm {
            req.headers.insert(
                hk.clone(),
                hv.as_str().unwrap_or(&hv.to_string()).to_string(),
            );
        }
    }
    req
}

/// Settle the oldest in-flight delivery, recording a failure for its line.
async fn settle_oldest(
    in_flight: &mut VecDeque<(usize, DeliveryFuture)>,
    succeeded: &mut usize,
    line_errors: &mut Vec<BatchLineError>,
) {
    let Some((line, delivery)) = in_flight.pop_front() else {
        return;
    };
    match delivery.await {
        Ok(Ok(_)) => *succeeded += 1,
        Ok(Err((e, _))) => line_errors.push(BatchLineError {
            line,
            error: KafkaUiError::classify_rdkafka_error(&e).to_string(),
        }),
        Err(_) => line_errors.push(BatchLineError {
            line,
            error: "Delivery was canceled (producer shut down)".to_string(),
        }),
    }
}

/// Batch produce from JSONL or JSON array content, reporting line-by-line errors.
///
/// The partition count is looked up once per batch, and up to [`BATCH_MAX_IN_FLIGHT`]
/// messages are in flight at a time instead of awaiting each delivery before the next send.
pub async fn produce_batch(
    writable: &WritableCluster<'_>,
    topic: &str,
    content: &str,
    key_serde: &str,
    value_serde: &str,
) -> Result<BatchProduceResult> {
    let handle = writable.handle();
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

    let requests: Vec<(usize, ProduceMessageRequest)> = entries
        .into_iter()
        .map(|(line, item)| {
            (
                line,
                batch_entry_request(topic, &item, key_serde, value_serde),
            )
        })
        .collect();

    // One metadata lookup for the whole batch, only if some entry pins a partition.
    let partition_count: Option<std::result::Result<i32, String>> = requests
        .iter()
        .any(|(_, r)| r.partition.is_some())
        .then(|| topic_partition_count(handle, topic).map_err(|e| e.to_string()));

    let producer = handle.producer();
    let queue_timeout = handle.timeout();
    let mut in_flight: VecDeque<(usize, DeliveryFuture)> = VecDeque::new();

    for (line, req) in &requests {
        let line = *line;
        let checked: std::result::Result<(), String> = match (&partition_count, req.partition) {
            (Some(Ok(count)), p @ Some(_)) => {
                check_partition(topic, p, *count).map_err(|e| e.to_string())
            }
            (Some(Err(e)), Some(_)) => Err(e.clone()),
            _ => Ok(()),
        };
        let encoded = checked.and_then(|()| encode_request(req).map_err(|e| e.to_string()));
        let EncodedMessage {
            key,
            value,
            headers,
        } = match encoded {
            Ok(enc) => enc,
            Err(error) => {
                line_errors.push(BatchLineError { line, error });
                continue;
            }
        };

        if in_flight.len() >= BATCH_MAX_IN_FLIGHT {
            settle_oldest(&mut in_flight, &mut succeeded, &mut line_errors).await;
        }

        let deadline = Instant::now() + queue_timeout;
        let mut record = build_record(req, key.as_deref(), value.as_deref(), headers);
        loop {
            match producer.send_result(record) {
                Ok(delivery) => {
                    in_flight.push_back((line, delivery));
                    break;
                }
                Err((e, rec))
                    if e.rdkafka_error_code() == Some(RDKafkaErrorCode::QueueFull)
                        && Instant::now() < deadline =>
                {
                    // Local queue full: drain a delivery (or back off) and retry.
                    record = rec;
                    if in_flight.is_empty() {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    } else {
                        settle_oldest(&mut in_flight, &mut succeeded, &mut line_errors).await;
                    }
                }
                Err((e, _)) => {
                    line_errors.push(BatchLineError {
                        line,
                        error: KafkaUiError::classify_rdkafka_error(&e).to_string(),
                    });
                    break;
                }
            }
        }
    }
    while !in_flight.is_empty() {
        settle_oldest(&mut in_flight, &mut succeeded, &mut line_errors).await;
    }
    line_errors.sort_by_key(|e| e.line);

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
