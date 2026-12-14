pub mod ops;
pub mod sasl;
pub mod transport;

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum WireError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("TLS configuration error: {0}")]
    Tls(String),
    #[error("SASL authentication failed: {0}")]
    Sasl(String),
    #[error("Protocol encoding/decoding error: {0}")]
    Protocol(String),
    #[error("Broker returned Kafka error code {code}: {message}")]
    KafkaError { code: i16, message: String },
    #[error("API key {api_key} is not supported by this broker (UnsupportedVersion)")]
    UnsupportedVersion { api_key: i16 },
    #[error("Cluster/Topic authorization failed (code {0})")]
    AuthorizationFailed(i16),
    #[error("Wire client does not support authentication mechanism '{0}'")]
    UnsupportedAuth(String),
    #[error("Request timed out")]
    Timeout,
}

pub type Result<T> = std::result::Result<T, WireError>;

#[derive(Debug, Clone)]
pub enum WireAuth {
    None,
    Plain { username: String, password: String },
    ScramSha256 { username: String, password: String },
    ScramSha512 { username: String, password: String },
    OauthBearer { token: String },
}

#[derive(Debug, Clone)]
pub struct WireTlsConfig {
    pub ca_pem_path: Option<String>,
    pub client_cert_path: Option<String>,
    pub client_key_path: Option<String>,
}

#[derive(Debug, Clone)]
pub struct WireConfig {
    pub bootstrap_servers: Vec<String>,
    pub tls: Option<WireTlsConfig>,
    pub auth: WireAuth,
    pub client_id: String,
    pub timeout_ms: u64,
    /// SSH tunnel / Docker listener rewrites applied to every broker endpoint learned from
    /// Metadata or FindCoordinator: exact `host:port` keys first, then host-only keys
    /// (port preserved unless the mapped value carries its own port).
    pub broker_rewrites: BTreeMap<String, String>,
}

impl WireConfig {
    /// Map an advertised broker address to the address we can actually dial.
    pub fn rewrite_addr(&self, addr: &str) -> String {
        if let Some(mapped) = self.broker_rewrites.get(addr) {
            return mapped.clone();
        }
        if let Some((host, port)) = addr.rsplit_once(':') {
            if let Some(mapped_host) = self.broker_rewrites.get(host) {
                if mapped_host.contains(':') {
                    return mapped_host.clone();
                }
                return format!("{mapped_host}:{port}");
            }
        }
        addr.to_string()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BrokerLogDirInfo {
    pub broker_id: i32,
    pub path: String,
    pub error_code: i16,
    pub total_bytes: i64,
    pub usable_bytes: i64,
    pub topics: Vec<TopicLogDirInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TopicLogDirInfo {
    pub topic: String,
    pub partitions: Vec<PartitionLogDirInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PartitionLogDirInfo {
    pub partition: i32,
    pub size_bytes: i64,
    pub offset_lag: i64,
    pub is_future_key: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClientQuotaEntry {
    pub entities: Vec<QuotaEntity>,
    pub values: BTreeMap<String, f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QuotaEntity {
    pub entity_type: String,
    pub entity_name: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PartitionProducerState {
    pub topic: String,
    pub partition: i32,
    pub producer_id: i64,
    pub producer_epoch: i32,
    pub last_sequence: i32,
    pub last_timestamp: i64,
    pub coordinator_epoch: i32,
    pub current_txn_start_offset: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TransactionSummary {
    pub transactional_id: String,
    pub producer_id: i64,
    pub state: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TransactionDetail {
    pub transactional_id: String,
    pub state: String,
    pub transaction_timeout_ms: i32,
    pub transaction_start_time_ms: i64,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub topics: Vec<(String, Vec<i32>)>,
}

/// One group as reported by ListGroups (v4+, so the state is always present).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListedGroupInfo {
    pub group_id: String,
    pub protocol_type: String,
    pub state: String,
    /// KIP-848 group type (`classic` / `consumer` / `share`), ListGroups v5+ only.
    pub group_type: Option<String>,
    /// Broker that answered ListGroups for this group, i.e. its coordinator.
    pub coordinator_id: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupMemberInfo {
    pub member_id: String,
    pub client_id: String,
    pub client_host: String,
    /// `(topic, partitions)` decoded from the consumer-protocol assignment (empty otherwise).
    pub assignments: Vec<(String, Vec<i32>)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupDescription {
    pub group_id: String,
    pub state: String,
    pub protocol_type: String,
    pub members: Vec<GroupMemberInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommittedOffset {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
}

/// Committed offsets (all partitions the group ever committed) plus, optionally, the group
/// description, fetched from the group coordinator.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupOffsetsSnapshot {
    pub group_id: String,
    pub coordinator_id: i32,
    pub description: Option<GroupDescription>,
    pub offsets: Vec<CommittedOffset>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rewrites_exact_and_host_only_addrs() {
        let mut broker_rewrites = BTreeMap::new();
        broker_rewrites.insert(
            "b1.internal:9092".to_string(),
            "127.0.0.1:19092".to_string(),
        );
        broker_rewrites.insert("b2.internal".to_string(), "127.0.0.1".to_string());
        let cfg = WireConfig {
            bootstrap_servers: Vec::new(),
            tls: None,
            auth: WireAuth::None,
            client_id: "t".to_string(),
            timeout_ms: 1000,
            broker_rewrites,
        };
        assert_eq!(cfg.rewrite_addr("b1.internal:9092"), "127.0.0.1:19092");
        assert_eq!(cfg.rewrite_addr("b2.internal:9093"), "127.0.0.1:9093");
        assert_eq!(cfg.rewrite_addr("other:9092"), "other:9092");
    }
}
