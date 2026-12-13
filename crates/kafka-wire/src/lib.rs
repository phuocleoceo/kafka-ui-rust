pub mod ops;
pub mod sasl;
pub mod transport;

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
    pub values: std::collections::BTreeMap<String, f64>,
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
