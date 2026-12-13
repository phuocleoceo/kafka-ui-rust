use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UiErrorPayload {
    pub code: String,
    pub message: String,
    pub hint: Option<String>,
}

#[derive(Debug, Error)]
pub enum KafkaUiError {
    #[error("Cluster '{0}' is in Read-Only mode (Production Guard). Disable Read-Only mode to perform write operations.")]
    ReadOnlyCluster(String),

    #[error("Cluster '{0}' not found")]
    ClusterNotFound(String),

    #[error(
        "Invalid partition {partition} for topic '{topic}' (valid range: 0..{partition_count})"
    )]
    InvalidPartition {
        topic: String,
        partition: i32,
        partition_count: i32,
    },

    #[error("Topic '{0}' uses cleanup.policy=compact only and does not support DeleteRecords. Use 'Recreate Topic' instead.")]
    CompactTopicPurgeNotSupported(String),

    #[error(
        "Consumer group '{group}' must be EMPTY or DEAD to reset offsets (current state: {state})"
    )]
    ConsumerGroupNotResettable { group: String, state: String },

    #[error("Feature '{0}' is not supported by this broker version or provider")]
    UnsupportedFeature(String),

    #[error("Authorization failed: {0}")]
    AuthorizationFailed(String),

    #[error("Connection failed ({category}): {message}")]
    ConnectionFailed {
        category: String,
        message: String,
        hint: Option<String>,
    },

    #[error("Filter compilation/evaluation error: {0}")]
    Filter(String),

    #[error("Kafka client error: {0}")]
    Kafka(String),

    #[error("Wire protocol error: {0}")]
    Wire(#[from] kafka_wire::WireError),

    #[error("SerDe error: {0}")]
    Serde(#[from] serde_engine::SerdeError),

    #[error("Storage error: {0}")]
    Storage(#[from] app_storage::StorageError),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Operation cancelled")]
    Cancelled,

    #[error("Validation error: {0}")]
    Validation(String),
}

pub type Result<T> = std::result::Result<T, KafkaUiError>;

impl KafkaUiError {
    pub fn classify_rdkafka_error(err: &rdkafka::error::KafkaError) -> Self {
        let msg = err.to_string();
        let lower = msg.to_ascii_lowercase();

        if lower.contains("dns") || lower.contains("nodename") || lower.contains("resolve") {
            return Self::ConnectionFailed {
                category: "DNS_RESOLUTION".to_string(),
                message: msg,
                hint: Some(
                    "Check the broker hostname and DNS settings. If connecting to Docker/K8s, verify /etc/hosts or SSH tunnel."
                        .to_string(),
                ),
            };
        }
        if lower.contains("ssl")
            || lower.contains("tls")
            || lower.contains("certificate")
            || lower.contains("handshake")
        {
            return Self::ConnectionFailed {
                category: "TLS_HANDSHAKE".to_string(),
                message: msg,
                hint: Some(
                    "Verify CA certificate path, client cert/key PEM or PKCS12 passphrase, and hostname verification settings."
                        .to_string(),
                ),
            };
        }
        if lower.contains("sasl") || lower.contains("authentication") || lower.contains("auth") {
            return Self::ConnectionFailed {
                category: "SASL_AUTH".to_string(),
                message: msg,
                hint: Some(
                    "Verify SASL mechanism (PLAIN/SCRAM-SHA-256/SCRAM-SHA-512/OAUTHBEARER), username, and password in Keychain."
                        .to_string(),
                ),
            };
        }
        if lower.contains("authorization")
            || lower.contains("topicauthorization")
            || lower.contains("clusterauthorization")
        {
            return Self::AuthorizationFailed(msg);
        }
        if lower.contains("unsupportedversion") || lower.contains("unsupported") {
            return Self::UnsupportedFeature(msg);
        }
        if lower.contains("connection refused")
            || lower.contains("timed out")
            || lower.contains("transport")
        {
            return Self::ConnectionFailed {
                category: "NETWORK_OR_ADVERTISED_LISTENERS".to_string(),
                message: msg,
                hint: Some(
                    "Broker TCP connection failed. Ensure bootstrap port is reachable and that the broker's `advertised.listeners` returns a host reachable from your machine (or configure an SSH Tunnel rewrite)."
                        .to_string(),
                ),
            };
        }

        Self::Kafka(msg)
    }

    pub fn to_ui_payload(&self) -> UiErrorPayload {
        match self {
            Self::ReadOnlyCluster(_) => UiErrorPayload {
                code: "READ_ONLY_CLUSTER".to_string(),
                message: self.to_string(),
                hint: Some("Switch Read-Only mode OFF in Cluster Settings if you intend to modify this cluster.".to_string()),
            },
            Self::ConnectionFailed {
                category,
                message,
                hint,
            } => UiErrorPayload {
                code: category.clone(),
                message: message.clone(),
                hint: hint.clone(),
            },
            Self::CompactTopicPurgeNotSupported(_) => UiErrorPayload {
                code: "COMPACT_TOPIC_PURGE".to_string(),
                message: self.to_string(),
                hint: Some("Use Recreate Topic to wipe a log-compacted topic.".to_string()),
            },
            Self::ConsumerGroupNotResettable { .. } => UiErrorPayload {
                code: "GROUP_NOT_RESETTABLE".to_string(),
                message: self.to_string(),
                hint: Some("Stop all active consumers in this group before resetting offsets.".to_string()),
            },
            Self::UnsupportedFeature(_) => UiErrorPayload {
                code: "UNSUPPORTED_FEATURE".to_string(),
                message: self.to_string(),
                hint: None,
            },
            Self::AuthorizationFailed(_) => UiErrorPayload {
                code: "AUTHORIZATION_FAILED".to_string(),
                message: self.to_string(),
                hint: Some("Your Kafka principal lacks the required ACL permissions for this operation.".to_string()),
            },
            Self::Cancelled => UiErrorPayload {
                code: "CANCELLED".to_string(),
                message: "Operation cancelled".to_string(),
                hint: None,
            },
            other => UiErrorPayload {
                code: "KAFKA_UI_ERROR".to_string(),
                message: other.to_string(),
                hint: None,
            },
        }
    }
}
