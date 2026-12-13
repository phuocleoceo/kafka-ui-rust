pub mod activity;
pub mod config;
pub mod importers;
pub mod logging;
pub mod paths;
pub mod sanitizer;
pub mod secrets;

use thiserror::Error;

pub const BUNDLE_ID: &str = "dev.kafkaui.desktop";
pub const APP_SLUG: &str = "kafka-ui";

#[derive(Debug, Error)]
pub enum StorageError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("YAML serialization error: {0}")]
    Yaml(#[from] serde_yml::Error),
    #[error("JSON serialization error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("Secret store error: {0}")]
    Secret(String),
    #[error("Encryption error: {0}")]
    Crypto(String),
    #[error("Import error: {0}")]
    Import(String),
    #[error("Migration error from version {0}: {1}")]
    Migration(u32, String),
}

pub type Result<T> = std::result::Result<T, StorageError>;
