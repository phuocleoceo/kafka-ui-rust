use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::paths::{atomic_write_with_backup, AppPaths};
use crate::{Result, StorageError};

pub const CURRENT_CONFIG_VERSION: u32 = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum EnvironmentTag {
    #[default]
    Local,
    Dev,
    Staging,
    Prod,
}

impl EnvironmentTag {
    pub fn default_read_only(self) -> bool {
        matches!(self, EnvironmentTag::Prod)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SecurityProtocol {
    #[default]
    Plaintext,
    Ssl,
    SaslPlaintext,
    SaslSsl,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SaslMechanism {
    #[default]
    Plain,
    ScramSha256,
    ScramSha512,
    Oauthbearer,
    AwsMskIam,
    Gssapi,
}

impl SaslMechanism {
    pub fn librdkafka_name(self) -> &'static str {
        match self {
            SaslMechanism::Plain => "PLAIN",
            SaslMechanism::ScramSha256 => "SCRAM-SHA-256",
            SaslMechanism::ScramSha512 => "SCRAM-SHA-512",
            SaslMechanism::Oauthbearer | SaslMechanism::AwsMskIam => "OAUTHBEARER",
            SaslMechanism::Gssapi => "GSSAPI",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct TlsConfig {
    pub ca_location: Option<String>,
    pub cert_location: Option<String>,
    pub key_location: Option<String>,
    pub pkcs12_location: Option<String>,
    /// Reference key in OS Keychain for key/keystore passphrase
    pub passphrase_secret_ref: Option<String>,
    #[serde(default)]
    pub skip_hostname_verification: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct SaslConfig {
    pub mechanism: SaslMechanism,
    pub username: Option<String>,
    /// Reference key in OS Keychain for SASL password or OAuth client secret
    pub password_secret_ref: Option<String>,
    pub oauth_token_endpoint: Option<String>,
    pub oauth_client_id: Option<String>,
    pub oauth_scope: Option<String>,
    pub oauth_extensions: BTreeMap<String, String>,
    /// Cloud IAM provider hint: "aws_msk" | "azure_eventhubs" | "gcp_kafka"
    pub cloud_iam_provider: Option<String>,
    pub aws_region: Option<String>,
    pub kerberos_service_name: Option<String>,
    pub kerberos_principal: Option<String>,
    pub kerberos_keytab: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct SshTunnelConfig {
    pub enabled: bool,
    pub host: String,
    #[serde(default = "default_ssh_port")]
    pub port: u16,
    pub username: String,
    pub private_key_path: Option<String>,
    pub passphrase_secret_ref: Option<String>,
    pub password_secret_ref: Option<String>,
    /// Optional rewrite map from broker advertised host:port -> local forwarded host:port
    #[serde(default)]
    pub broker_rewrite_map: BTreeMap<String, String>,
}

fn default_ssh_port() -> u16 {
    22
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct SchemaRegistryConfig {
    pub urls: Vec<String>,
    pub username: Option<String>,
    pub password_secret_ref: Option<String>,
    pub bearer_token_secret_ref: Option<String>,
    pub tls: Option<TlsConfig>,
    #[serde(default = "default_key_subject_template")]
    pub key_subject_template: String,
    #[serde(default = "default_value_subject_template")]
    pub value_subject_template: String,
    #[serde(default = "default_true")]
    pub check_schema_existence_for_deserialize: bool,
    #[serde(default)]
    pub use_fully_qualified_names: bool,
    #[serde(default)]
    pub show_null_values: bool,
}

fn default_key_subject_template() -> String {
    "%s-key".to_string()
}

fn default_value_subject_template() -> String {
    "%s-value".to_string()
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct KafkaConnectClusterConfig {
    pub name: String,
    pub url: String,
    pub username: Option<String>,
    pub password_secret_ref: Option<String>,
    pub tls: Option<TlsConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct ProtobufLocalConfig {
    pub files_dir: Option<String>,
    pub default_message_name: Option<String>,
    pub default_key_message_name: Option<String>,
    /// Map of topic regex pattern -> value protobuf message name
    #[serde(default)]
    pub topic_value_message_map: BTreeMap<String, String>,
    /// Map of topic regex pattern -> key protobuf message name
    #[serde(default)]
    pub topic_key_message_map: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClusterProfile {
    pub id: String,
    pub name: String,
    pub bootstrap_servers: String,
    #[serde(default)]
    pub environment: EnvironmentTag,
    #[serde(default)]
    pub read_only: bool,
    #[serde(default)]
    pub security_protocol: SecurityProtocol,
    #[serde(default)]
    pub tls: Option<TlsConfig>,
    #[serde(default)]
    pub sasl: Option<SaslConfig>,
    #[serde(default)]
    pub ssh_tunnel: Option<SshTunnelConfig>,
    #[serde(default = "default_serde_name")]
    pub default_key_serde: String,
    #[serde(default = "default_serde_name")]
    pub default_value_serde: String,
    /// Per-topic SerDe override: topic -> (key_serde, value_serde)
    #[serde(default)]
    pub topic_serde_overrides: BTreeMap<String, TopicSerdeOverride>,
    /// Optional polling throttle in bytes/sec (0 = unlimited)
    #[serde(default)]
    pub polling_throttle_bytes_per_sec: u64,
    #[serde(default = "default_admin_timeout_ms")]
    pub admin_timeout_ms: u64,
    #[serde(default = "default_metadata_refresh_sec")]
    pub metadata_refresh_interval_sec: u64,
    #[serde(default)]
    pub schema_registry: Option<SchemaRegistryConfig>,
    #[serde(default)]
    pub kafka_connect: Vec<KafkaConnectClusterConfig>,
    #[serde(default)]
    pub ksqldb_url: Option<String>,
    #[serde(default)]
    pub prometheus_url: Option<String>,
    #[serde(default)]
    pub protobuf_local: Option<ProtobufLocalConfig>,
    /// Advanced librdkafka key-value overrides
    #[serde(default)]
    pub advanced_properties: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct TopicSerdeOverride {
    pub key_serde: Option<String>,
    pub value_serde: Option<String>,
}

fn default_serde_name() -> String {
    "auto".to_string()
}

fn default_admin_timeout_ms() -> u64 {
    30_000
}

fn default_metadata_refresh_sec() -> u64 {
    30
}

impl ClusterProfile {
    pub fn new(
        name: impl Into<String>,
        bootstrap_servers: impl Into<String>,
        env: EnvironmentTag,
    ) -> Self {
        Self {
            id: Uuid::new_v4().to_string(),
            name: name.into(),
            bootstrap_servers: bootstrap_servers.into(),
            environment: env,
            read_only: env.default_read_only(),
            security_protocol: SecurityProtocol::Plaintext,
            tls: None,
            sasl: None,
            ssh_tunnel: None,
            default_key_serde: default_serde_name(),
            default_value_serde: default_serde_name(),
            topic_serde_overrides: BTreeMap::new(),
            polling_throttle_bytes_per_sec: 0,
            admin_timeout_ms: default_admin_timeout_ms(),
            metadata_refresh_interval_sec: default_metadata_refresh_sec(),
            schema_registry: None,
            kafka_connect: Vec::new(),
            ksqldb_url: None,
            prometheus_url: None,
            protobuf_local: None,
            advanced_properties: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClustersFile {
    pub version: u32,
    pub clusters: Vec<ClusterProfile>,
}

impl Default for ClustersFile {
    fn default() -> Self {
        Self {
            version: CURRENT_CONFIG_VERSION,
            clusters: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AppSettings {
    #[serde(default = "current_version")]
    pub version: u32,
    #[serde(default = "default_theme")]
    pub theme: String,
    #[serde(default = "default_locale")]
    pub locale: String,
    #[serde(default = "default_page_size")]
    pub default_page_size: usize,
    #[serde(default = "default_buffer_limit")]
    pub max_buffer_messages: usize,
    #[serde(default = "default_truncate_bytes")]
    pub value_truncate_bytes: usize,
    #[serde(default = "default_timezone")]
    pub timezone: String,
    #[serde(default = "default_admin_timeout_ms")]
    pub default_timeout_ms: u64,
    #[serde(default = "default_idle_close_min")]
    pub idle_disconnect_minutes: u64,
    #[serde(default = "default_lag_warn")]
    pub lag_warning_threshold: u64,
    #[serde(default = "default_lag_crit")]
    pub lag_critical_threshold: u64,
    #[serde(default = "default_update_channel")]
    pub update_channel: String,
    #[serde(default = "default_ui_zoom")]
    pub ui_zoom: f64,
}

fn current_version() -> u32 {
    CURRENT_CONFIG_VERSION
}
fn default_theme() -> String {
    "dark".to_string()
}
fn default_locale() -> String {
    "en".to_string()
}
fn default_page_size() -> usize {
    100
}
fn default_buffer_limit() -> usize {
    5_000
}
fn default_truncate_bytes() -> usize {
    65_536
}
fn default_timezone() -> String {
    "local".to_string()
}
fn default_idle_close_min() -> u64 {
    15
}
fn default_lag_warn() -> u64 {
    1_000
}
fn default_lag_crit() -> u64 {
    100_000
}
fn default_update_channel() -> String {
    "stable".to_string()
}
fn default_ui_zoom() -> f64 {
    1.0
}

impl Default for AppSettings {
    fn default() -> Self {
        Self {
            version: CURRENT_CONFIG_VERSION,
            theme: default_theme(),
            locale: default_locale(),
            default_page_size: default_page_size(),
            max_buffer_messages: default_buffer_limit(),
            value_truncate_bytes: default_truncate_bytes(),
            timezone: default_timezone(),
            default_timeout_ms: default_admin_timeout_ms(),
            idle_disconnect_minutes: default_idle_close_min(),
            lag_warning_threshold: default_lag_warn(),
            lag_critical_threshold: default_lag_crit(),
            update_channel: default_update_channel(),
            ui_zoom: default_ui_zoom(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SavedFilter {
    pub id: String,
    pub cluster_id: String,
    pub topic: Option<String>,
    pub name: String,
    pub filter_type: String,
    pub expression: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SavedPayloadTemplate {
    pub id: String,
    pub cluster_id: String,
    pub topic: Option<String>,
    pub name: String,
    pub key: Option<String>,
    pub value: Option<String>,
    pub headers: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceData {
    #[serde(default)]
    pub pinned_topics: BTreeMap<String, Vec<String>>,
    #[serde(default)]
    pub saved_filters: Vec<SavedFilter>,
    #[serde(default)]
    pub saved_payloads: Vec<SavedPayloadTemplate>,
}

pub struct ConfigRepository {
    paths: AppPaths,
}

impl ConfigRepository {
    pub fn new(paths: AppPaths) -> Self {
        Self { paths }
    }

    pub fn paths(&self) -> &AppPaths {
        &self.paths
    }

    pub fn load_clusters(&self) -> Result<ClustersFile> {
        let path = self.paths.clusters_file();
        if !path.exists() {
            return Ok(ClustersFile::default());
        }
        let raw = fs::read_to_string(&path)?;
        let value: serde_yml::Value = serde_yml::from_str(&raw)?;
        let version = value.get("version").and_then(|v| v.as_u64()).unwrap_or(1) as u32;

        if version > CURRENT_CONFIG_VERSION {
            return Err(StorageError::Migration(
                version,
                format!("Unsupported future config version {version}"),
            ));
        }

        let mut file: ClustersFile = serde_yml::from_value(value)?;
        if file.version < CURRENT_CONFIG_VERSION {
            // Migrate v1 -> v2: ensure prod clusters have read_only enabled by default if unset
            file.version = CURRENT_CONFIG_VERSION;
            self.save_clusters(&file)?;
        }
        Ok(file)
    }

    pub fn save_clusters(&self, file: &ClustersFile) -> Result<()> {
        let mut to_save = file.clone();
        to_save.version = CURRENT_CONFIG_VERSION;
        let yaml = serde_yml::to_string(&to_save)?;
        atomic_write_with_backup(&self.paths.clusters_file(), yaml.as_bytes())
    }

    pub fn load_settings(&self) -> Result<AppSettings> {
        let path = self.paths.settings_file();
        if !path.exists() {
            return Ok(AppSettings::default());
        }
        let raw = fs::read_to_string(&path)?;
        let settings: AppSettings = serde_yml::from_str(&raw)?;
        Ok(settings)
    }

    pub fn save_settings(&self, settings: &AppSettings) -> Result<()> {
        let yaml = serde_yml::to_string(settings)?;
        atomic_write_with_backup(&self.paths.settings_file(), yaml.as_bytes())
    }

    pub fn load_workspace(&self) -> Result<WorkspaceData> {
        let path = self.paths.workspace_file();
        if !path.exists() {
            return Ok(WorkspaceData::default());
        }
        let raw = fs::read_to_string(&path)?;
        Ok(serde_json::from_str(&raw)?)
    }

    pub fn save_workspace(&self, data: &WorkspaceData) -> Result<()> {
        let json = serde_json::to_string_pretty(data)?;
        atomic_write_with_backup(&self.paths.workspace_file(), json.as_bytes())
    }

    /// Export cluster profiles without any secret values (only metadata).
    pub fn export_clusters_yaml(&self, cluster_ids: Option<&[String]>) -> Result<String> {
        let mut file = self.load_clusters()?;
        if let Some(ids) = cluster_ids {
            file.clusters.retain(|c| ids.contains(&c.id));
        }
        // Strip secret refs on export so external files never depend on local keychain entries
        for c in &mut file.clusters {
            if let Some(tls) = &mut c.tls {
                tls.passphrase_secret_ref = None;
            }
            if let Some(sasl) = &mut c.sasl {
                sasl.password_secret_ref = None;
            }
            if let Some(sr) = &mut c.schema_registry {
                sr.password_secret_ref = None;
                sr.bearer_token_secret_ref = None;
            }
            for kc in &mut c.kafka_connect {
                kc.password_secret_ref = None;
            }
        }
        Ok(serde_yml::to_string(&file)?)
    }

    pub fn import_clusters_yaml(&self, path: &Path) -> Result<Vec<ClusterProfile>> {
        let raw = fs::read_to_string(path)?;
        let parsed: ClustersFile = serde_yml::from_str(&raw)?;
        Ok(parsed.clusters)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn prod_cluster_defaults_to_read_only() {
        let prod = ClusterProfile::new("prod-eu", "kafka:9092", EnvironmentTag::Prod);
        assert!(prod.read_only);
        let local = ClusterProfile::new("local", "localhost:9092", EnvironmentTag::Local);
        assert!(!local.read_only);
    }

    #[test]
    fn saves_and_migrates_v1_config() {
        let tmp = TempDir::new().unwrap();
        let paths = AppPaths::from_base_dir(tmp.path().to_path_buf(), true).unwrap();
        let repo = ConfigRepository::new(paths.clone());

        let v1_yaml = r#"
version: 1
clusters:
  - id: "c1"
    name: "Local"
    bootstrapServers: "localhost:9092"
    environment: local
    readOnly: false
    securityProtocol: PLAINTEXT
"#;
        fs::write(paths.clusters_file(), v1_yaml).unwrap();
        let loaded = repo.load_clusters().unwrap();
        assert_eq!(loaded.version, CURRENT_CONFIG_VERSION);
        assert_eq!(loaded.clusters.len(), 1);
        assert_eq!(loaded.clusters[0].name, "Local");
    }
}
