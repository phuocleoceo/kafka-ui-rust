use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;

use app_storage::activity::ActivityLog;
use app_storage::config::{ClusterProfile, ConfigRepository};
use app_storage::paths::AppPaths;
use app_storage::secrets::SecretManager;
use dashmap::DashMap;
use kafka_connect::{ConnectClientConfig, KafkaConnectClient};
use kafka_core::browser::CursorStore;
use kafka_core::cluster::{ClusterHandle, ClusterPool};
use kafka_core::error::{KafkaUiError, Result, UiErrorPayload};
use schema_registry::{SchemaRegistryClient, SchemaRegistryClientConfig};
use serde_engine::wasm::WasmSerdeRegistry;
use tokio_util::sync::CancellationToken;

pub struct ActiveStreamHandle {
    pub cancel: CancellationToken,
    pub paused: Arc<AtomicBool>,
}

pub struct AppState {
    pub paths: AppPaths,
    pub config_repo: ConfigRepository,
    pub secrets: Arc<SecretManager>,
    pub pool: Arc<ClusterPool>,
    pub activity_log: ActivityLog,
    pub active_streams: DashMap<String, ActiveStreamHandle>,
    pub cursors: Arc<CursorStore>,
    pub wasm_plugins: Arc<WasmSerdeRegistry>,
}

impl AppState {
    pub fn initialize() -> Result<Self> {
        let paths = AppPaths::resolve()?;
        let config_repo = ConfigRepository::new(paths.clone());
        let secrets = Arc::new(SecretManager::auto_detect());
        let pool = Arc::new(ClusterPool::new(secrets.clone()));
        let activity_log = ActivityLog::new(paths.activity_log_file());

        let state = Self {
            paths,
            config_repo,
            secrets,
            pool,
            activity_log,
            active_streams: DashMap::new(),
            cursors: Arc::new(CursorStore::new(256)),
            wasm_plugins: Arc::new(WasmSerdeRegistry::default()),
        };

        Ok(state)
    }

    pub fn spawn_idle_eviction_task(&self) {
        let pool = self.pool.clone();
        let minutes = self
            .config_repo
            .load_settings()
            .map(|s| s.idle_disconnect_minutes)
            .unwrap_or(15);

        tauri::async_runtime::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(60));
            loop {
                interval.tick().await;
                if minutes > 0 {
                    pool.evict_idle(Duration::from_secs(minutes * 60));
                }
            }
        });
    }

    pub fn find_profile(&self, cluster_id: &str) -> Result<ClusterProfile> {
        let file = self.config_repo.load_clusters()?;
        file.clusters
            .into_iter()
            .find(|c| c.id == cluster_id)
            .ok_or_else(|| KafkaUiError::ClusterNotFound(cluster_id.to_string()))
    }

    pub fn cluster_handle(&self, cluster_id: &str) -> Result<Arc<ClusterHandle>> {
        let profile = self.find_profile(cluster_id)?;
        self.pool.get_or_connect(&profile)
    }

    pub fn schema_registry_client(&self, cluster_id: &str) -> Result<SchemaRegistryClient> {
        let profile = self.find_profile(cluster_id)?;
        let sr = profile.schema_registry.ok_or_else(|| {
            KafkaUiError::Validation("Schema Registry is not configured for this cluster".into())
        })?;
        let password = sr
            .password_secret_ref
            .as_deref()
            .and_then(|r| self.secrets.get(r).ok().flatten())
            .map(|z| z.to_string());
        let bearer_token = sr
            .bearer_token_secret_ref
            .as_deref()
            .and_then(|r| self.secrets.get(r).ok().flatten())
            .map(|z| z.to_string());

        SchemaRegistryClient::new(SchemaRegistryClientConfig {
            urls: sr.urls,
            username: sr.username,
            password,
            bearer_token,
            timeout_ms: profile.admin_timeout_ms,
            subjects_cache_ttl_sec: 30,
        })
        .map_err(|e| KafkaUiError::Kafka(e.to_string()))
    }

    pub fn connect_client(
        &self,
        cluster_id: &str,
        connect_name: &str,
    ) -> Result<KafkaConnectClient> {
        let profile = self.find_profile(cluster_id)?;
        let kc = profile
            .kafka_connect
            .into_iter()
            .find(|c| c.name == connect_name)
            .ok_or_else(|| {
                KafkaUiError::Validation(format!(
                    "Kafka Connect cluster '{connect_name}' not configured"
                ))
            })?;
        let password = kc
            .password_secret_ref
            .as_deref()
            .and_then(|r| self.secrets.get(r).ok().flatten())
            .map(|z| z.to_string());

        KafkaConnectClient::new(ConnectClientConfig {
            name: kc.name,
            base_url: kc.url,
            username: kc.username,
            password,
            timeout_ms: profile.admin_timeout_ms,
        })
        .map_err(|e| KafkaUiError::Kafka(e.to_string()))
    }

    pub fn log_write_activity(
        &self,
        cluster_id: &str,
        cluster_name: &str,
        action: &str,
        target: &str,
        details: Option<String>,
        success: bool,
    ) {
        let _ =
            self.activity_log
                .record(cluster_id, cluster_name, action, target, details, success);
    }
}

pub type CmdResult<T> = std::result::Result<T, UiErrorPayload>;

pub fn map_err(err: KafkaUiError) -> UiErrorPayload {
    err.to_ui_payload()
}

pub fn str_err(code: &str, msg: impl Into<String>) -> UiErrorPayload {
    UiErrorPayload {
        code: code.to_string(),
        message: msg.into(),
        hint: None,
    }
}
