use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;

use app_storage::activity::ActivityLog;
use app_storage::config::{ClusterProfile, ClustersFile, ConfigRepository};
use app_storage::paths::AppPaths;
use app_storage::secrets::SecretManager;
use dashmap::DashMap;
use kafka_connect::{ConnectClientConfig, KafkaConnectClient};
use kafka_core::browser::CursorStore;
use kafka_core::cluster::{ClusterHandle, ClusterPool};
use kafka_core::error::{KafkaUiError, Result, UiErrorPayload};
use ksqldb::KsqlDbClient;
use parking_lot::RwLock;
use prometheus_client::PrometheusClient;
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
    /// In-memory copy of the clusters YAML (loaded lazily, replaced on every write).
    clusters: RwLock<Option<Arc<ClustersFile>>>,
    /// HTTP clients cached per cluster so keep-alive and client-side caches survive commands.
    sr_clients: DashMap<String, Arc<SchemaRegistryClient>>,
    connect_clients: DashMap<(String, String), Arc<KafkaConnectClient>>,
    ksql_clients: DashMap<String, Arc<KsqlDbClient>>,
    prometheus_clients: DashMap<String, Arc<PrometheusClient>>,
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
            clusters: RwLock::new(None),
            sr_clients: DashMap::new(),
            connect_clients: DashMap::new(),
            ksql_clients: DashMap::new(),
            prometheus_clients: DashMap::new(),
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

    /// Cluster profiles from the in-memory copy; the YAML file is read only on first use.
    pub fn clusters(&self) -> Result<Arc<ClustersFile>> {
        if let Some(file) = self.clusters.read().as_ref() {
            return Ok(file.clone());
        }
        let mut guard = self.clusters.write();
        if let Some(file) = guard.as_ref() {
            return Ok(file.clone());
        }
        let file = Arc::new(self.config_repo.load_clusters()?);
        *guard = Some(file.clone());
        Ok(file)
    }

    /// Applies `f` to a copy of the clusters file and, if it returns `Some`, persists the result
    /// and updates the in-memory copy. Writers are serialized by the lock. `None` = no change.
    pub fn modify_clusters<R>(
        &self,
        f: impl FnOnce(&mut ClustersFile) -> Option<R>,
    ) -> Result<Option<R>> {
        let mut guard = self.clusters.write();
        let mut file = match guard.as_ref() {
            Some(cached) => ClustersFile::clone(cached),
            None => self.config_repo.load_clusters()?,
        };
        let Some(out) = f(&mut file) else {
            return Ok(None);
        };
        self.config_repo.save_clusters(&file)?;
        *guard = Some(Arc::new(file));
        Ok(Some(out))
    }

    /// Drops the in-memory clusters copy so the next access re-reads the YAML file.
    pub fn reload_clusters(&self) {
        *self.clusters.write() = None;
    }

    pub fn find_profile(&self, cluster_id: &str) -> Result<ClusterProfile> {
        self.clusters()?
            .clusters
            .iter()
            .find(|c| c.id == cluster_id)
            .cloned()
            .ok_or_else(|| KafkaUiError::ClusterNotFound(cluster_id.to_string()))
    }

    /// Production Guard without opening a Kafka connection: returns the profile, or
    /// `Err(ReadOnlyCluster)` exactly like `ClusterHandle::writable()`.
    pub fn writable_profile(&self, cluster_id: &str) -> Result<ClusterProfile> {
        let profile = self.find_profile(cluster_id)?;
        if profile.read_only {
            return Err(KafkaUiError::ReadOnlyCluster(profile.name));
        }
        Ok(profile)
    }

    pub fn cluster_handle(&self, cluster_id: &str) -> Result<Arc<ClusterHandle>> {
        let profile = self.find_profile(cluster_id)?;
        self.pool.get_or_connect(&profile)
    }

    /// Evicts the Kafka handle and every cached HTTP client of a cluster. Call after the
    /// cluster's profile or secrets changed.
    pub fn invalidate_cluster(&self, cluster_id: &str) {
        self.pool.evict(cluster_id);
        self.sr_clients.remove(cluster_id);
        self.connect_clients.retain(|(cid, _), _| cid != cluster_id);
        self.ksql_clients.remove(cluster_id);
        self.prometheus_clients.remove(cluster_id);
    }

    /// Invalidates every cluster (e.g. after the secret backend changed).
    pub fn invalidate_all_clusters(&self) {
        for id in self.pool.connected_ids() {
            self.pool.evict(&id);
        }
        self.sr_clients.clear();
        self.connect_clients.clear();
        self.ksql_clients.clear();
        self.prometheus_clients.clear();
    }

    pub fn schema_registry_client(&self, cluster_id: &str) -> Result<Arc<SchemaRegistryClient>> {
        if let Some(client) = self.sr_clients.get(cluster_id) {
            return Ok(client.clone());
        }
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

        let client = SchemaRegistryClient::new(SchemaRegistryClientConfig {
            urls: sr.urls,
            username: sr.username,
            password,
            bearer_token,
            timeout_ms: profile.admin_timeout_ms,
            subjects_cache_ttl_sec: 30,
        })
        .map_err(|e| KafkaUiError::Kafka(e.to_string()))?;
        let client = Arc::new(client);
        self.sr_clients
            .insert(cluster_id.to_string(), client.clone());
        Ok(client)
    }

    pub fn connect_client(
        &self,
        cluster_id: &str,
        connect_name: &str,
    ) -> Result<Arc<KafkaConnectClient>> {
        let key = (cluster_id.to_string(), connect_name.to_string());
        if let Some(client) = self.connect_clients.get(&key) {
            return Ok(client.clone());
        }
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

        let client = KafkaConnectClient::new(ConnectClientConfig {
            name: kc.name,
            base_url: kc.url,
            username: kc.username,
            password,
            timeout_ms: profile.admin_timeout_ms,
        })
        .map_err(|e| KafkaUiError::Kafka(e.to_string()))?;
        let client = Arc::new(client);
        self.connect_clients.insert(key, client.clone());
        Ok(client)
    }

    pub fn ksql_client(&self, profile: &ClusterProfile) -> CmdResult<Arc<KsqlDbClient>> {
        if let Some(client) = self.ksql_clients.get(&profile.id) {
            return Ok(client.clone());
        }
        let url = profile.ksqldb_url.clone().ok_or_else(|| {
            str_err(
                "NOT_CONFIGURED",
                "ksqlDB URL is not configured for this cluster",
            )
        })?;
        let client = KsqlDbClient::new(url, profile.admin_timeout_ms)
            .map_err(|e| str_err("KSQL_ERROR", e.to_string()))?;
        let client = Arc::new(client);
        self.ksql_clients.insert(profile.id.clone(), client.clone());
        Ok(client)
    }

    pub fn prometheus_client(&self, profile: &ClusterProfile) -> CmdResult<Arc<PrometheusClient>> {
        if let Some(client) = self.prometheus_clients.get(&profile.id) {
            return Ok(client.clone());
        }
        let url = profile.prometheus_url.clone().ok_or_else(|| {
            str_err(
                "NOT_CONFIGURED",
                "Prometheus URL is not configured for this cluster",
            )
        })?;
        let client = PrometheusClient::new(url, profile.admin_timeout_ms)
            .map_err(|e| str_err("PROMETHEUS_ERROR", e.to_string()))?;
        let client = Arc::new(client);
        self.prometheus_clients
            .insert(profile.id.clone(), client.clone());
        Ok(client)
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
