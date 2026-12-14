use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use app_storage::config::{ClusterProfile, SaslMechanism, SecurityProtocol};
use app_storage::secrets::SecretManager;
use dashmap::DashMap;
use kafka_wire::ops::KafkaWireClient;
use kafka_wire::{WireAuth, WireConfig, WireTlsConfig};
use parking_lot::RwLock;
use rdkafka::admin::AdminClient;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::producer::FutureProducer;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use crate::error::{KafkaUiError, Result};
use crate::ssh_tunnel::BrokerRewriteContext;

static CLIENT_SEQ: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClusterFeatures {
    pub kafka_version: String,
    pub delete_topic_enable: bool,
    pub has_authorizer: bool,
    pub supports_incremental_alter_configs: bool,
    pub supports_log_dirs: bool,
    pub supports_quotas: bool,
    pub can_alter_cluster: bool,
    pub can_alter_configs: bool,
    pub can_create_topics: bool,
    pub authorized_operations: Vec<String>,
}

impl Default for ClusterFeatures {
    fn default() -> Self {
        Self {
            kafka_version: "unknown".to_string(),
            delete_topic_enable: true,
            has_authorizer: false,
            supports_incremental_alter_configs: true,
            supports_log_dirs: true,
            supports_quotas: true,
            can_alter_cluster: true,
            can_alter_configs: true,
            can_create_topics: true,
            authorized_operations: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TestConnectionResult {
    pub ok: bool,
    pub latency_ms: u64,
    pub cluster_id: Option<String>,
    pub broker_count: usize,
    pub controller_id: Option<i32>,
    pub kafka_version: String,
    pub error: Option<crate::error::UiErrorPayload>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct ClusterOverview {
    pub cluster_id: String,
    pub name: String,
    pub online: bool,
    pub broker_count: usize,
    pub controller_id: Option<i32>,
    pub topic_count: usize,
    pub internal_topic_count: usize,
    pub partition_count: usize,
    pub under_replicated_partitions: usize,
    pub offline_partitions: usize,
    pub under_min_isr_partitions: usize,
    pub kafka_version: String,
    pub features: ClusterFeatures,
    pub last_refreshed_ms: i64,
}

/// Shared per-cluster token bucket throttler (`PollingThrottler`) to prevent Prod bandwidth saturation.
pub struct PollingThrottler {
    bytes_per_sec: AtomicU64,
    state: Mutex<(Instant, f64)>,
}

impl PollingThrottler {
    pub fn new(bytes_per_sec: u64) -> Self {
        Self {
            bytes_per_sec: AtomicU64::new(bytes_per_sec),
            state: Mutex::new((Instant::now(), bytes_per_sec as f64)),
        }
    }

    pub fn set_rate(&self, bytes_per_sec: u64) {
        self.bytes_per_sec.store(bytes_per_sec, Ordering::Relaxed);
    }

    pub async fn consume(&self, bytes: u64) {
        let rate = self.bytes_per_sec.load(Ordering::Relaxed);
        if rate == 0 || bytes == 0 {
            return;
        }
        let sleep_dur = {
            let mut guard = self.state.lock().await;
            let now = Instant::now();
            let elapsed = now.duration_since(guard.0).as_secs_f64();
            guard.0 = now;
            let rate_f = rate as f64;
            guard.1 = (guard.1 + elapsed * rate_f).min(rate_f * 2.0);
            guard.1 -= bytes as f64;
            if guard.1 < 0.0 {
                let deficit = -guard.1;
                Some(Duration::from_secs_f64(deficit / rate_f))
            } else {
                None
            }
        };
        if let Some(dur) = sleep_dur {
            tokio::time::sleep(dur.min(Duration::from_secs(2))).await;
        }
    }
}

/// Type-state Production Guard: ONLY obtainable via `ClusterHandle::writable()`.
/// Every write operation in `kafka-core` accepts `&WritableCluster<'_>`, so the compiler
/// makes it impossible to bypass the Read-Only check!
pub struct WritableCluster<'a> {
    handle: &'a ClusterHandle,
}

impl<'a> WritableCluster<'a> {
    pub fn handle(&self) -> &'a ClusterHandle {
        self.handle
    }
}

pub struct ClusterHandle {
    pub profile: ClusterProfile,
    secrets: Arc<SecretManager>,
    admin: AdminClient<BrokerRewriteContext>,
    metadata_consumer: BaseConsumer<BrokerRewriteContext>,
    producer: FutureProducer<BrokerRewriteContext>,
    rewrite_ctx: BrokerRewriteContext,
    pub throttler: Arc<PollingThrottler>,
    pub features: RwLock<ClusterFeatures>,
    pub overview_cache: RwLock<Option<ClusterOverview>>,
    /// Short-lived snapshot of ALL topic summaries (internal included, sorted by name).
    /// Search / internal-toggle are applied on this snapshot so typing in the search box
    /// never re-scans the whole cluster.
    pub topics_cache: RwLock<Option<(Instant, Arc<Vec<crate::admin::TopicSummary>>)>>,
    last_used: RwLock<Instant>,
}

impl ClusterHandle {
    pub fn connect(profile: ClusterProfile, secrets: Arc<SecretManager>) -> Result<Self> {
        let rewrite_map = profile
            .ssh_tunnel
            .as_ref()
            .filter(|t| t.enabled)
            .map(|t| t.broker_rewrite_map.clone())
            .unwrap_or_default();
        let rewrite_ctx = BrokerRewriteContext::new(rewrite_map);

        let admin_cfg = build_rdkafka_config(&profile, &secrets, "admin")?;
        let admin: AdminClient<BrokerRewriteContext> = admin_cfg
            .create_with_context(rewrite_ctx.clone())
            .map_err(|e| KafkaUiError::classify_rdkafka_error(&e))?;

        let meta_cfg = build_rdkafka_config(&profile, &secrets, "meta")?;
        let metadata_consumer: BaseConsumer<BrokerRewriteContext> = meta_cfg
            .create_with_context(rewrite_ctx.clone())
            .map_err(|e| KafkaUiError::classify_rdkafka_error(&e))?;

        let mut prod_cfg = build_rdkafka_config(&profile, &secrets, "producer")?;
        prod_cfg.set("message.timeout.ms", profile.admin_timeout_ms.to_string());
        let producer: FutureProducer<BrokerRewriteContext> = prod_cfg
            .create_with_context(rewrite_ctx.clone())
            .map_err(|e| KafkaUiError::classify_rdkafka_error(&e))?;

        Ok(Self {
            throttler: Arc::new(PollingThrottler::new(
                profile.polling_throttle_bytes_per_sec,
            )),
            profile,
            secrets,
            admin,
            metadata_consumer,
            producer,
            rewrite_ctx,
            features: RwLock::new(ClusterFeatures::default()),
            overview_cache: RwLock::new(None),
            topics_cache: RwLock::new(None),
            last_used: RwLock::new(Instant::now()),
        })
    }

    pub fn touch(&self) {
        *self.last_used.write() = Instant::now();
    }

    pub fn idle_duration(&self) -> Duration {
        Instant::now().duration_since(*self.last_used.read())
    }

    /// Production Guard gatekeeper: returns `Err(ReadOnlyCluster)` if cluster is read-only.
    pub fn writable(&self) -> Result<WritableCluster<'_>> {
        self.touch();
        if self.profile.read_only {
            return Err(KafkaUiError::ReadOnlyCluster(self.profile.name.clone()));
        }
        Ok(WritableCluster { handle: self })
    }

    pub fn admin(&self) -> &AdminClient<BrokerRewriteContext> {
        self.touch();
        &self.admin
    }

    pub fn metadata_consumer(&self) -> &BaseConsumer<BrokerRewriteContext> {
        self.touch();
        &self.metadata_consumer
    }

    pub fn producer(&self) -> &FutureProducer<BrokerRewriteContext> {
        self.touch();
        &self.producer
    }

    pub fn rewrite_context(&self) -> BrokerRewriteContext {
        self.rewrite_ctx.clone()
    }

    pub fn secrets(&self) -> &Arc<SecretManager> {
        &self.secrets
    }

    pub fn timeout(&self) -> Duration {
        Duration::from_millis(self.profile.admin_timeout_ms.max(1000))
    }

    pub fn invalidate_overview_cache(&self) {
        *self.overview_cache.write() = None;
        *self.topics_cache.write() = None;
    }

    /// Build a focused `kafka-wire` client reusing profile TLS/SASL credentials.
    pub fn wire_client(&self) -> Result<KafkaWireClient> {
        let auth = match self.profile.security_protocol {
            SecurityProtocol::Plaintext | SecurityProtocol::Ssl => WireAuth::None,
            SecurityProtocol::SaslPlaintext | SecurityProtocol::SaslSsl => {
                let sasl = self.profile.sasl.as_ref().ok_or_else(|| {
                    KafkaUiError::Validation("SASL security protocol requires SASL config".into())
                })?;
                let username = sasl.username.clone().unwrap_or_default();
                let password = sasl
                    .password_secret_ref
                    .as_deref()
                    .and_then(|r| self.secrets.get(r).ok().flatten())
                    .map(|z| z.to_string())
                    .unwrap_or_default();

                match sasl.mechanism {
                    SaslMechanism::Plain => WireAuth::Plain { username, password },
                    SaslMechanism::ScramSha256 => WireAuth::ScramSha256 { username, password },
                    SaslMechanism::ScramSha512 => WireAuth::ScramSha512 { username, password },
                    SaslMechanism::Oauthbearer => WireAuth::OauthBearer { token: password },
                    other => {
                        return Err(KafkaUiError::Wire(kafka_wire::WireError::UnsupportedAuth(
                            format!("{other:?}"),
                        )));
                    }
                }
            }
        };

        let tls = if matches!(
            self.profile.security_protocol,
            SecurityProtocol::Ssl | SecurityProtocol::SaslSsl
        ) {
            let t = self.profile.tls.as_ref();
            Some(WireTlsConfig {
                ca_pem_path: t.and_then(|x| x.ca_location.clone()),
                client_cert_path: t.and_then(|x| x.cert_location.clone()),
                client_key_path: t.and_then(|x| x.key_location.clone()),
            })
        } else {
            None
        };

        let bootstrap_servers: Vec<String> = self
            .profile
            .bootstrap_servers
            .split(',')
            .map(|s| self.rewrite_ctx.rewrite(s.trim()))
            .filter(|s| !s.is_empty())
            .collect();

        Ok(KafkaWireClient::new(WireConfig {
            bootstrap_servers,
            tls,
            auth,
            client_id: make_client_id("wire"),
            timeout_ms: self.profile.admin_timeout_ms,
        }))
    }
}

pub fn make_client_id(role: &str) -> String {
    let ts = chrono::Utc::now().timestamp();
    let seq = CLIENT_SEQ.fetch_add(1, Ordering::Relaxed);
    format!("kafka-ui-{role}-{ts}-{seq}")
}

/// Build a `rdkafka::ClientConfig` with full TLS/SASL/OAUTHBEARER/Cloud-IAM/Advanced property support.
pub fn build_rdkafka_config(
    profile: &ClusterProfile,
    secrets: &SecretManager,
    role: &str,
) -> Result<ClientConfig> {
    let mut cfg = ClientConfig::new();
    cfg.set("bootstrap.servers", &profile.bootstrap_servers);
    cfg.set("client.id", make_client_id(role));
    cfg.set("socket.timeout.ms", profile.admin_timeout_ms.to_string());
    // Never auto-create topics when browsing or inspecting!
    cfg.set("allow.auto.create.topics", "false");

    let proto = match profile.security_protocol {
        SecurityProtocol::Plaintext => "PLAINTEXT",
        SecurityProtocol::Ssl => "SSL",
        SecurityProtocol::SaslPlaintext => "SASL_PLAINTEXT",
        SecurityProtocol::SaslSsl => "SASL_SSL",
    };
    cfg.set("security.protocol", proto);

    if matches!(
        profile.security_protocol,
        SecurityProtocol::Ssl | SecurityProtocol::SaslSsl
    ) {
        if let Some(tls) = &profile.tls {
            if let Some(ca) = &tls.ca_location {
                if !ca.is_empty() {
                    cfg.set("ssl.ca.location", ca);
                }
            }
            if let Some(cert) = &tls.cert_location {
                if !cert.is_empty() {
                    cfg.set("ssl.certificate.location", cert);
                }
            }
            if let Some(key) = &tls.key_location {
                if !key.is_empty() {
                    cfg.set("ssl.key.location", key);
                }
            }
            if let Some(p12) = &tls.pkcs12_location {
                if !p12.is_empty() {
                    cfg.set("ssl.keystore.location", p12);
                }
            }
            if let Some(sref) = &tls.passphrase_secret_ref {
                if let Ok(Some(pass)) = secrets.get(sref) {
                    if tls.pkcs12_location.is_some() {
                        cfg.set("ssl.keystore.password", pass.as_str());
                    } else {
                        cfg.set("ssl.key.password", pass.as_str());
                    }
                }
            }
            if tls.skip_hostname_verification {
                cfg.set("ssl.endpoint.identification.algorithm", "none");
            }
        }
    }

    if matches!(
        profile.security_protocol,
        SecurityProtocol::SaslPlaintext | SecurityProtocol::SaslSsl
    ) {
        if let Some(sasl) = &profile.sasl {
            cfg.set("sasl.mechanism", sasl.mechanism.librdkafka_name());
            match sasl.mechanism {
                SaslMechanism::Plain | SaslMechanism::ScramSha256 | SaslMechanism::ScramSha512 => {
                    if let Some(u) = &sasl.username {
                        cfg.set("sasl.username", u);
                    }
                    if let Some(sref) = &sasl.password_secret_ref {
                        if let Ok(Some(pw)) = secrets.get(sref) {
                            cfg.set("sasl.password", pw.as_str());
                        }
                    }
                }
                SaslMechanism::Oauthbearer | SaslMechanism::AwsMskIam => {
                    cfg.set("sasl.oauthbearer.method", "oidc");
                    if let Some(ep) = &sasl.oauth_token_endpoint {
                        cfg.set("sasl.oauthbearer.token.endpoint.url", ep);
                    }
                    if let Some(cid) = &sasl.oauth_client_id {
                        cfg.set("sasl.oauthbearer.client.id", cid);
                    }
                    if let Some(sref) = &sasl.password_secret_ref {
                        if let Ok(Some(secret)) = secrets.get(sref) {
                            cfg.set("sasl.oauthbearer.client.secret", secret.as_str());
                        }
                    }
                    if let Some(scope) = &sasl.oauth_scope {
                        cfg.set("sasl.oauthbearer.scope", scope);
                    }
                    if !sasl.oauth_extensions.is_empty() {
                        let ext = sasl
                            .oauth_extensions
                            .iter()
                            .map(|(k, v)| format!("{k}={v}"))
                            .collect::<Vec<_>>()
                            .join(",");
                        cfg.set("sasl.oauthbearer.extensions", ext);
                    }
                }
                SaslMechanism::Gssapi => {
                    if let Some(svc) = &sasl.kerberos_service_name {
                        cfg.set("sasl.kerberos.service.name", svc);
                    }
                    if let Some(princ) = &sasl.kerberos_principal {
                        cfg.set("sasl.kerberos.principal", princ);
                    }
                    if let Some(kt) = &sasl.kerberos_keytab {
                        cfg.set("sasl.kerberos.keytab", kt);
                    }
                }
            }
        }
    }

    // Apply user's advanced librdkafka properties last
    for (k, v) in &profile.advanced_properties {
        if !k.trim().is_empty() {
            cfg.set(k.trim(), v.trim());
        }
    }

    Ok(cfg)
}

/// Test cluster connectivity, measuring latency and discovering cluster ID, broker count, and Kafka version.
pub async fn test_connection(
    profile: ClusterProfile,
    secrets: Arc<SecretManager>,
    timeout_ms: u64,
) -> TestConnectionResult {
    let start = Instant::now();
    let mut test_profile = profile.clone();
    test_profile.admin_timeout_ms = timeout_ms.max(1_000);

    let handle = match ClusterHandle::connect(test_profile, secrets) {
        Ok(h) => h,
        Err(e) => {
            return TestConnectionResult {
                ok: false,
                latency_ms: start.elapsed().as_millis() as u64,
                cluster_id: None,
                broker_count: 0,
                controller_id: None,
                kafka_version: "unknown".to_string(),
                error: Some(e.to_ui_payload()),
            };
        }
    };

    let timeout = Duration::from_millis(timeout_ms.max(1_000));
    let meta_res = tokio::task::spawn_blocking(move || {
        let md = handle
            .metadata_consumer()
            .fetch_metadata(None, timeout)
            .map_err(|e| KafkaUiError::classify_rdkafka_error(&e))?;
        let broker_count = md.brokers().len();
        let orig_broker = md.orig_broker_id();
        Ok::<_, KafkaUiError>((handle, broker_count, orig_broker))
    })
    .await;

    match meta_res {
        Ok(Ok((handle, broker_count, controller_id))) => {
            let kafka_version = detect_kafka_version(&handle).await;
            TestConnectionResult {
                ok: true,
                latency_ms: start.elapsed().as_millis() as u64,
                cluster_id: Some(handle.profile.id.clone()),
                broker_count,
                controller_id: Some(controller_id),
                kafka_version,
                error: None,
            }
        }
        Ok(Err(e)) => TestConnectionResult {
            ok: false,
            latency_ms: start.elapsed().as_millis() as u64,
            cluster_id: None,
            broker_count: 0,
            controller_id: None,
            kafka_version: "unknown".to_string(),
            error: Some(e.to_ui_payload()),
        },
        Err(join_err) => TestConnectionResult {
            ok: false,
            latency_ms: start.elapsed().as_millis() as u64,
            cluster_id: None,
            broker_count: 0,
            controller_id: None,
            kafka_version: "unknown".to_string(),
            error: Some(KafkaUiError::Kafka(join_err.to_string()).to_ui_payload()),
        },
    }
}

/// Detect Kafka version:
/// 1) Read broker config `inter.broker.protocol.version`
/// 2) Fallback to `metadata.version`
/// 3) Fallback to `kafka-wire` ApiVersions inference (`>= 3.7`, `>= 4.0`, etc.)
pub async fn detect_kafka_version(handle: &ClusterHandle) -> String {
    if let Ok(brokers) = crate::admin::list_brokers(handle).await {
        if let Some(first) = brokers.first() {
            if let Ok(cfgs) = crate::admin::describe_broker_configs(handle, first.id).await {
                if let Some(ibp) = cfgs
                    .iter()
                    .find(|c| c.name == "inter.broker.protocol.version")
                    .and_then(|c| c.value.as_ref())
                    .filter(|v| !v.is_empty())
                {
                    return ibp.clone();
                }
                if let Some(mv) = cfgs
                    .iter()
                    .find(|c| c.name == "metadata.version")
                    .and_then(|c| c.value.as_ref())
                    .filter(|v| !v.is_empty())
                {
                    return mv.clone();
                }
            }
        }
    }

    if let Ok(wire) = handle.wire_client() {
        if let Ok(inferred) = wire.infer_version_from_api_versions().await {
            return inferred;
        }
    }

    "unknown".to_string()
}

/// Pool managing lazy cluster handles and idle connection eviction.
pub struct ClusterPool {
    handles: DashMap<String, Arc<ClusterHandle>>,
    secrets: Arc<SecretManager>,
}

impl ClusterPool {
    pub fn new(secrets: Arc<SecretManager>) -> Self {
        Self {
            handles: DashMap::new(),
            secrets,
        }
    }

    pub fn get_or_connect(&self, profile: &ClusterProfile) -> Result<Arc<ClusterHandle>> {
        if let Some(existing) = self.handles.get(&profile.id) {
            existing.touch();
            return Ok(existing.clone());
        }
        let handle = Arc::new(ClusterHandle::connect(
            profile.clone(),
            self.secrets.clone(),
        )?);
        self.handles.insert(profile.id.clone(), handle.clone());
        Ok(handle)
    }

    pub fn evict(&self, cluster_id: &str) {
        self.handles.remove(cluster_id);
    }

    pub fn evict_idle(&self, max_idle: Duration) {
        let stale_ids: Vec<String> = self
            .handles
            .iter()
            .filter(|entry| entry.value().idle_duration() > max_idle)
            .map(|entry| entry.key().clone())
            .collect();
        for id in stale_ids {
            tracing::info!(cluster_id = %id, "Closing idle Kafka cluster handle");
            self.handles.remove(&id);
        }
    }

    pub fn connected_ids(&self) -> Vec<String> {
        self.handles.iter().map(|e| e.key().clone()).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use app_storage::config::EnvironmentTag;
    use app_storage::secrets::SessionSecretStore;

    #[test]
    fn production_guard_blocks_write_on_read_only_cluster() {
        let secrets = Arc::new(SecretManager::with_store(Box::new(
            SessionSecretStore::default(),
        )));
        let prod = ClusterProfile::new("prod-cluster", "127.0.0.1:9092", EnvironmentTag::Prod);
        assert!(prod.read_only);
        let handle = ClusterHandle::connect(prod, secrets.clone()).unwrap();
        let err = handle.writable().err().expect("Prod must block writes");
        assert!(matches!(err, KafkaUiError::ReadOnlyCluster(_)));

        let dev = ClusterProfile::new("dev-cluster", "127.0.0.1:9092", EnvironmentTag::Dev);
        let dev_handle = ClusterHandle::connect(dev, secrets).unwrap();
        assert!(dev_handle.writable().is_ok());
    }
}
