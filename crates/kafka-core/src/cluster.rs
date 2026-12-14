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
use rdkafka::metadata::Metadata;
use rdkafka::producer::FutureProducer;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use crate::blocking::run_blocking;
use crate::error::{KafkaUiError, Result};
use crate::ssh_tunnel::BrokerRewriteContext;

static CLIENT_SEQ: AtomicU64 = AtomicU64::new(1);

/// How long a full-cluster metadata snapshot is shared between screens before re-fetching.
const METADATA_TTL: Duration = Duration::from_secs(10);

/// Broker entry of a [`ClusterMetadata`] snapshot.
#[derive(Debug, Clone)]
pub struct BrokerMeta {
    pub id: i32,
    pub host: String,
    pub port: i32,
}

/// Partition entry of a [`ClusterMetadata`] snapshot.
#[derive(Debug, Clone)]
pub struct PartitionMeta {
    pub id: i32,
    pub leader: i32,
    pub replicas: Vec<i32>,
    pub isr: Vec<i32>,
}

/// Topic entry of a [`ClusterMetadata`] snapshot.
#[derive(Debug, Clone)]
pub struct TopicMeta {
    pub name: String,
    pub partitions: Vec<PartitionMeta>,
}

/// Owned copy of a full (all topics) librdkafka Metadata response, shared by the overview,
/// brokers, topics and consumer-group screens.
#[derive(Debug, Clone)]
pub struct ClusterMetadata {
    pub brokers: Vec<BrokerMeta>,
    pub orig_broker_id: i32,
    pub topics: Vec<TopicMeta>,
}

impl ClusterMetadata {
    fn from_rdkafka(md: &Metadata) -> Self {
        Self {
            brokers: md
                .brokers()
                .iter()
                .map(|b| BrokerMeta {
                    id: b.id(),
                    host: b.host().to_string(),
                    port: b.port(),
                })
                .collect(),
            orig_broker_id: md.orig_broker_id(),
            topics: md
                .topics()
                .iter()
                .map(|t| TopicMeta {
                    name: t.name().to_string(),
                    partitions: t
                        .partitions()
                        .iter()
                        .map(|p| PartitionMeta {
                            id: p.id(),
                            leader: p.leader(),
                            replicas: p.replicas().to_vec(),
                            isr: p.isr().to_vec(),
                        })
                        .collect(),
                })
                .collect(),
        }
    }
}

pub type Cached<T> = RwLock<Option<(Instant, Arc<T>)>>;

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
    pub topics_cache: Cached<Vec<crate::admin::TopicSummary>>,
    /// Short-lived consumer group list (see `consumer_groups::list_consumer_groups`).
    pub groups_cache: Cached<Vec<crate::consumer_groups::ConsumerGroupSummary>>,
    /// Full-cluster metadata snapshot (`METADATA_TTL`), fetched by one caller at a time.
    metadata_cache: Cached<ClusterMetadata>,
    metadata_fetch: Mutex<()>,
    /// Version + broker feature probe runs once per handle (or on explicit refresh).
    features_probed_at: parking_lot::Mutex<Option<Instant>>,
    features_probe: Mutex<()>,
    /// One wire client (and its connection pool) per handle.
    wire: parking_lot::Mutex<Option<KafkaWireClient>>,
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
            groups_cache: RwLock::new(None),
            metadata_cache: RwLock::new(None),
            metadata_fetch: Mutex::new(()),
            features_probed_at: parking_lot::Mutex::new(None),
            features_probe: Mutex::new(()),
            wire: parking_lot::Mutex::new(None),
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
        *self.groups_cache.write() = None;
        *self.metadata_cache.write() = None;
    }

    pub fn invalidate_groups_cache(&self) {
        *self.groups_cache.write() = None;
    }

    /// Full-cluster metadata, shared for `METADATA_TTL`. Concurrent callers wait for a single
    /// in-flight fetch instead of each sending their own Metadata request.
    pub async fn cluster_metadata(&self, force_refresh: bool) -> Result<Arc<ClusterMetadata>> {
        let requested_at = Instant::now();
        if !force_refresh {
            let cached = self.metadata_cache.read().clone();
            if let Some((at, md)) = cached {
                if at.elapsed() < METADATA_TTL {
                    return Ok(md);
                }
            }
        }

        let _fetching = self.metadata_fetch.lock().await;
        // Someone else may have fetched while we waited for the lock.
        let cached = self.metadata_cache.read().clone();
        if let Some((at, md)) = cached {
            if at >= requested_at || (!force_refresh && at.elapsed() < METADATA_TTL) {
                return Ok(md);
            }
        }

        let timeout = self.timeout();
        let consumer = self.metadata_consumer();
        let snapshot = run_blocking(|| {
            consumer
                .fetch_metadata(None, timeout)
                .map(|md| ClusterMetadata::from_rdkafka(&md))
        })
        .map_err(|e| KafkaUiError::classify_rdkafka_error(&e))?;
        let snapshot = Arc::new(snapshot);
        *self.metadata_cache.write() = Some((Instant::now(), Arc::clone(&snapshot)));
        Ok(snapshot)
    }

    /// Focused `kafka-wire` client reusing profile TLS/SASL credentials. Built once per handle;
    /// clones share one pool of authenticated broker connections.
    pub fn wire_client(&self) -> Result<KafkaWireClient> {
        let mut slot = self.wire.lock();
        if let Some(client) = slot.as_ref() {
            return Ok(client.clone());
        }
        let client = self.build_wire_client()?;
        *slot = Some(client.clone());
        Ok(client)
    }

    fn build_wire_client(&self) -> Result<KafkaWireClient> {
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

        let broker_rewrites = self
            .profile
            .ssh_tunnel
            .as_ref()
            .filter(|t| t.enabled)
            .map(|t| t.broker_rewrite_map.clone())
            .unwrap_or_default();

        Ok(KafkaWireClient::new(WireConfig {
            bootstrap_servers,
            tls,
            auth,
            client_id: make_client_id("wire"),
            timeout_ms: self.profile.admin_timeout_ms,
            broker_rewrites,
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

    // Builds 3 librdkafka clients and reads keychain secrets: keep it off the async worker.
    let connected = run_blocking(|| ClusterHandle::connect(test_profile, secrets));
    let handle = match connected {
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

    match handle.cluster_metadata(true).await {
        Ok(md) => {
            // Reuses the snapshot above for the broker list (no second Metadata request).
            let kafka_version = detect_kafka_version(&handle).await;
            TestConnectionResult {
                ok: true,
                latency_ms: start.elapsed().as_millis() as u64,
                cluster_id: Some(handle.profile.id.clone()),
                broker_count: md.brokers.len(),
                controller_id: Some(md.orig_broker_id),
                kafka_version,
                error: None,
            }
        }
        Err(e) => TestConnectionResult {
            ok: false,
            latency_ms: start.elapsed().as_millis() as u64,
            cluster_id: None,
            broker_count: 0,
            controller_id: None,
            kafka_version: "unknown".to_string(),
            error: Some(e.to_ui_payload()),
        },
    }
}

/// Detect Kafka version (cached per handle, see [`ensure_features`]):
/// 1) Read broker config `inter.broker.protocol.version`
/// 2) Fallback to `metadata.version`
/// 3) Fallback to `kafka-wire` ApiVersions inference (`>= 3.7`, `>= 4.0`, etc.)
pub async fn detect_kafka_version(handle: &ClusterHandle) -> String {
    ensure_features(handle, false).await.kafka_version
}

/// Kafka version + broker feature flags (`delete.topic.enable`, authorizer), probed ONCE per
/// handle with a single DescribeConfigs call (plus ApiVersions only if that is denied).
/// `force_refresh` re-probes (explicit UI refresh).
pub async fn ensure_features(handle: &ClusterHandle, force_refresh: bool) -> ClusterFeatures {
    let probed_at = *handle.features_probed_at.lock();
    if !force_refresh && probed_at.is_some() {
        return handle.features.read().clone();
    }
    let requested_at = Instant::now();
    let _probing = handle.features_probe.lock().await;
    // A probe that finished while we waited is as good as our own.
    let probed_at = *handle.features_probed_at.lock();
    if probed_at.is_some_and(|at| !force_refresh || at >= requested_at) {
        return handle.features.read().clone();
    }

    let mut features = handle.features.read().clone();
    let mut version: Option<String> = None;

    if let Ok(md) = handle.cluster_metadata(false).await {
        if let Some(broker_id) = md.brokers.iter().map(|b| b.id).min() {
            if let Ok(cfgs) = crate::admin::describe_broker_configs(handle, broker_id).await {
                let value_of = |name: &str| {
                    cfgs.iter()
                        .find(|c| c.name == name)
                        .and_then(|c| c.value.clone())
                        .filter(|v| !v.trim().is_empty())
                };
                version = value_of("inter.broker.protocol.version")
                    .or_else(|| value_of("metadata.version"));
                if let Some(dt) = cfgs.iter().find(|c| c.name == "delete.topic.enable") {
                    features.delete_topic_enable = dt.value.as_deref() != Some("false");
                }
                if let Some(auth) = cfgs.iter().find(|c| c.name == "authorizer.class.name") {
                    features.has_authorizer =
                        auth.value.as_deref().is_some_and(|v| !v.trim().is_empty());
                }
            }
        }
    }

    if version.is_none() {
        if let Ok(wire) = handle.wire_client() {
            if let Ok(inferred) = wire.infer_version_from_api_versions().await {
                version = Some(inferred);
            }
        }
    }

    features.kafka_version = version.unwrap_or_else(|| "unknown".to_string());
    *handle.features.write() = features.clone();
    *handle.features_probed_at.lock() = Some(Instant::now());
    features
}

/// Per-cluster slot: the first caller connects while holding the slot lock, concurrent
/// callers for the same cluster wait for it instead of building their own handle.
type HandleSlot = parking_lot::Mutex<Option<Arc<ClusterHandle>>>;

/// Pool managing lazy cluster handles and idle connection eviction.
pub struct ClusterPool {
    handles: DashMap<String, Arc<HandleSlot>>,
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
        // Clone the slot out so the DashMap shard lock is released before the slow connect.
        let slot = Arc::clone(self.handles.entry(profile.id.clone()).or_default().value());
        let mut guard = slot.lock();
        if let Some(existing) = guard.as_ref() {
            existing.touch();
            return Ok(Arc::clone(existing));
        }
        // Builds 3 librdkafka clients and reads keychain secrets.
        let connected =
            run_blocking(|| ClusterHandle::connect(profile.clone(), self.secrets.clone()));
        let handle = Arc::new(connected?);
        *guard = Some(Arc::clone(&handle));
        Ok(handle)
    }

    pub fn evict(&self, cluster_id: &str) {
        self.handles.remove(cluster_id);
    }

    pub fn evict_idle(&self, max_idle: Duration) {
        // `try_lock`: a slot that is busy connecting is in use, never idle.
        let stale_ids: Vec<String> = self
            .handles
            .iter()
            .filter(|entry| match entry.value().try_lock() {
                Some(slot) => match slot.as_ref() {
                    Some(h) => h.idle_duration() > max_idle,
                    None => true,
                },
                None => false,
            })
            .map(|entry| entry.key().clone())
            .collect();
        for id in stale_ids {
            tracing::info!(cluster_id = %id, "Closing idle Kafka cluster handle");
            self.handles.remove(&id);
        }
    }

    /// Ids with a live handle, including one being connected right now (locked slot), so
    /// "evict all" also drops handles built from a profile that is about to change.
    pub fn connected_ids(&self) -> Vec<String> {
        self.handles
            .iter()
            .filter(|e| match e.value().try_lock() {
                Some(slot) => slot.is_some(),
                None => true,
            })
            .map(|e| e.key().clone())
            .collect()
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
