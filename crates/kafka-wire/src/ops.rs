use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use bytes::Bytes;
use kafka_protocol::messages::alter_client_quotas_request::{
    EntityData as AlterQuotaEntityData, EntryData as AlterQuotaEntryData,
    OpData as AlterQuotaOpData,
};
use kafka_protocol::messages::describe_producers_request::TopicRequest as ProducersTopicRequest;
use kafka_protocol::messages::metadata_request::MetadataRequestTopic;
use kafka_protocol::messages::offset_fetch_request::OffsetFetchRequestGroup;
use kafka_protocol::messages::{
    AlterClientQuotasRequest, AlterClientQuotasResponse, ApiKey, ConsumerProtocolAssignment,
    DescribeClientQuotasRequest, DescribeClientQuotasResponse, DescribeGroupsRequest,
    DescribeGroupsResponse, DescribeLogDirsRequest, DescribeLogDirsResponse,
    DescribeProducersRequest, DescribeProducersResponse, DescribeTransactionsRequest,
    DescribeTransactionsResponse, FindCoordinatorRequest, FindCoordinatorResponse, GroupId,
    ListGroupsRequest, ListGroupsResponse, ListTransactionsRequest, ListTransactionsResponse,
    MetadataRequest, MetadataResponse, OffsetFetchRequest, OffsetFetchResponse, TopicName,
    TransactionalId,
};
use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, StrBytes};
use tokio::task::JoinSet;
use tokio_rustls::TlsConnector;

use crate::transport::{build_tls_connector, BrokerConnection};
use crate::{
    BrokerLogDirInfo, ClientQuotaEntry, CommittedOffset, GroupDescription, GroupMemberInfo,
    GroupOffsetsSnapshot, ListedGroupInfo, PartitionLogDirInfo, PartitionProducerState,
    QuotaEntity, Result, TopicLogDirInfo, TransactionDetail, TransactionSummary, WireConfig,
    WireError,
};

/// Idle authenticated connections kept per broker address.
const MAX_IDLE_PER_BROKER: usize = 4;
/// Brokers close idle connections after `connections.max.idle.ms` (default 10 min); never
/// hand out a pooled connection older than this.
const MAX_IDLE_AGE: Duration = Duration::from_secs(240);

/// Kafka error codes that mean "ask FindCoordinator again".
const COORDINATOR_LOAD_IN_PROGRESS: i16 = 14;
const COORDINATOR_NOT_AVAILABLE: i16 = 15;
const NOT_COORDINATOR: i16 = 16;

struct IdleConn {
    since: Instant,
    conn: BrokerConnection,
}

struct Inner {
    config: WireConfig,
    /// rustls config built once (PEM files read once), shared by every connection.
    tls: Mutex<Option<TlsConnector>>,
    /// Authenticated connections ready for reuse, keyed by dialed `host:port`.
    idle: Mutex<HashMap<String, Vec<IdleConn>>>,
    /// Index of the last bootstrap server that answered, tried first next time.
    preferred_bootstrap: AtomicUsize,
}

/// Focused Kafka wire-protocol client.
///
/// Cheap to clone (all clones share one connection pool). Each request checks out an
/// authenticated connection for the target broker (or dials one: TCP + TLS + ApiVersions +
/// SASL), and returns it to the pool afterwards. A connection that fails mid-request is
/// dropped; a pooled one that turns out to be dead is replaced once.
#[derive(Clone)]
pub struct KafkaWireClient {
    inner: Arc<Inner>,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn check_error(code: i16, message: Option<&StrBytes>, what: &str) -> Result<()> {
    match code {
        0 => Ok(()),
        29..=31 => Err(WireError::AuthorizationFailed(code)),
        _ => Err(WireError::KafkaError {
            code,
            message: message
                .map(|m| m.to_string())
                .unwrap_or_else(|| format!("{what} failed")),
        }),
    }
}

fn is_coordinator_error(err: &WireError) -> bool {
    matches!(
        err,
        WireError::KafkaError { code, .. } if matches!(
            *code,
            COORDINATOR_LOAD_IN_PROGRESS | COORDINATOR_NOT_AVAILABLE | NOT_COORDINATOR
        )
    )
}

/// Errors that make a per-broker fan-out fail as a whole (retrying other brokers or
/// skipping this one would only hide them).
fn is_fatal_fan_out_error(err: &WireError) -> bool {
    matches!(
        err,
        WireError::UnsupportedVersion { .. }
            | WireError::AuthorizationFailed(_)
            | WireError::UnsupportedAuth(_)
            | WireError::Sasl(_)
            | WireError::Tls(_)
    )
}

/// Decode a classic consumer-protocol member assignment (`version: i16` + struct).
fn decode_assignment(raw: &Bytes) -> Vec<(String, Vec<i32>)> {
    if raw.len() < 2 {
        return Vec::new();
    }
    let version = i16::from_be_bytes([raw[0], raw[1]]).clamp(0, 3);
    let mut body = raw.slice(2..);
    match ConsumerProtocolAssignment::decode(&mut body, version) {
        Ok(a) => a
            .assigned_partitions
            .into_iter()
            .map(|tp| (tp.topic.0.to_string(), tp.partitions))
            .collect(),
        Err(_) => Vec::new(),
    }
}

impl KafkaWireClient {
    pub fn new(config: WireConfig) -> Self {
        Self {
            inner: Arc::new(Inner {
                config,
                tls: Mutex::new(None),
                idle: Mutex::new(HashMap::new()),
                preferred_bootstrap: AtomicUsize::new(0),
            }),
        }
    }

    pub fn config(&self) -> &WireConfig {
        &self.inner.config
    }

    /// Per-broker deadline for one whole operation (dial + auth + request).
    fn deadline(&self) -> Duration {
        Duration::from_millis(self.inner.config.timeout_ms.max(1000))
    }

    fn endpoint(&self, host: &str, port: i32) -> String {
        self.inner.config.rewrite_addr(&format!("{host}:{port}"))
    }

    fn tls_connector(&self) -> Result<Option<TlsConnector>> {
        let Some(tls_cfg) = &self.inner.config.tls else {
            return Ok(None);
        };
        let mut cached = lock(&self.inner.tls);
        if let Some(c) = cached.as_ref() {
            return Ok(Some(c.clone()));
        }
        let connector = build_tls_connector(tls_cfg)?;
        *cached = Some(connector.clone());
        Ok(Some(connector))
    }

    fn take_idle(&self, addr: &str) -> Option<BrokerConnection> {
        let mut idle = lock(&self.inner.idle);
        let list = idle.get_mut(addr)?;
        while let Some(entry) = list.pop() {
            if entry.since.elapsed() < MAX_IDLE_AGE {
                return Some(entry.conn);
            }
        }
        None
    }

    fn checkin(&self, addr: &str, conn: BrokerConnection) {
        let mut idle = lock(&self.inner.idle);
        let list = idle.entry(addr.to_string()).or_default();
        if list.len() < MAX_IDLE_PER_BROKER {
            list.push(IdleConn {
                since: Instant::now(),
                conn,
            });
        }
    }

    /// Returns `(connection, reused_from_pool)`.
    async fn checkout(&self, addr: &str) -> Result<(BrokerConnection, bool)> {
        if let Some(conn) = self.take_idle(addr) {
            return Ok((conn, true));
        }
        let tls = self.tls_connector()?;
        let conn = BrokerConnection::connect_with(addr, &self.inner.config, tls).await?;
        Ok((conn, false))
    }

    /// Checkout a connection to the first reachable bootstrap server.
    async fn checkout_bootstrap(&self) -> Result<(String, BrokerConnection)> {
        let servers = &self.inner.config.bootstrap_servers;
        let mut last_err = WireError::Protocol("No bootstrap servers configured".to_string());
        let first = self.inner.preferred_bootstrap.load(Ordering::Relaxed);
        for i in 0..servers.len() {
            let idx = (first + i) % servers.len();
            match self.checkout(&servers[idx]).await {
                Ok((conn, _)) => {
                    self.inner.preferred_bootstrap.store(idx, Ordering::Relaxed);
                    return Ok((servers[idx].clone(), conn));
                }
                Err(e) => last_err = e,
            }
        }
        Err(last_err)
    }

    /// One request/response round-trip to `addr` on a pooled connection, negotiating the
    /// version in `[min_version, max_version]`; `build` creates the request for that version.
    async fn request<Req, Resp>(
        &self,
        addr: &str,
        api_key: ApiKey,
        min_version: i16,
        max_version: i16,
        build: impl Fn(i16) -> Req,
    ) -> Result<Resp>
    where
        Req: Encodable + HeaderVersion,
        Resp: Decodable + HeaderVersion,
    {
        let mut attempt = 0;
        loop {
            attempt += 1;
            let (mut conn, reused) = self.checkout(addr).await?;
            let version = match conn.negotiated_version(api_key, max_version) {
                Ok(v) if v >= min_version => v,
                Ok(_) => {
                    self.checkin(addr, conn);
                    return Err(WireError::UnsupportedVersion {
                        api_key: api_key as i16,
                    });
                }
                Err(e) => {
                    self.checkin(addr, conn);
                    return Err(e);
                }
            };
            let req = build(version);
            match conn.send_request::<Req, Resp>(api_key, version, &req).await {
                Ok(resp) => {
                    self.checkin(addr, conn);
                    return Ok(resp);
                }
                // A pooled connection may have been closed by the broker while idle:
                // dial a fresh one once.
                Err(WireError::Io(_)) if reused && attempt == 1 => continue,
                Err(e) => return Err(e),
            }
        }
    }

    /// Like [`Self::request`] against the bootstrap servers (first one that answers).
    async fn request_bootstrap<Req, Resp>(
        &self,
        api_key: ApiKey,
        min_version: i16,
        max_version: i16,
        build: impl Fn(i16) -> Req,
    ) -> Result<Resp>
    where
        Req: Encodable + HeaderVersion,
        Resp: Decodable + HeaderVersion,
    {
        let servers = &self.inner.config.bootstrap_servers;
        let mut last_err = WireError::Protocol("No bootstrap servers configured".to_string());
        let first = self.inner.preferred_bootstrap.load(Ordering::Relaxed);
        for i in 0..servers.len() {
            let idx = (first + i) % servers.len();
            match self
                .request(&servers[idx], api_key, min_version, max_version, &build)
                .await
            {
                Ok(resp) => {
                    self.inner.preferred_bootstrap.store(idx, Ordering::Relaxed);
                    return Ok(resp);
                }
                Err(e) if is_fatal_fan_out_error(&e) => return Err(e),
                Err(e) => last_err = e,
            }
        }
        Err(last_err)
    }

    /// Run one operation per broker concurrently, each bounded by the client timeout, so a
    /// dead broker costs one timeout in total instead of one per broker. Sorted by broker id.
    async fn fan_out<P, T, F, Fut>(
        &self,
        targets: Vec<(i32, String, P)>,
        op: F,
    ) -> Vec<(i32, Result<T>)>
    where
        T: Send + 'static,
        F: Fn(KafkaWireClient, String, P) -> Fut,
        Fut: Future<Output = Result<T>> + Send + 'static,
    {
        let deadline = self.deadline();
        let mut set = JoinSet::new();
        for (broker_id, addr, payload) in targets {
            let fut = op(self.clone(), addr, payload);
            set.spawn(async move {
                let res = tokio::time::timeout(deadline, fut)
                    .await
                    .unwrap_or(Err(WireError::Timeout));
                (broker_id, res)
            });
        }
        let mut out = Vec::with_capacity(set.len());
        while let Some(joined) = set.join_next().await {
            match joined {
                Ok(item) => out.push(item),
                Err(e) => tracing::warn!(error = %e, "Wire per-broker task failed"),
            }
        }
        out.sort_by_key(|(id, _)| *id);
        out
    }

    /// Infer broker version hints from negotiated ApiVersions (useful when DescribeConfigs is denied).
    pub async fn infer_version_from_api_versions(&self) -> Result<String> {
        let (addr, conn) = self.checkout_bootstrap().await?;
        let versions = conn.supported_api_versions();
        // ShareGroup APIs (76) -> >= 4.0; DescribeTopicPartitions (75) -> >= 3.7; ConsumerGroupHeartbeat (68) -> >= 3.7;
        // ListTransactions (66) -> >= 3.0; DescribeClientQuotas (48) -> >= 2.6
        let inferred = if versions.contains_key(&76) {
            ">= 4.0"
        } else if versions.contains_key(&75) || versions.contains_key(&68) {
            ">= 3.7"
        } else if versions.contains_key(&66) {
            ">= 3.0"
        } else if versions.contains_key(&48) {
            ">= 2.6"
        } else {
            ">= 2.3"
        };
        self.checkin(&addr, conn);
        Ok(inferred.to_string())
    }

    /// Fetch brokers from Metadata so we can route per-broker APIs (DescribeLogDirs, ListGroups).
    /// Endpoints are passed through the broker rewrite map.
    async fn list_broker_endpoints(&self) -> Result<Vec<(i32, String)>> {
        // empty list = cluster metadata without all topics
        let resp: MetadataResponse = self
            .request_bootstrap(ApiKey::Metadata, 0, 12, |_| {
                MetadataRequest::default().with_topics(Some(Vec::new()))
            })
            .await?;
        Ok(resp
            .brokers
            .iter()
            .map(|b| (b.node_id.0, self.endpoint(b.host.as_str(), b.port)))
            .collect())
    }

    /// Phase 1.2 [P1]: DescribeLogDirs across all cluster brokers (queried concurrently).
    pub async fn describe_log_dirs(&self) -> Result<Vec<BrokerLogDirInfo>> {
        let brokers = self.list_broker_endpoints().await?;
        let targets = brokers
            .into_iter()
            .map(|(id, addr)| (id, addr, ()))
            .collect();
        let responses = self
            .fan_out(targets, |client, addr, _| async move {
                client
                    .request::<DescribeLogDirsRequest, DescribeLogDirsResponse>(
                        &addr,
                        ApiKey::DescribeLogDirs,
                        0,
                        4,
                        // None = all topics
                        |_| DescribeLogDirsRequest::default().with_topics(None),
                    )
                    .await
            })
            .await;

        let mut results = Vec::new();
        let mut any_ok = false;
        let mut last_err = None;
        for (broker_id, res) in responses {
            let resp = match res {
                Ok(r) => r,
                Err(e) if is_fatal_fan_out_error(&e) => return Err(e),
                Err(e) => {
                    tracing::warn!(broker_id, error = %e, "Skipping broker for DescribeLogDirs");
                    last_err = Some(e);
                    continue;
                }
            };
            any_ok = true;
            for dir in resp.results {
                if dir.error_code == 29 || dir.error_code == 31 {
                    return Err(WireError::AuthorizationFailed(dir.error_code));
                }
                let topics = dir
                    .topics
                    .into_iter()
                    .map(|t| TopicLogDirInfo {
                        topic: t.name.0.to_string(),
                        partitions: t
                            .partitions
                            .into_iter()
                            .map(|p| PartitionLogDirInfo {
                                partition: p.partition_index,
                                size_bytes: p.partition_size,
                                offset_lag: p.offset_lag,
                                is_future_key: p.is_future_key,
                            })
                            .collect(),
                    })
                    .collect();

                results.push(BrokerLogDirInfo {
                    broker_id,
                    path: dir.log_dir.to_string(),
                    error_code: dir.error_code,
                    total_bytes: dir.total_bytes,
                    usable_bytes: dir.usable_bytes,
                    topics,
                });
            }
        }

        match last_err {
            Some(e) if !any_ok => Err(e),
            _ => Ok(results),
        }
    }

    /// Phase 2.3: DescribeClientQuotas.
    pub async fn describe_client_quotas(&self) -> Result<Vec<ClientQuotaEntry>> {
        // No components + strict=false = every quota entry.
        let resp: DescribeClientQuotasResponse = self
            .request_bootstrap(ApiKey::DescribeClientQuotas, 0, 1, |_| {
                DescribeClientQuotasRequest::default()
                    .with_components(Vec::new())
                    .with_strict(false)
            })
            .await?;

        if resp.error_code == 31 {
            return Err(WireError::AuthorizationFailed(resp.error_code));
        }
        if resp.error_code != 0 {
            return Err(WireError::KafkaError {
                code: resp.error_code,
                message: resp
                    .error_message
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| "DescribeClientQuotas failed".to_string()),
            });
        }

        let entries = resp
            .entries
            .unwrap_or_default()
            .into_iter()
            .map(|e| {
                let entities = e
                    .entity
                    .into_iter()
                    .map(|ent| QuotaEntity {
                        entity_type: ent.entity_type.to_string(),
                        entity_name: ent.entity_name.map(|s| s.to_string()),
                    })
                    .collect();
                let mut values = BTreeMap::new();
                for v in e.values {
                    values.insert(v.key.to_string(), v.value);
                }
                ClientQuotaEntry { entities, values }
            })
            .collect();

        Ok(entries)
    }

    /// Phase 2.3: AlterClientQuotas (set or remove quota values for user/client-id/ip).
    pub async fn alter_client_quotas(
        &self,
        entities: Vec<QuotaEntity>,
        ops: Vec<(String, Option<f64>)>,
        validate_only: bool,
    ) -> Result<()> {
        let mut entry = AlterQuotaEntryData::default();
        entry.entity = entities
            .into_iter()
            .map(|e| {
                let mut d = AlterQuotaEntityData::default();
                d.entity_type = StrBytes::from_string(e.entity_type);
                d.entity_name = e.entity_name.map(StrBytes::from_string);
                d
            })
            .collect();

        entry.ops = ops
            .into_iter()
            .map(|(key, val)| {
                let mut op = AlterQuotaOpData::default();
                op.key = StrBytes::from_string(key);
                if let Some(v) = val {
                    op.value = v;
                    op.remove = false;
                } else {
                    op.value = 0.0;
                    op.remove = true;
                }
                op
            })
            .collect();

        let mut req = AlterClientQuotasRequest::default();
        req.entries = vec![entry];
        req.validate_only = validate_only;

        let resp: AlterClientQuotasResponse = self
            .request_bootstrap(ApiKey::AlterClientQuotas, 0, 1, |_| req.clone())
            .await?;

        for res in resp.entries {
            if res.error_code != 0 {
                return Err(WireError::KafkaError {
                    code: res.error_code,
                    message: res
                        .error_message
                        .map(|s| s.to_string())
                        .unwrap_or_else(|| "AlterClientQuotas failed".to_string()),
                });
            }
        }
        Ok(())
    }

    /// Phase 3: DescribeProducers (detect active idempotent/transactional producers).
    ///
    /// Each partition is sent only to its current leader (the only broker that can answer),
    /// all leaders in parallel. An empty `partitions` slice means every partition of `topic`.
    pub async fn describe_producers(
        &self,
        topic: &str,
        partitions: &[i32],
    ) -> Result<Vec<PartitionProducerState>> {
        let topic_name = TopicName(StrBytes::from_string(topic.to_string()));
        let md: MetadataResponse = self
            .request_bootstrap(ApiKey::Metadata, 0, 12, |v| {
                let t = MetadataRequestTopic::default().with_name(Some(topic_name.clone()));
                // v0-3 cannot express "do not auto-create" (must stay true).
                MetadataRequest::default()
                    .with_topics(Some(vec![t]))
                    .with_allow_auto_topic_creation(v < 4)
            })
            .await?;

        let endpoints: HashMap<i32, String> = md
            .brokers
            .iter()
            .map(|b| (b.node_id.0, self.endpoint(b.host.as_str(), b.port)))
            .collect();
        let wanted: Option<HashSet<i32>> =
            (!partitions.is_empty()).then(|| partitions.iter().copied().collect());

        let mut by_leader: BTreeMap<i32, Vec<i32>> = BTreeMap::new();
        for t in &md.topics {
            if t.name.as_ref().map(|n| n.0.as_str()) != Some(topic) {
                continue;
            }
            check_error(t.error_code, None, "Metadata")?;
            for p in &t.partitions {
                if wanted
                    .as_ref()
                    .is_some_and(|w| !w.contains(&p.partition_index))
                {
                    continue;
                }
                if p.leader_id.0 >= 0 {
                    by_leader
                        .entry(p.leader_id.0)
                        .or_default()
                        .push(p.partition_index);
                }
            }
        }

        let targets: Vec<(i32, String, Vec<i32>)> = by_leader
            .into_iter()
            .filter_map(|(leader, parts)| {
                endpoints
                    .get(&leader)
                    .map(|addr| (leader, addr.clone(), parts))
            })
            .collect();
        let responses = self
            .fan_out(targets, |client, addr, parts| {
                let name = topic_name.clone();
                async move {
                    client
                        .request::<DescribeProducersRequest, DescribeProducersResponse>(
                            &addr,
                            ApiKey::DescribeProducers,
                            0,
                            0,
                            |_| {
                                let topic_req = ProducersTopicRequest::default()
                                    .with_name(name.clone())
                                    .with_partition_indexes(parts.clone());
                                DescribeProducersRequest::default().with_topics(vec![topic_req])
                            },
                        )
                        .await
                }
            })
            .await;

        let mut all_states = Vec::new();
        for (broker_id, res) in responses {
            let resp = match res {
                Ok(r) => r,
                Err(e) if is_fatal_fan_out_error(&e) => return Err(e),
                Err(e) => {
                    tracing::warn!(broker_id, error = %e, "Skipping broker for DescribeProducers");
                    continue;
                }
            };
            for t in resp.topics {
                for p in t.partitions {
                    if p.error_code != 0 {
                        continue;
                    }
                    for prod in p.active_producers {
                        all_states.push(PartitionProducerState {
                            topic: t.name.0.to_string(),
                            partition: p.partition_index,
                            producer_id: prod.producer_id.0,
                            producer_epoch: prod.producer_epoch,
                            last_sequence: prod.last_sequence,
                            last_timestamp: prod.last_timestamp,
                            coordinator_epoch: prod.coordinator_epoch,
                            current_txn_start_offset: prod.current_txn_start_offset,
                        });
                    }
                }
            }
        }

        Ok(all_states)
    }

    /// Phase 3: ListTransactions across brokers, concurrently (detect hung transactions
    /// holding back LSO).
    pub async fn list_transactions(&self) -> Result<Vec<TransactionSummary>> {
        let brokers = self.list_broker_endpoints().await?;
        let targets = brokers
            .into_iter()
            .map(|(id, addr)| (id, addr, ()))
            .collect();
        let responses = self
            .fan_out(targets, |client, addr, _| async move {
                client
                    .request::<ListTransactionsRequest, ListTransactionsResponse>(
                        &addr,
                        ApiKey::ListTransactions,
                        0,
                        1,
                        |_| ListTransactionsRequest::default(),
                    )
                    .await
            })
            .await;

        let mut results = Vec::new();
        for (broker_id, res) in responses {
            let resp = match res {
                Ok(r) => r,
                Err(e) if is_fatal_fan_out_error(&e) => return Err(e),
                Err(e) => {
                    tracing::warn!(broker_id, error = %e, "Skipping broker for ListTransactions");
                    continue;
                }
            };
            if resp.error_code == 0 {
                for txn in resp.transaction_states {
                    results.push(TransactionSummary {
                        transactional_id: txn.transactional_id.0.to_string(),
                        producer_id: txn.producer_id.0,
                        state: txn.transaction_state.to_string(),
                    });
                }
            }
        }

        Ok(results)
    }

    /// Phase 3: DescribeTransactions for given transactional IDs.
    pub async fn describe_transactions(
        &self,
        transactional_ids: Vec<String>,
    ) -> Result<Vec<TransactionDetail>> {
        let ids: Vec<TransactionalId> = transactional_ids
            .into_iter()
            .map(|id| TransactionalId(StrBytes::from_string(id)))
            .collect();
        let resp: DescribeTransactionsResponse = self
            .request_bootstrap(ApiKey::DescribeTransactions, 0, 0, |_| {
                DescribeTransactionsRequest::default().with_transactional_ids(ids.clone())
            })
            .await?;

        Ok(resp
            .transaction_states
            .into_iter()
            .filter(|t| t.error_code == 0)
            .map(|t| TransactionDetail {
                transactional_id: t.transactional_id.0.to_string(),
                state: t.transaction_state.to_string(),
                transaction_timeout_ms: t.transaction_timeout_ms,
                transaction_start_time_ms: t.transaction_start_time_ms,
                producer_id: t.producer_id.0,
                producer_epoch: t.producer_epoch,
                topics: t
                    .topics
                    .into_iter()
                    .map(|tp| (tp.topic.0.to_string(), tp.partitions))
                    .collect(),
            })
            .collect())
    }

    // ------------------------------------------------------------------------------------
    // Consumer groups
    // ------------------------------------------------------------------------------------

    /// ListGroups (v4+, so every group carries its state) sent to every broker concurrently.
    /// Fails as a whole if any broker fails, so callers never show a silently partial list.
    pub async fn list_groups(&self) -> Result<Vec<ListedGroupInfo>> {
        let brokers = self.list_broker_endpoints().await?;
        let targets = brokers
            .into_iter()
            .map(|(id, addr)| (id, addr, ()))
            .collect();
        let responses = self
            .fan_out(targets, |client, addr, _| async move {
                client
                    .request::<ListGroupsRequest, ListGroupsResponse>(
                        &addr,
                        ApiKey::ListGroups,
                        4,
                        5,
                        |_| ListGroupsRequest::default(),
                    )
                    .await
            })
            .await;

        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for (broker_id, res) in responses {
            let resp = res?;
            check_error(resp.error_code, None, "ListGroups")?;
            for g in resp.groups {
                let group_id = g.group_id.0.to_string();
                if !seen.insert(group_id.clone()) {
                    continue;
                }
                out.push(ListedGroupInfo {
                    group_id,
                    protocol_type: g.protocol_type.to_string(),
                    state: g.group_state.to_string(),
                    group_type: (!g.group_type.is_empty()).then(|| g.group_type.to_string()),
                    coordinator_id: broker_id,
                });
            }
        }
        Ok(out)
    }

    /// FindCoordinator(GROUP) -> `(node_id, rewritten host:port)`.
    pub async fn find_group_coordinator(&self, group_id: &str) -> Result<(i32, String)> {
        let key = StrBytes::from_string(group_id.to_string());
        let resp: FindCoordinatorResponse = self
            .request_bootstrap(ApiKey::FindCoordinator, 0, 4, |v| {
                // key_type 0 = GROUP (the default)
                if v >= 4 {
                    FindCoordinatorRequest::default().with_coordinator_keys(vec![key.clone()])
                } else {
                    FindCoordinatorRequest::default().with_key(key.clone())
                }
            })
            .await?;

        // v4+ answers in `coordinators`, older versions in the top-level fields.
        let (code, message, node_id, host, port) = match resp.coordinators.first() {
            Some(c) => (
                c.error_code,
                c.error_message.clone(),
                c.node_id.0,
                c.host.clone(),
                c.port,
            ),
            None => (
                resp.error_code,
                resp.error_message.clone(),
                resp.node_id.0,
                resp.host.clone(),
                resp.port,
            ),
        };
        check_error(code, message.as_ref(), "FindCoordinator")?;
        if node_id < 0 {
            return Err(WireError::KafkaError {
                code: COORDINATOR_NOT_AVAILABLE,
                message: format!("No coordinator available for group '{group_id}'"),
            });
        }
        Ok((node_id, self.endpoint(host.as_str(), port)))
    }

    /// DescribeGroups for one group on its coordinator.
    pub async fn describe_group_at(
        &self,
        coordinator: &str,
        group_id: &str,
    ) -> Result<GroupDescription> {
        let gid = GroupId(StrBytes::from_string(group_id.to_string()));
        let resp: DescribeGroupsResponse = self
            .request(coordinator, ApiKey::DescribeGroups, 0, 5, |_| {
                DescribeGroupsRequest::default().with_groups(vec![gid.clone()])
            })
            .await?;
        let g = resp
            .groups
            .into_iter()
            .find(|g| g.group_id.0.as_str() == group_id)
            .ok_or_else(|| {
                WireError::Protocol(format!("DescribeGroups returned no entry for '{group_id}'"))
            })?;
        check_error(g.error_code, None, "DescribeGroups")?;

        let protocol_type = g.protocol_type.to_string();
        let is_consumer = protocol_type == "consumer";
        let members = g
            .members
            .into_iter()
            .map(|m| GroupMemberInfo {
                member_id: m.member_id.to_string(),
                client_id: m.client_id.to_string(),
                client_host: m.client_host.to_string(),
                assignments: if is_consumer {
                    decode_assignment(&m.member_assignment)
                } else {
                    Vec::new()
                },
            })
            .collect();
        Ok(GroupDescription {
            group_id: group_id.to_string(),
            state: g.group_state.to_string(),
            protocol_type,
            members,
        })
    }

    /// OffsetFetch with `topics = null`: every partition the group has a committed offset
    /// for, in ONE request to its coordinator (v2+; v8+ uses the `groups` array form).
    pub async fn fetch_committed_offsets_at(
        &self,
        coordinator: &str,
        group_id: &str,
    ) -> Result<Vec<CommittedOffset>> {
        let gid = GroupId(StrBytes::from_string(group_id.to_string()));
        let resp: OffsetFetchResponse = self
            .request(coordinator, ApiKey::OffsetFetch, 2, 8, |v| {
                if v >= 8 {
                    let group = OffsetFetchRequestGroup::default()
                        .with_group_id(gid.clone())
                        .with_topics(None);
                    OffsetFetchRequest::default().with_groups(vec![group])
                } else {
                    OffsetFetchRequest::default()
                        .with_group_id(gid.clone())
                        .with_topics(None)
                }
            })
            .await?;

        let mut out = Vec::new();
        if resp.groups.is_empty() {
            check_error(resp.error_code, None, "OffsetFetch")?;
            for t in resp.topics {
                let topic = t.name.0.to_string();
                for p in t.partitions {
                    if p.error_code == 0 && p.committed_offset >= 0 {
                        out.push(CommittedOffset {
                            topic: topic.clone(),
                            partition: p.partition_index,
                            offset: p.committed_offset,
                        });
                    }
                }
            }
        } else {
            let g = resp
                .groups
                .into_iter()
                .find(|g| g.group_id.0.as_str() == group_id)
                .ok_or_else(|| {
                    WireError::Protocol(format!("OffsetFetch returned no entry for '{group_id}'"))
                })?;
            check_error(g.error_code, None, "OffsetFetch")?;
            for t in g.topics {
                let topic = t.name.0.to_string();
                for p in t.partitions {
                    if p.error_code == 0 && p.committed_offset >= 0 {
                        out.push(CommittedOffset {
                            topic: topic.clone(),
                            partition: p.partition_index,
                            offset: p.committed_offset,
                        });
                    }
                }
            }
        }
        Ok(out)
    }

    /// FindCoordinator + OffsetFetch(all partitions) [+ DescribeGroups] for one group, retrying
    /// once if the coordinator moved. With `require_description = false` a failed
    /// DescribeGroups only leaves `description` empty.
    pub async fn group_snapshot(
        &self,
        group_id: &str,
        with_description: bool,
        require_description: bool,
    ) -> Result<GroupOffsetsSnapshot> {
        let mut attempt = 0;
        loop {
            attempt += 1;
            let (coordinator_id, addr) = self.find_group_coordinator(group_id).await?;
            let offsets = match self.fetch_committed_offsets_at(&addr, group_id).await {
                Ok(o) => o,
                Err(e) if attempt == 1 && is_coordinator_error(&e) => continue,
                Err(e) => return Err(e),
            };
            let description = if with_description {
                match self.describe_group_at(&addr, group_id).await {
                    Ok(d) => Some(d),
                    Err(e) if attempt == 1 && is_coordinator_error(&e) => continue,
                    Err(e) if require_description => return Err(e),
                    Err(e) => {
                        tracing::debug!(group_id, error = %e, "DescribeGroups failed");
                        None
                    }
                }
            } else {
                None
            };
            return Ok(GroupOffsetsSnapshot {
                group_id: group_id.to_string(),
                coordinator_id,
                description,
                offsets,
            });
        }
    }
}
