use std::collections::BTreeMap;

use kafka_protocol::messages::alter_client_quotas_request::{
    EntityData as AlterQuotaEntityData, EntryData as AlterQuotaEntryData,
    OpData as AlterQuotaOpData,
};
use kafka_protocol::messages::describe_client_quotas_request::ComponentData;
use kafka_protocol::messages::describe_producers_request::TopicRequest as ProducersTopicRequest;
use kafka_protocol::messages::{
    AlterClientQuotasRequest, AlterClientQuotasResponse, ApiKey, DescribeClientQuotasRequest,
    DescribeClientQuotasResponse, DescribeLogDirsRequest, DescribeLogDirsResponse,
    DescribeProducersRequest, DescribeProducersResponse, DescribeTransactionsRequest,
    DescribeTransactionsResponse, ListTransactionsRequest, ListTransactionsResponse,
    MetadataRequest, MetadataResponse, TopicName, TransactionalId,
};
use kafka_protocol::protocol::StrBytes;

use crate::transport::BrokerConnection;
use crate::{
    BrokerLogDirInfo, ClientQuotaEntry, PartitionLogDirInfo, PartitionProducerState, QuotaEntity,
    Result, TopicLogDirInfo, TransactionDetail, TransactionSummary, WireConfig, WireError,
};

pub struct KafkaWireClient {
    config: WireConfig,
}

impl KafkaWireClient {
    pub fn new(config: WireConfig) -> Self {
        Self { config }
    }

    async fn connect_any_bootstrap(&self) -> Result<BrokerConnection> {
        let mut last_err = WireError::Protocol("No bootstrap servers configured".to_string());
        for addr in &self.config.bootstrap_servers {
            match BrokerConnection::connect(addr, &self.config).await {
                Ok(conn) => return Ok(conn),
                Err(e) => last_err = e,
            }
        }
        Err(last_err)
    }

    /// Infer broker version hints from negotiated ApiVersions (useful when DescribeConfigs is denied).
    pub async fn infer_version_from_api_versions(&self) -> Result<String> {
        let conn = self.connect_any_bootstrap().await?;
        let versions = conn.supported_api_versions();
        // ShareGroup APIs (76) -> >= 4.0; DescribeTopicPartitions (75) -> >= 3.7; ConsumerGroupHeartbeat (68) -> >= 3.7;
        // ListTransactions (66) -> >= 3.0; DescribeClientQuotas (48) -> >= 2.6
        if versions.contains_key(&76) {
            Ok(">= 4.0".to_string())
        } else if versions.contains_key(&75) || versions.contains_key(&68) {
            Ok(">= 3.7".to_string())
        } else if versions.contains_key(&66) {
            Ok(">= 3.0".to_string())
        } else if versions.contains_key(&48) {
            Ok(">= 2.6".to_string())
        } else {
            Ok(">= 2.3".to_string())
        }
    }

    /// Fetch brokers from Metadata so we can route per-broker APIs (DescribeLogDirs, DescribeProducers).
    async fn list_broker_endpoints(&self) -> Result<Vec<(i32, String)>> {
        let mut conn = self.connect_any_bootstrap().await?;
        let ver = conn.negotiated_version(ApiKey::Metadata, 12)?;
        let mut req = MetadataRequest::default();
        req.topics = Some(Vec::new()); // empty list = cluster metadata without all topics
        let resp: MetadataResponse = conn.send_request(ApiKey::Metadata, ver, &req).await?;
        Ok(resp
            .brokers
            .into_iter()
            .map(|b| (b.node_id.0, format!("{}:{}", b.host.as_str(), b.port)))
            .collect())
    }

    /// Phase 1.2 [P1]: DescribeLogDirs across all cluster brokers.
    pub async fn describe_log_dirs(&self) -> Result<Vec<BrokerLogDirInfo>> {
        let brokers = self.list_broker_endpoints().await?;
        let mut results = Vec::new();

        for (broker_id, endpoint) in brokers {
            let mut conn = match BrokerConnection::connect(&endpoint, &self.config).await {
                Ok(c) => c,
                Err(e) => {
                    tracing::warn!(broker_id, error = %e, "Skipping unreachable broker for DescribeLogDirs");
                    continue;
                }
            };
            let ver = conn.negotiated_version(ApiKey::DescribeLogDirs, 4)?;
            let mut req = DescribeLogDirsRequest::default();
            req.topics = None; // None = all topics
            let resp: DescribeLogDirsResponse = conn
                .send_request(ApiKey::DescribeLogDirs, ver, &req)
                .await?;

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

        Ok(results)
    }

    /// Phase 2.3: DescribeClientQuotas.
    pub async fn describe_client_quotas(&self) -> Result<Vec<ClientQuotaEntry>> {
        let mut conn = self.connect_any_bootstrap().await?;
        let ver = conn.negotiated_version(ApiKey::DescribeClientQuotas, 1)?;
        let mut req = DescribeClientQuotasRequest::default();
        req.components = Vec::<ComponentData>::new();
        req.strict = false;

        let resp: DescribeClientQuotasResponse = conn
            .send_request(ApiKey::DescribeClientQuotas, ver, &req)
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
        let mut conn = self.connect_any_bootstrap().await?;
        let ver = conn.negotiated_version(ApiKey::AlterClientQuotas, 1)?;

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

        let resp: AlterClientQuotasResponse = conn
            .send_request(ApiKey::AlterClientQuotas, ver, &req)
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

    /// Phase 3: DescribeProducers per topic partitions (detect active idempotent/transactional producers).
    pub async fn describe_producers(
        &self,
        topic: &str,
        partitions: &[i32],
    ) -> Result<Vec<PartitionProducerState>> {
        let brokers = self.list_broker_endpoints().await?;
        let mut all_states = Vec::new();

        for (_broker_id, endpoint) in brokers {
            let mut conn = match BrokerConnection::connect(&endpoint, &self.config).await {
                Ok(c) => c,
                Err(_) => continue,
            };
            let ver = conn.negotiated_version(ApiKey::DescribeProducers, 0)?;
            let mut topic_req = ProducersTopicRequest::default();
            topic_req.name = TopicName(StrBytes::from_string(topic.to_string()));
            topic_req.partition_indexes = partitions.to_vec();

            let mut req = DescribeProducersRequest::default();
            req.topics = vec![topic_req];

            let resp: DescribeProducersResponse = conn
                .send_request(ApiKey::DescribeProducers, ver, &req)
                .await?;

            for t in resp.topics {
                for p in t.partitions {
                    if p.error_code == 0 {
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
        }

        Ok(all_states)
    }

    /// Phase 3: ListTransactions across brokers (detect hung transactions holding back LSO).
    pub async fn list_transactions(&self) -> Result<Vec<TransactionSummary>> {
        let brokers = self.list_broker_endpoints().await?;
        let mut results = Vec::new();

        for (_broker_id, endpoint) in brokers {
            let mut conn = match BrokerConnection::connect(&endpoint, &self.config).await {
                Ok(c) => c,
                Err(_) => continue,
            };
            let ver = conn.negotiated_version(ApiKey::ListTransactions, 1)?;
            let req = ListTransactionsRequest::default();
            let resp: ListTransactionsResponse = conn
                .send_request(ApiKey::ListTransactions, ver, &req)
                .await?;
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
        let mut conn = self.connect_any_bootstrap().await?;
        let ver = conn.negotiated_version(ApiKey::DescribeTransactions, 0)?;
        let mut req = DescribeTransactionsRequest::default();
        req.transactional_ids = transactional_ids
            .into_iter()
            .map(|id| TransactionalId(StrBytes::from_string(id)))
            .collect();

        let resp: DescribeTransactionsResponse = conn
            .send_request(ApiKey::DescribeTransactions, ver, &req)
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
}
