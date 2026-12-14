use std::collections::BTreeMap;
use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::task::Poll;
use std::time::Duration;

use app_storage::sanitizer::sanitize_map;
use reqwest::{Client, Method};
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ConnectError {
    #[error("HTTP error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("Kafka Connect API error (HTTP {status}): {message}")]
    Api { status: u16, message: String },
    #[error("Reset connector offsets requires Kafka Connect >= 3.6 (detected: {0})")]
    ResetOffsetsUnsupported(String),
}

pub type Result<T> = std::result::Result<T, ConnectError>;

#[derive(Debug, Clone)]
pub struct ConnectClientConfig {
    pub name: String,
    pub base_url: String,
    pub username: Option<String>,
    pub password: Option<String>,
    pub timeout_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConnectClusterInfo {
    pub version: String,
    pub commit: Option<String>,
    pub kafka_cluster_id: Option<String>,
    pub supports_reset_offsets: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConnectorTaskStatus {
    pub id: i32,
    pub state: String,
    /// Connect REST returns `worker_id`; the UI receives `workerId`.
    #[serde(alias = "worker_id")]
    pub worker_id: String,
    pub trace: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConnectorSummary {
    pub connect_cluster: String,
    pub name: String,
    pub connector_type: String,
    pub state: String,
    pub worker_id: String,
    pub tasks_total: usize,
    pub tasks_running: usize,
    pub tasks_failed: usize,
    pub connector_class: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConnectorDetails {
    pub summary: ConnectorSummary,
    /// Sensitive config keys are sanitized (`******`) before reaching UI
    pub config: BTreeMap<String, String>,
    pub tasks: Vec<ConnectorTaskStatus>,
    pub topics: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConnectorPluginInfo {
    pub class: String,
    #[serde(rename = "type")]
    pub plugin_type: Option<String>,
    pub version: Option<String>,
}

pub struct KafkaConnectClient {
    config: ConnectClientConfig,
    http: Client,
}

impl KafkaConnectClient {
    pub fn new(config: ConnectClientConfig) -> Result<Self> {
        let http = Client::builder()
            .timeout(Duration::from_millis(config.timeout_ms.max(2000)))
            .build()?;
        Ok(Self { config, http })
    }

    async fn send_json<T: for<'de> Deserialize<'de>>(
        &self,
        method: Method,
        path: &str,
        body: Option<serde_json::Value>,
    ) -> Result<T> {
        let url = format!("{}{}", self.config.base_url.trim_end_matches('/'), path);
        let mut req = self.http.request(method, &url);
        if let Some(u) = &self.config.username {
            req = req.basic_auth(u, self.config.password.as_deref());
        }
        if let Some(b) = body {
            req = req.json(&b);
        }
        let resp = req.send().await?;
        let status = resp.status();
        if status.is_success() {
            Ok(resp.json::<T>().await?)
        } else {
            Err(ConnectError::Api {
                status: status.as_u16(),
                message: resp.text().await.unwrap_or_default(),
            })
        }
    }

    async fn get_value(&self, path: String) -> Result<serde_json::Value> {
        self.send_json(Method::GET, &path, None).await
    }

    async fn send_empty(
        &self,
        method: Method,
        path: &str,
        body: Option<serde_json::Value>,
    ) -> Result<()> {
        let url = format!("{}{}", self.config.base_url.trim_end_matches('/'), path);
        let mut req = self.http.request(method, &url);
        if let Some(u) = &self.config.username {
            req = req.basic_auth(u, self.config.password.as_deref());
        }
        if let Some(b) = body {
            req = req.json(&b);
        }
        let resp = req.send().await?;
        let status = resp.status();
        if status.is_success() {
            Ok(())
        } else {
            Err(ConnectError::Api {
                status: status.as_u16(),
                message: resp.text().await.unwrap_or_default(),
            })
        }
    }

    pub async fn get_cluster_info(&self) -> Result<ConnectClusterInfo> {
        #[derive(Deserialize)]
        struct RawInfo {
            version: String,
            commit: Option<String>,
            kafka_cluster_id: Option<String>,
        }
        let raw: RawInfo = self.send_json(Method::GET, "/", None).await?;
        let supports_reset_offsets = version_at_least(&raw.version, 3, 6);
        Ok(ConnectClusterInfo {
            version: raw.version,
            commit: raw.commit,
            kafka_cluster_id: raw.kafka_cluster_id,
            supports_reset_offsets,
        })
    }

    /// Lists connectors with one request (`?expand=info&expand=status`, Connect >= 2.3), falling
    /// back to bounded-concurrent per-connector status/config lookups on older Connect versions.
    pub async fn list_connectors(&self) -> Result<Vec<ConnectorSummary>> {
        let raw: serde_json::Value = self
            .send_json(Method::GET, "/connectors?expand=info&expand=status", None)
            .await?;

        let mut summaries = match raw {
            serde_json::Value::Array(_) => {
                // Connect < 2.3 ignores `expand` and returns the plain list of names.
                let names: Vec<String> = serde_json::from_value(raw).unwrap_or_default();
                self.list_connectors_fallback(&names).await
            }
            other => match serde_json::from_value::<BTreeMap<String, ExpandedConnector>>(other) {
                Ok(expanded) => expanded
                    .into_iter()
                    .filter_map(|(name, entry)| self.summary_from_expanded(name, entry))
                    .collect(),
                Err(_) => {
                    let names: Vec<String> =
                        self.send_json(Method::GET, "/connectors", None).await?;
                    self.list_connectors_fallback(&names).await
                }
            },
        };
        summaries.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(summaries)
    }

    fn summary_from_expanded(
        &self,
        name: String,
        entry: ExpandedConnector,
    ) -> Option<ConnectorSummary> {
        let status = entry.status?;
        let connector_class = entry
            .info
            .and_then(|info| info.config.get("connector.class").cloned());
        Some(build_summary(
            &self.config.name,
            name,
            status,
            connector_class,
        ))
    }

    async fn list_connectors_fallback(&self, names: &[String]) -> Vec<ConnectorSummary> {
        const MAX_IN_FLIGHT: usize = 8;
        let mut summaries = Vec::with_capacity(names.len());
        for chunk in names.chunks(MAX_IN_FLIGHT) {
            let results = join_all(chunk.iter().map(|n| self.fetch_summary(n)).collect()).await;
            summaries.extend(results.into_iter().flatten());
        }
        summaries
    }

    /// Status + config (for `connector.class`) fetched concurrently; topics are not needed here.
    async fn fetch_summary(&self, name: &str) -> Result<ConnectorSummary> {
        let enc = url::form_urlencoded::byte_serialize(name.as_bytes()).collect::<String>();
        let mut responses = join_all(vec![
            self.get_value(format!("/connectors/{enc}/status")),
            self.get_value(format!("/connectors/{enc}/config")),
        ])
        .await
        .into_iter();
        let status = parse_status(responses.next())?;
        let raw_cfg = parse_config(responses.next());
        let connector_class = raw_cfg.get("connector.class").cloned();
        Ok(build_summary(
            &self.config.name,
            name.to_string(),
            status,
            connector_class,
        ))
    }

    pub async fn get_connector_details(&self, name: &str) -> Result<ConnectorDetails> {
        let enc = url::form_urlencoded::byte_serialize(name.as_bytes()).collect::<String>();

        // Status, config and topics are independent: fetch them concurrently.
        let mut responses = join_all(vec![
            self.get_value(format!("/connectors/{enc}/status")),
            self.get_value(format!("/connectors/{enc}/config")),
            self.get_value(format!("/connectors/{enc}/topics")),
        ])
        .await
        .into_iter();
        let status = parse_status(responses.next())?;
        let raw_cfg = parse_config(responses.next());
        let topics: Vec<String> = responses
            .next()
            .and_then(|r| r.ok())
            .and_then(|v| {
                v.get(name)
                    .and_then(|inner| inner.get("topics"))
                    .and_then(|arr| arr.as_array())
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|t| t.as_str().map(String::from))
                            .collect()
                    })
            })
            .unwrap_or_default();

        let connector_class = raw_cfg.get("connector.class").cloned();
        let config = sanitize_map(&raw_cfg);
        let tasks = status.tasks.clone();
        let summary = build_summary(&self.config.name, name.to_string(), status, connector_class);

        Ok(ConnectorDetails {
            summary,
            config,
            tasks,
            topics,
        })
    }

    pub async fn list_plugins(&self) -> Result<Vec<ConnectorPluginInfo>> {
        self.send_json(Method::GET, "/connector-plugins", None)
            .await
    }

    pub async fn validate_plugin_config(
        &self,
        plugin_class: &str,
        config: BTreeMap<String, String>,
    ) -> Result<serde_json::Value> {
        let enc = url::form_urlencoded::byte_serialize(plugin_class.as_bytes()).collect::<String>();
        self.send_json(
            Method::PUT,
            &format!("/connector-plugins/{enc}/config/validate"),
            Some(serde_json::to_value(config).unwrap_or_default()),
        )
        .await
    }

    pub async fn create_connector(
        &self,
        name: &str,
        config: BTreeMap<String, String>,
    ) -> Result<serde_json::Value> {
        self.send_json(
            Method::POST,
            "/connectors",
            Some(serde_json::json!({ "name": name, "config": config })),
        )
        .await
    }

    pub async fn update_connector_config(
        &self,
        name: &str,
        config: BTreeMap<String, String>,
    ) -> Result<serde_json::Value> {
        let enc = url::form_urlencoded::byte_serialize(name.as_bytes()).collect::<String>();
        self.send_json(
            Method::PUT,
            &format!("/connectors/{enc}/config"),
            Some(serde_json::to_value(config).unwrap_or_default()),
        )
        .await
    }

    pub async fn delete_connector(&self, name: &str) -> Result<()> {
        let enc = url::form_urlencoded::byte_serialize(name.as_bytes()).collect::<String>();
        self.send_empty(Method::DELETE, &format!("/connectors/{enc}"), None)
            .await
    }

    pub async fn pause_connector(&self, name: &str) -> Result<()> {
        let enc = url::form_urlencoded::byte_serialize(name.as_bytes()).collect::<String>();
        self.send_empty(Method::PUT, &format!("/connectors/{enc}/pause"), None)
            .await
    }

    pub async fn resume_connector(&self, name: &str) -> Result<()> {
        let enc = url::form_urlencoded::byte_serialize(name.as_bytes()).collect::<String>();
        self.send_empty(Method::PUT, &format!("/connectors/{enc}/resume"), None)
            .await
    }

    pub async fn stop_connector(&self, name: &str) -> Result<()> {
        let enc = url::form_urlencoded::byte_serialize(name.as_bytes()).collect::<String>();
        self.send_empty(Method::PUT, &format!("/connectors/{enc}/stop"), None)
            .await
    }

    pub async fn restart_connector(
        &self,
        name: &str,
        include_tasks: bool,
        only_failed: bool,
    ) -> Result<()> {
        let enc = url::form_urlencoded::byte_serialize(name.as_bytes()).collect::<String>();
        let path = format!(
            "/connectors/{enc}/restart?includeTasks={include_tasks}&onlyFailed={only_failed}"
        );
        self.send_empty(Method::POST, &path, None).await
    }

    pub async fn restart_task(&self, name: &str, task_id: i32) -> Result<()> {
        let enc = url::form_urlencoded::byte_serialize(name.as_bytes()).collect::<String>();
        self.send_empty(
            Method::POST,
            &format!("/connectors/{enc}/tasks/{task_id}/restart"),
            None,
        )
        .await
    }

    /// KIP-875: Reset Connector Offsets (requires Kafka Connect >= 3.6; connector should be STOPPED).
    pub async fn reset_connector_offsets(&self, name: &str) -> Result<()> {
        let info = self.get_cluster_info().await?;
        if !info.supports_reset_offsets {
            return Err(ConnectError::ResetOffsetsUnsupported(info.version));
        }
        let enc = url::form_urlencoded::byte_serialize(name.as_bytes()).collect::<String>();
        self.send_empty(Method::DELETE, &format!("/connectors/{enc}/offsets"), None)
            .await
    }
}

#[derive(Deserialize)]
struct RawStatus {
    #[serde(rename = "type")]
    connector_type: Option<String>,
    connector: RawConnState,
    tasks: Vec<ConnectorTaskStatus>,
}

#[derive(Deserialize)]
struct RawConnState {
    state: String,
    worker_id: String,
}

#[derive(Deserialize)]
struct RawConnectorInfo {
    #[serde(default)]
    config: BTreeMap<String, String>,
}

/// One entry of `GET /connectors?expand=info&expand=status`.
#[derive(Deserialize)]
struct ExpandedConnector {
    info: Option<RawConnectorInfo>,
    status: Option<RawStatus>,
}

fn parse_status(resp: Option<Result<serde_json::Value>>) -> Result<RawStatus> {
    let value = resp.ok_or_else(|| ConnectError::Api {
        status: 0,
        message: "Missing connector status response".to_string(),
    })??;
    serde_json::from_value(value).map_err(|e| ConnectError::Api {
        status: 0,
        message: format!("Unexpected connector status response: {e}"),
    })
}

fn parse_config(resp: Option<Result<serde_json::Value>>) -> BTreeMap<String, String> {
    resp.and_then(|r| r.ok())
        .and_then(|v| serde_json::from_value(v).ok())
        .unwrap_or_default()
}

fn build_summary(
    connect_cluster: &str,
    name: String,
    status: RawStatus,
    connector_class: Option<String>,
) -> ConnectorSummary {
    let tasks_running = status.tasks.iter().filter(|t| t.state == "RUNNING").count();
    let tasks_failed = status.tasks.iter().filter(|t| t.state == "FAILED").count();
    ConnectorSummary {
        connect_cluster: connect_cluster.to_string(),
        name,
        connector_type: status
            .connector_type
            .unwrap_or_else(|| "unknown".to_string()),
        state: status.connector.state,
        worker_id: status.connector.worker_id,
        tasks_total: status.tasks.len(),
        tasks_running,
        tasks_failed,
        connector_class,
    }
}

/// Polls all futures concurrently on the current task (no spawning, no extra dependency) and
/// returns their outputs in input order.
async fn join_all<F: Future>(futures: Vec<F>) -> Vec<F::Output> {
    let mut futures: Vec<Pin<Box<F>>> = futures.into_iter().map(Box::pin).collect();
    let mut outputs: Vec<Option<F::Output>> = futures.iter().map(|_| None).collect();
    poll_fn(|cx| {
        let mut pending = false;
        for (fut, slot) in futures.iter_mut().zip(outputs.iter_mut()) {
            if slot.is_none() {
                match fut.as_mut().poll(cx) {
                    Poll::Ready(out) => *slot = Some(out),
                    Poll::Pending => pending = true,
                }
            }
        }
        if pending {
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    })
    .await;
    outputs.into_iter().flatten().collect()
}

fn version_at_least(version: &str, min_major: u32, min_minor: u32) -> bool {
    let parts: Vec<u32> = version
        .split('.')
        .take(2)
        .filter_map(|p| {
            p.chars()
                .take_while(|c| c.is_ascii_digit())
                .collect::<String>()
                .parse::<u32>()
                .ok()
        })
        .collect();
    if parts.len() < 2 {
        return false;
    }
    parts[0] > min_major || (parts[0] == min_major && parts[1] >= min_minor)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_expanded_connector_list() {
        let raw = serde_json::json!({
            "orders-sink": {
                "info": {
                    "name": "orders-sink",
                    "config": { "connector.class": "io.example.Sink", "tasks.max": "1" },
                    "tasks": [{ "connector": "orders-sink", "task": 0 }],
                    "type": "sink"
                },
                "status": {
                    "name": "orders-sink",
                    "connector": { "state": "RUNNING", "worker_id": "w1:8083" },
                    "tasks": [
                        { "id": 0, "state": "RUNNING", "worker_id": "w1:8083" },
                        { "id": 1, "state": "FAILED", "worker_id": "w2:8083", "trace": "boom" }
                    ],
                    "type": "sink"
                }
            }
        });
        let expanded: BTreeMap<String, ExpandedConnector> = serde_json::from_value(raw).unwrap();
        let (name, entry) = expanded.into_iter().next().unwrap();
        let class = entry
            .info
            .and_then(|i| i.config.get("connector.class").cloned());
        let summary = build_summary("main", name, entry.status.unwrap(), class);
        assert_eq!(summary.connector_type, "sink");
        assert_eq!(summary.tasks_total, 2);
        assert_eq!(summary.tasks_running, 1);
        assert_eq!(summary.tasks_failed, 1);
        assert_eq!(summary.connector_class.as_deref(), Some("io.example.Sink"));
    }

    #[test]
    fn detects_kip_875_connect_version() {
        assert!(version_at_least("3.6.0-ccs", 3, 6));
        assert!(version_at_least("3.9.0", 3, 6));
        assert!(version_at_least("4.0.0", 3, 6));
        assert!(!version_at_least("3.5.1", 3, 6));
    }
}
