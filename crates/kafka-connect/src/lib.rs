use std::collections::BTreeMap;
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

    pub async fn list_connectors(&self) -> Result<Vec<ConnectorSummary>> {
        let names: Vec<String> = self.send_json(Method::GET, "/connectors", None).await?;
        let mut summaries = Vec::with_capacity(names.len());
        for name in names {
            if let Ok(detail) = self.get_connector_details(&name).await {
                summaries.push(detail.summary);
            }
        }
        summaries.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(summaries)
    }

    pub async fn get_connector_details(&self, name: &str) -> Result<ConnectorDetails> {
        let enc = url::form_urlencoded::byte_serialize(name.as_bytes()).collect::<String>();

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

        let status: RawStatus = self
            .send_json(Method::GET, &format!("/connectors/{enc}/status"), None)
            .await?;
        let raw_cfg: BTreeMap<String, String> = self
            .send_json(Method::GET, &format!("/connectors/{enc}/config"), None)
            .await
            .unwrap_or_default();

        let connector_class = raw_cfg.get("connector.class").cloned();
        let config = sanitize_map(&raw_cfg);

        // Fetch topics used by connector
        let topics: Vec<String> = self
            .send_json::<serde_json::Value>(Method::GET, &format!("/connectors/{enc}/topics"), None)
            .await
            .ok()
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

        let tasks_running = status.tasks.iter().filter(|t| t.state == "RUNNING").count();
        let tasks_failed = status.tasks.iter().filter(|t| t.state == "FAILED").count();

        let summary = ConnectorSummary {
            connect_cluster: self.config.name.clone(),
            name: name.to_string(),
            connector_type: status
                .connector_type
                .unwrap_or_else(|| "unknown".to_string()),
            state: status.connector.state,
            worker_id: status.connector.worker_id,
            tasks_total: status.tasks.len(),
            tasks_running,
            tasks_failed,
            connector_class,
        };

        Ok(ConnectorDetails {
            summary,
            config,
            tasks: status.tasks,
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
    fn detects_kip_875_connect_version() {
        assert!(version_at_least("3.6.0-ccs", 3, 6));
        assert!(version_at_least("3.9.0", 3, 6));
        assert!(version_at_least("4.0.0", 3, 6));
        assert!(!version_at_least("3.5.1", 3, 6));
    }
}
