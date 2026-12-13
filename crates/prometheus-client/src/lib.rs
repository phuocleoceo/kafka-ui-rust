use std::collections::BTreeMap;
use std::time::Duration;

use reqwest::Client;
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum PrometheusError {
    #[error("HTTP error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("Prometheus API error: {0}")]
    Api(String),
}

pub type Result<T> = std::result::Result<T, PrometheusError>;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MetricPoint {
    pub timestamp_sec: f64,
    pub value: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MetricSeries {
    pub metric: BTreeMap<String, String>,
    pub points: Vec<MetricPoint>,
}

/// Phase 3: Prometheus HTTP Metrics client (replaces JMX RMI for throughput & historical consumer lag).
pub struct PrometheusClient {
    base_url: String,
    http: Client,
}

impl PrometheusClient {
    pub fn new(base_url: String, timeout_ms: u64) -> Result<Self> {
        let http = Client::builder()
            .timeout(Duration::from_millis(timeout_ms.max(2000)))
            .build()?;
        Ok(Self {
            base_url: base_url.trim_end_matches('/').to_string(),
            http,
        })
    }

    pub async fn query_range(
        &self,
        promql: &str,
        start_sec: i64,
        end_sec: i64,
        step_sec: u64,
    ) -> Result<Vec<MetricSeries>> {
        let url = format!("{}/api/v1/query_range", self.base_url);
        let resp = self
            .http
            .get(&url)
            .query(&[
                ("query", promql.to_string()),
                ("start", start_sec.to_string()),
                ("end", end_sec.to_string()),
                ("step", format!("{step_sec}s")),
            ])
            .send()
            .await?;

        let val: serde_json::Value = resp.json().await?;
        if val.get("status").and_then(|s| s.as_str()) != Some("success") {
            return Err(PrometheusError::Api(
                val.get("error")
                    .and_then(|e| e.as_str())
                    .unwrap_or("Prometheus query failed")
                    .to_string(),
            ));
        }

        let mut series = Vec::new();
        if let Some(results) = val
            .get("data")
            .and_then(|d| d.get("result"))
            .and_then(|r| r.as_array())
        {
            for item in results {
                let mut metric = BTreeMap::new();
                if let Some(m) = item.get("metric").and_then(|v| v.as_object()) {
                    for (k, v) in m {
                        if let Some(s) = v.as_str() {
                            metric.insert(k.clone(), s.to_string());
                        }
                    }
                }
                let mut points = Vec::new();
                if let Some(vals) = item.get("values").and_then(|v| v.as_array()) {
                    for pair in vals {
                        if let Some(arr) = pair.as_array() {
                            if arr.len() == 2 {
                                let ts = arr[0].as_f64().unwrap_or(0.0);
                                let v = arr[1]
                                    .as_str()
                                    .and_then(|s| s.parse::<f64>().ok())
                                    .unwrap_or(0.0);
                                points.push(MetricPoint {
                                    timestamp_sec: ts,
                                    value: v,
                                });
                            }
                        }
                    }
                }
                series.push(MetricSeries { metric, points });
            }
        }
        Ok(series)
    }
}
