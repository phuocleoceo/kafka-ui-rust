use std::collections::BTreeMap;
use std::time::Duration;

use reqwest::Client;
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum KsqlError {
    #[error("HTTP error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("ksqlDB error (HTTP {status}): {message}")]
    Api { status: u16, message: String },
}

pub type Result<T> = std::result::Result<T, KsqlError>;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KsqlStreamOrTable {
    pub name: String,
    pub topic: String,
    pub key_format: Option<String>,
    pub value_format: Option<String>,
    pub kind: String, // "STREAM" | "TABLE"
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KsqlQueryResult {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<serde_json::Value>>,
    pub raw_response: Option<String>,
}

/// Phase 3: ksqlDB REST Client (Streams, Tables, Pull Queries, Statement Execution).
pub struct KsqlDbClient {
    base_url: String,
    http: Client,
}

impl KsqlDbClient {
    pub fn new(base_url: String, timeout_ms: u64) -> Result<Self> {
        let http = Client::builder()
            .timeout(Duration::from_millis(timeout_ms.max(2000)))
            .build()?;
        Ok(Self {
            base_url: base_url.trim_end_matches('/').to_string(),
            http,
        })
    }

    pub async fn execute_statement(
        &self,
        ksql: &str,
        properties: BTreeMap<String, String>,
    ) -> Result<serde_json::Value> {
        let resp = self
            .http
            .post(format!("{}/ksql", self.base_url))
            .header("Accept", "application/vnd.ksql.v1+json")
            .header("Content-Type", "application/vnd.ksql.v1+json")
            .json(&serde_json::json!({
                "ksql": ksql,
                "streamsProperties": properties,
            }))
            .send()
            .await?;

        let status = resp.status();
        if status.is_success() {
            Ok(resp.json().await?)
        } else {
            Err(KsqlError::Api {
                status: status.as_u16(),
                message: resp.text().await.unwrap_or_default(),
            })
        }
    }

    pub async fn list_streams_and_tables(&self) -> Result<Vec<KsqlStreamOrTable>> {
        let mut items = Vec::new();
        for (stmt, arr_key, kind) in [
            ("LIST STREAMS;", "streams", "STREAM"),
            ("LIST TABLES;", "tables", "TABLE"),
        ] {
            if let Ok(val) = self.execute_statement(stmt, BTreeMap::new()).await {
                if let Some(entries) = val
                    .as_array()
                    .and_then(|a| a.first())
                    .and_then(|o| o.get(arr_key))
                    .and_then(|s| s.as_array())
                {
                    for e in entries {
                        items.push(KsqlStreamOrTable {
                            name: e
                                .get("name")
                                .and_then(|v| v.as_str())
                                .unwrap_or("")
                                .to_string(),
                            topic: e
                                .get("topic")
                                .and_then(|v| v.as_str())
                                .unwrap_or("")
                                .to_string(),
                            key_format: e
                                .get("keyFormat")
                                .and_then(|v| v.as_str())
                                .map(String::from),
                            value_format: e
                                .get("valueFormat")
                                .and_then(|v| v.as_str())
                                .map(String::from),
                            kind: kind.to_string(),
                        });
                    }
                }
            }
        }
        Ok(items)
    }

    pub async fn execute_query(
        &self,
        sql: &str,
        properties: BTreeMap<String, String>,
    ) -> Result<KsqlQueryResult> {
        let resp = self
            .http
            .post(format!("{}/query", self.base_url))
            .header("Accept", "application/vnd.ksql.v1+json")
            .header("Content-Type", "application/vnd.ksql.v1+json")
            .json(&serde_json::json!({
                "ksql": sql,
                "streamsProperties": properties,
            }))
            .send()
            .await?;

        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(KsqlError::Api {
                status: status.as_u16(),
                message: body,
            });
        }

        let mut columns = Vec::new();
        let mut rows = Vec::new();
        if let Ok(serde_json::Value::Array(arr)) = serde_json::from_str::<serde_json::Value>(&body)
        {
            for item in arr {
                if let Some(header) = item.get("header") {
                    if let Some(schema) = header.get("schema").and_then(|s| s.as_str()) {
                        columns = schema
                            .split(',')
                            .map(|col| {
                                col.split_whitespace()
                                    .next()
                                    .unwrap_or("")
                                    .trim_matches('`')
                                    .to_string()
                            })
                            .filter(|s| !s.is_empty())
                            .collect();
                    }
                }
                if let Some(row_cols) = item
                    .get("row")
                    .and_then(|r| r.get("columns"))
                    .and_then(|c| c.as_array())
                {
                    rows.push(row_cols.clone());
                }
            }
        }

        Ok(KsqlQueryResult {
            columns,
            rows,
            raw_response: Some(body),
        })
    }
}
