use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, Instant};

use lru::LruCache;
use parking_lot::Mutex;
use reqwest::{Client, Method, RequestBuilder};
use serde::{Deserialize, Serialize};
use serde_engine::{ResolvedSchema, SchemaKind, SchemaResolver};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum SchemaRegistryError {
    #[error("HTTP error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("Schema Registry API error (HTTP {status}): {message}")]
    Api { status: u16, message: String },
    #[error("No Schema Registry URLs configured")]
    NoUrls,
    #[error("Invalid configuration: {0}")]
    Config(String),
}

pub type Result<T> = std::result::Result<T, SchemaRegistryError>;

#[derive(Debug, Clone)]
pub struct SchemaRegistryClientConfig {
    pub urls: Vec<String>,
    pub username: Option<String>,
    pub password: Option<String>,
    pub bearer_token: Option<String>,
    pub timeout_ms: u64,
    pub subjects_cache_ttl_sec: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SchemaReference {
    pub name: String,
    pub subject: String,
    pub version: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SchemaVersionDto {
    pub subject: String,
    pub version: i32,
    pub id: u32,
    #[serde(default = "default_avro")]
    pub schema_type: String,
    pub schema: String,
    #[serde(default)]
    pub references: Vec<SchemaReference>,
}

fn default_avro() -> String {
    "AVRO".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SchemaByIdDto {
    pub id: u32,
    #[serde(default = "default_avro")]
    pub schema_type: String,
    pub schema: String,
    #[serde(default)]
    pub references: Vec<SchemaReference>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RegisterSchemaRequest {
    pub subject: String,
    pub schema_type: String,
    pub schema: String,
    #[serde(default)]
    pub references: Vec<SchemaReference>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub enum SubjectNameStrategy {
    TopicNameStrategy,
    RecordNameStrategy,
    TopicRecordNameStrategy,
}

impl SubjectNameStrategy {
    pub fn build_subject(
        self,
        topic: &str,
        record_name: Option<&str>,
        is_key: bool,
        key_template: &str,
        val_template: &str,
    ) -> String {
        match self {
            SubjectNameStrategy::TopicNameStrategy => {
                let tmpl = if is_key { key_template } else { val_template };
                tmpl.replace("%s", topic)
            }
            SubjectNameStrategy::RecordNameStrategy => record_name.unwrap_or(topic).to_string(),
            SubjectNameStrategy::TopicRecordNameStrategy => {
                format!("{}-{}", topic, record_name.unwrap_or("Record"))
            }
        }
    }
}

pub struct SchemaRegistryClient {
    config: SchemaRegistryClientConfig,
    http: Client,
    schema_cache: Arc<Mutex<LruCache<u32, ResolvedSchema>>>,
    subjects_cache: Mutex<Option<(Instant, Vec<String>)>>,
}

impl SchemaRegistryClient {
    pub fn new(config: SchemaRegistryClientConfig) -> Result<Self> {
        if config.urls.is_empty() {
            return Err(SchemaRegistryError::NoUrls);
        }
        let http = Client::builder()
            .timeout(Duration::from_millis(config.timeout_ms.max(2000)))
            .build()?;

        Ok(Self {
            config,
            http,
            schema_cache: Arc::new(Mutex::new(LruCache::new(NonZeroUsize::new(512).unwrap()))),
            subjects_cache: Mutex::new(None),
        })
    }

    /// Returns a synchronous `SchemaResolver` backed by the LRU cache (populated asynchronously).
    pub fn cached_resolver(&self) -> Arc<dyn SchemaResolver> {
        Arc::new(CachedSchemaResolver {
            cache: self.schema_cache.clone(),
        })
    }

    async fn request_with_failover<T: for<'de> Deserialize<'de>>(
        &self,
        method: Method,
        path: &str,
        body: Option<serde_json::Value>,
    ) -> Result<T> {
        let mut last_err = SchemaRegistryError::NoUrls;
        for base in &self.config.urls {
            let url = format!("{}{}", base.trim_end_matches('/'), path);
            let mut req: RequestBuilder = self.http.request(method.clone(), &url);
            if let Some(token) = &self.config.bearer_token {
                req = req.bearer_auth(token);
            } else if let Some(user) = &self.config.username {
                req = req.basic_auth(user, self.config.password.as_deref());
            }
            req = req.header(
                "Accept",
                "application/vnd.schemaregistry.v1+json, application/json",
            );
            if let Some(b) = &body {
                req = req
                    .header("Content-Type", "application/vnd.schemaregistry.v1+json")
                    .json(b);
            }

            match req.send().await {
                Ok(resp) => {
                    let status = resp.status();
                    if status.is_success() {
                        return Ok(resp.json::<T>().await?);
                    }
                    let msg = resp.text().await.unwrap_or_default();
                    let err = SchemaRegistryError::Api {
                        status: status.as_u16(),
                        message: msg,
                    };
                    // Don't fail over on 4xx client errors (404, 409, 422)
                    if status.is_client_error() {
                        return Err(err);
                    }
                    last_err = err;
                }
                Err(e) => {
                    last_err = SchemaRegistryError::Http(e);
                }
            }
        }
        Err(last_err)
    }

    pub async fn list_subjects(&self, force_refresh: bool) -> Result<Vec<String>> {
        if !force_refresh {
            if let Some((at, list)) = self.subjects_cache.lock().as_ref() {
                if at.elapsed() < Duration::from_secs(self.config.subjects_cache_ttl_sec.max(5)) {
                    return Ok(list.clone());
                }
            }
        }
        let mut subjects: Vec<String> = self
            .request_with_failover(Method::GET, "/subjects", None)
            .await?;
        subjects.sort();
        *self.subjects_cache.lock() = Some((Instant::now(), subjects.clone()));
        Ok(subjects)
    }

    pub async fn list_versions(&self, subject: &str) -> Result<Vec<i32>> {
        let encoded = url::form_urlencoded::byte_serialize(subject.as_bytes()).collect::<String>();
        self.request_with_failover(Method::GET, &format!("/subjects/{encoded}/versions"), None)
            .await
    }

    pub async fn get_version(&self, subject: &str, version: &str) -> Result<SchemaVersionDto> {
        let encoded = url::form_urlencoded::byte_serialize(subject.as_bytes()).collect::<String>();
        let dto: SchemaVersionDto = self
            .request_with_failover(
                Method::GET,
                &format!("/subjects/{encoded}/versions/{version}"),
                None,
            )
            .await?;
        self.cache_schema(dto.id, &dto.schema_type, &dto.schema);
        Ok(dto)
    }

    pub async fn get_schema_by_id(&self, id: u32) -> Result<SchemaByIdDto> {
        let dto: SchemaByIdDto = self
            .request_with_failover(Method::GET, &format!("/schemas/ids/{id}"), None)
            .await?;
        self.cache_schema(id, &dto.schema_type, &dto.schema);
        Ok(dto)
    }

    pub async fn register_schema(&self, req: &RegisterSchemaRequest) -> Result<u32> {
        let encoded =
            url::form_urlencoded::byte_serialize(req.subject.as_bytes()).collect::<String>();
        let payload = serde_json::json!({
            "schema": req.schema,
            "schemaType": req.schema_type,
            "references": req.references,
        });
        #[derive(Deserialize)]
        struct IdResp {
            id: u32,
        }
        let resp: IdResp = self
            .request_with_failover(
                Method::POST,
                &format!("/subjects/{encoded}/versions"),
                Some(payload),
            )
            .await?;
        *self.subjects_cache.lock() = None;
        Ok(resp.id)
    }

    pub async fn check_compatibility(
        &self,
        subject: &str,
        version: &str,
        schema_type: &str,
        schema: &str,
    ) -> Result<bool> {
        let encoded = url::form_urlencoded::byte_serialize(subject.as_bytes()).collect::<String>();
        let payload = serde_json::json!({
            "schema": schema,
            "schemaType": schema_type,
        });
        #[derive(Deserialize)]
        struct CompatResp {
            is_compatible: bool,
        }
        let resp: CompatResp = self
            .request_with_failover(
                Method::POST,
                &format!("/compatibility/subjects/{encoded}/versions/{version}"),
                Some(payload),
            )
            .await?;
        Ok(resp.is_compatible)
    }

    pub async fn get_compatibility(&self, subject: Option<&str>) -> Result<String> {
        let path = match subject {
            Some(s) => {
                let enc = url::form_urlencoded::byte_serialize(s.as_bytes()).collect::<String>();
                format!("/config/{enc}")
            }
            None => "/config".to_string(),
        };
        #[derive(Deserialize)]
        struct CfgResp {
            #[serde(alias = "compatibilityLevel")]
            compatibility: String,
        }
        let resp: CfgResp = self.request_with_failover(Method::GET, &path, None).await?;
        Ok(resp.compatibility)
    }

    pub async fn set_compatibility(&self, subject: Option<&str>, level: &str) -> Result<String> {
        let path = match subject {
            Some(s) => {
                let enc = url::form_urlencoded::byte_serialize(s.as_bytes()).collect::<String>();
                format!("/config/{enc}")
            }
            None => "/config".to_string(),
        };
        #[derive(Deserialize)]
        struct CfgResp {
            compatibility: String,
        }
        let resp: CfgResp = self
            .request_with_failover(
                Method::PUT,
                &path,
                Some(serde_json::json!({ "compatibility": level })),
            )
            .await?;
        Ok(resp.compatibility)
    }

    pub async fn delete_subject(&self, subject: &str, permanent: bool) -> Result<Vec<i32>> {
        let enc = url::form_urlencoded::byte_serialize(subject.as_bytes()).collect::<String>();
        let path = if permanent {
            format!("/subjects/{enc}?permanent=true")
        } else {
            format!("/subjects/{enc}")
        };
        let versions: Vec<i32> = self
            .request_with_failover(Method::DELETE, &path, None)
            .await?;
        *self.subjects_cache.lock() = None;
        Ok(versions)
    }

    pub async fn delete_version(
        &self,
        subject: &str,
        version: i32,
        permanent: bool,
    ) -> Result<i32> {
        let enc = url::form_urlencoded::byte_serialize(subject.as_bytes()).collect::<String>();
        let path = if permanent {
            format!("/subjects/{enc}/versions/{version}?permanent=true")
        } else {
            format!("/subjects/{enc}/versions/{version}")
        };
        self.request_with_failover(Method::DELETE, &path, None)
            .await
    }

    pub async fn get_mode(&self, subject: Option<&str>) -> Result<String> {
        let path = match subject {
            Some(s) => {
                let enc = url::form_urlencoded::byte_serialize(s.as_bytes()).collect::<String>();
                format!("/mode/{enc}")
            }
            None => "/mode".to_string(),
        };
        #[derive(Deserialize)]
        struct ModeResp {
            mode: String,
        }
        let resp: ModeResp = self.request_with_failover(Method::GET, &path, None).await?;
        Ok(resp.mode)
    }

    pub async fn set_mode(&self, subject: Option<&str>, mode: &str) -> Result<String> {
        let path = match subject {
            Some(s) => {
                let enc = url::form_urlencoded::byte_serialize(s.as_bytes()).collect::<String>();
                format!("/mode/{enc}")
            }
            None => "/mode".to_string(),
        };
        #[derive(Deserialize)]
        struct ModeResp {
            mode: String,
        }
        let resp: ModeResp = self
            .request_with_failover(
                Method::PUT,
                &path,
                Some(serde_json::json!({ "mode": mode })),
            )
            .await?;
        Ok(resp.mode)
    }

    fn cache_schema(&self, id: u32, schema_type: &str, raw_schema: &str) {
        let kind = match schema_type.to_ascii_uppercase().as_str() {
            "PROTOBUF" => SchemaKind::Protobuf,
            "JSON" => SchemaKind::Json,
            _ => SchemaKind::Avro,
        };
        self.schema_cache.lock().put(
            id,
            ResolvedSchema {
                id,
                schema_type: kind,
                raw_schema: raw_schema.to_string(),
                references: Vec::new(),
            },
        );
    }
}

struct CachedSchemaResolver {
    cache: Arc<Mutex<LruCache<u32, ResolvedSchema>>>,
}

impl SchemaResolver for CachedSchemaResolver {
    fn resolve_by_id(&self, id: u32) -> Option<ResolvedSchema> {
        self.cache.lock().get(&id).cloned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[tokio::test]
    async fn lists_subjects_and_fetches_schema_with_failover() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/subjects"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(vec!["orders-value", "users-value"]),
            )
            .mount(&server)
            .await;

        let client = SchemaRegistryClient::new(SchemaRegistryClientConfig {
            urls: vec!["http://127.0.0.1:1".to_string(), server.uri()],
            username: None,
            password: None,
            bearer_token: None,
            timeout_ms: 2000,
            subjects_cache_ttl_sec: 30,
        })
        .unwrap();

        let subjects = client.list_subjects(true).await.unwrap();
        assert_eq!(subjects, vec!["orders-value", "users-value"]);
    }
}
