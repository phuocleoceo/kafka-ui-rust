use std::collections::{HashMap, HashSet};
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

/// Failed schema-id lookups are not retried for this long (avoids one HTTP call per message).
const NEGATIVE_CACHE_TTL: Duration = Duration::from_secs(30);
/// Upper bound on transitively referenced schemas fetched for one schema.
const MAX_REFERENCES: usize = 256;

type RefKey = (String, i32);

/// State shared between the client and every `SchemaResolver` it hands out.
struct Inner {
    config: SchemaRegistryClientConfig,
    http: Client,
    schema_cache: Mutex<LruCache<u32, ResolvedSchema>>,
    failed_ids: Mutex<HashMap<u32, Instant>>,
    subjects_cache: Mutex<Option<(Instant, Vec<String>)>>,
}

pub struct SchemaRegistryClient {
    inner: Arc<Inner>,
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
            inner: Arc::new(Inner {
                config,
                http,
                schema_cache: Mutex::new(LruCache::new(NonZeroUsize::new(512).unwrap())),
                failed_ids: Mutex::new(HashMap::new()),
                subjects_cache: Mutex::new(None),
            }),
        })
    }

    /// Returns a synchronous `SchemaResolver` backed by the shared LRU cache. On a cache miss it
    /// fetches `GET /schemas/ids/{id}` (plus references) on the Tokio runtime that was current
    /// when this method was called; failures are negatively cached for 30 seconds.
    pub fn cached_resolver(&self) -> Arc<dyn SchemaResolver> {
        Arc::new(CachedSchemaResolver {
            inner: self.inner.clone(),
            runtime: tokio::runtime::Handle::try_current().ok(),
        })
    }

    pub async fn list_subjects(&self, force_refresh: bool) -> Result<Vec<String>> {
        let ttl = Duration::from_secs(self.inner.config.subjects_cache_ttl_sec.max(5));
        if !force_refresh {
            if let Some((at, list)) = self.inner.subjects_cache.lock().as_ref() {
                if at.elapsed() < ttl {
                    return Ok(list.clone());
                }
            }
        }
        let mut subjects: Vec<String> = self
            .inner
            .request_with_failover(Method::GET, "/subjects", None)
            .await?;
        subjects.sort();
        *self.inner.subjects_cache.lock() = Some((Instant::now(), subjects.clone()));
        Ok(subjects)
    }

    pub async fn list_versions(&self, subject: &str) -> Result<Vec<i32>> {
        let encoded = encode_segment(subject);
        self.inner
            .request_with_failover(Method::GET, &format!("/subjects/{encoded}/versions"), None)
            .await
    }

    pub async fn get_version(&self, subject: &str, version: &str) -> Result<SchemaVersionDto> {
        let dto = self.inner.fetch_version(subject, version).await?;
        self.inner
            .cache_if_self_contained(dto.id, &dto.schema_type, &dto.schema, &dto.references);
        Ok(dto)
    }

    pub async fn get_schema_by_id(&self, id: u32) -> Result<SchemaByIdDto> {
        let dto = self.inner.fetch_by_id(id).await?;
        self.inner
            .cache_if_self_contained(id, &dto.schema_type, &dto.schema, &dto.references);
        Ok(dto)
    }

    /// Fetches a schema by id including all (transitive) references, using the shared cache.
    pub async fn resolve_schema(&self, id: u32) -> Result<ResolvedSchema> {
        self.inner.resolve_by_id(id).await
    }

    pub async fn register_schema(&self, req: &RegisterSchemaRequest) -> Result<u32> {
        let encoded = encode_segment(&req.subject);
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
            .inner
            .request_with_failover(
                Method::POST,
                &format!("/subjects/{encoded}/versions"),
                Some(payload),
            )
            .await?;
        *self.inner.subjects_cache.lock() = None;
        self.inner.failed_ids.lock().remove(&resp.id);
        Ok(resp.id)
    }

    pub async fn check_compatibility(
        &self,
        subject: &str,
        version: &str,
        schema_type: &str,
        schema: &str,
    ) -> Result<bool> {
        let encoded = encode_segment(subject);
        let payload = serde_json::json!({
            "schema": schema,
            "schemaType": schema_type,
        });
        #[derive(Deserialize)]
        struct CompatResp {
            is_compatible: bool,
        }
        let resp: CompatResp = self
            .inner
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
            Some(s) => format!("/config/{}", encode_segment(s)),
            None => "/config".to_string(),
        };
        #[derive(Deserialize)]
        struct CfgResp {
            #[serde(alias = "compatibilityLevel")]
            compatibility: String,
        }
        let resp: CfgResp = self
            .inner
            .request_with_failover(Method::GET, &path, None)
            .await?;
        Ok(resp.compatibility)
    }

    pub async fn set_compatibility(&self, subject: Option<&str>, level: &str) -> Result<String> {
        let path = match subject {
            Some(s) => format!("/config/{}", encode_segment(s)),
            None => "/config".to_string(),
        };
        #[derive(Deserialize)]
        struct CfgResp {
            compatibility: String,
        }
        let resp: CfgResp = self
            .inner
            .request_with_failover(
                Method::PUT,
                &path,
                Some(serde_json::json!({ "compatibility": level })),
            )
            .await?;
        Ok(resp.compatibility)
    }

    pub async fn delete_subject(&self, subject: &str, permanent: bool) -> Result<Vec<i32>> {
        let enc = encode_segment(subject);
        let path = if permanent {
            format!("/subjects/{enc}?permanent=true")
        } else {
            format!("/subjects/{enc}")
        };
        let versions: Vec<i32> = self
            .inner
            .request_with_failover(Method::DELETE, &path, None)
            .await?;
        *self.inner.subjects_cache.lock() = None;
        Ok(versions)
    }

    pub async fn delete_version(
        &self,
        subject: &str,
        version: i32,
        permanent: bool,
    ) -> Result<i32> {
        let enc = encode_segment(subject);
        let path = if permanent {
            format!("/subjects/{enc}/versions/{version}?permanent=true")
        } else {
            format!("/subjects/{enc}/versions/{version}")
        };
        self.inner
            .request_with_failover(Method::DELETE, &path, None)
            .await
    }

    pub async fn get_mode(&self, subject: Option<&str>) -> Result<String> {
        let path = match subject {
            Some(s) => format!("/mode/{}", encode_segment(s)),
            None => "/mode".to_string(),
        };
        #[derive(Deserialize)]
        struct ModeResp {
            mode: String,
        }
        let resp: ModeResp = self
            .inner
            .request_with_failover(Method::GET, &path, None)
            .await?;
        Ok(resp.mode)
    }

    pub async fn set_mode(&self, subject: Option<&str>, mode: &str) -> Result<String> {
        let path = match subject {
            Some(s) => format!("/mode/{}", encode_segment(s)),
            None => "/mode".to_string(),
        };
        #[derive(Deserialize)]
        struct ModeResp {
            mode: String,
        }
        let resp: ModeResp = self
            .inner
            .request_with_failover(
                Method::PUT,
                &path,
                Some(serde_json::json!({ "mode": mode })),
            )
            .await?;
        Ok(resp.mode)
    }
}

impl Inner {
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

    async fn fetch_by_id(&self, id: u32) -> Result<SchemaByIdDto> {
        self.request_with_failover(Method::GET, &format!("/schemas/ids/{id}"), None)
            .await
    }

    async fn fetch_version(&self, subject: &str, version: &str) -> Result<SchemaVersionDto> {
        let encoded = encode_segment(subject);
        self.request_with_failover(
            Method::GET,
            &format!("/subjects/{encoded}/versions/{version}"),
            None,
        )
        .await
    }

    fn cached(&self, id: u32) -> Option<ResolvedSchema> {
        self.schema_cache.lock().get(&id).cloned()
    }

    fn recently_failed(&self, id: u32) -> bool {
        let mut failed = self.failed_ids.lock();
        let expired = match failed.get(&id) {
            Some(at) => at.elapsed() >= NEGATIVE_CACHE_TTL,
            None => return false,
        };
        if expired {
            failed.remove(&id);
        }
        !expired
    }

    fn mark_failed(&self, id: u32) {
        let mut failed = self.failed_ids.lock();
        if failed.len() >= 4096 {
            failed.retain(|_, at| at.elapsed() < NEGATIVE_CACHE_TTL);
        }
        failed.insert(id, Instant::now());
    }

    fn store(&self, resolved: &ResolvedSchema) {
        self.schema_cache.lock().put(resolved.id, resolved.clone());
        self.failed_ids.lock().remove(&resolved.id);
    }

    /// Only schemas without references are cached from plain DTO lookups; schemas with
    /// references are cached by `resolve_by_id`, which also resolves the referenced sources.
    fn cache_if_self_contained(
        &self,
        id: u32,
        schema_type: &str,
        raw_schema: &str,
        references: &[SchemaReference],
    ) {
        if references.is_empty() {
            self.store(&ResolvedSchema {
                id,
                schema_type: schema_kind(schema_type),
                raw_schema: raw_schema.to_string(),
                references: Vec::new(),
            });
        }
    }

    async fn resolve_by_id(&self, id: u32) -> Result<ResolvedSchema> {
        if let Some(hit) = self.cached(id) {
            return Ok(hit);
        }
        let dto = self.fetch_by_id(id).await?;
        let references = self.resolve_references(&dto.references).await?;
        let resolved = ResolvedSchema {
            id,
            schema_type: schema_kind(&dto.schema_type),
            raw_schema: dto.schema,
            references,
        };
        self.store(&resolved);
        Ok(resolved)
    }

    /// Fetches all transitively referenced schemas via `/subjects/{subject}/versions/{version}`
    /// and returns `(reference name, schema source)` pairs ordered dependencies-first.
    async fn resolve_references(&self, root: &[SchemaReference]) -> Result<Vec<(String, String)>> {
        if root.is_empty() {
            return Ok(Vec::new());
        }
        let mut fetched: HashMap<RefKey, SchemaVersionDto> = HashMap::new();
        let mut pending: Vec<SchemaReference> = root.to_vec();
        while let Some(reference) = pending.pop() {
            let key = (reference.subject.clone(), reference.version);
            if fetched.contains_key(&key) {
                continue;
            }
            if fetched.len() >= MAX_REFERENCES {
                return Err(SchemaRegistryError::Config(format!(
                    "Schema references exceed the limit of {MAX_REFERENCES}"
                )));
            }
            let dto = self
                .fetch_version(&reference.subject, &reference.version.to_string())
                .await?;
            pending.extend(dto.references.iter().cloned());
            fetched.insert(key, dto);
        }

        let mut ordered = Vec::with_capacity(fetched.len());
        let mut visited = HashSet::new();
        for reference in root {
            push_dependencies_first(reference, &fetched, &mut visited, &mut ordered);
        }
        Ok(ordered)
    }
}

fn push_dependencies_first(
    reference: &SchemaReference,
    fetched: &HashMap<RefKey, SchemaVersionDto>,
    visited: &mut HashSet<RefKey>,
    out: &mut Vec<(String, String)>,
) {
    let key = (reference.subject.clone(), reference.version);
    let Some(dto) = fetched.get(&key) else {
        return;
    };
    if !visited.insert(key) {
        return;
    }
    for child in &dto.references {
        push_dependencies_first(child, fetched, visited, out);
    }
    out.push((reference.name.clone(), dto.schema.clone()));
}

fn schema_kind(schema_type: &str) -> SchemaKind {
    match schema_type.to_ascii_uppercase().as_str() {
        "PROTOBUF" => SchemaKind::Protobuf,
        "JSON" => SchemaKind::Json,
        _ => SchemaKind::Avro,
    }
}

fn encode_segment(value: &str) -> String {
    url::form_urlencoded::byte_serialize(value.as_bytes()).collect()
}

struct CachedSchemaResolver {
    inner: Arc<Inner>,
    runtime: Option<tokio::runtime::Handle>,
}

impl SchemaResolver for CachedSchemaResolver {
    fn resolve_by_id(&self, id: u32) -> Option<ResolvedSchema> {
        if let Some(hit) = self.inner.cached(id) {
            return Some(hit);
        }
        if self.inner.recently_failed(id) {
            return None;
        }
        let runtime = self.runtime.as_ref()?;
        let inner = &self.inner;
        // Never `block_on` the calling thread: it may be a Tokio worker or already inside
        // `Handle::block_on`. A scoped OS thread can always block on the runtime safely.
        let fetched = std::thread::scope(|scope| {
            scope
                .spawn(|| runtime.block_on(inner.resolve_by_id(id)))
                .join()
        });
        match fetched {
            Ok(Ok(resolved)) => Some(resolved),
            _ => {
                self.inner.mark_failed(id);
                None
            }
        }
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
