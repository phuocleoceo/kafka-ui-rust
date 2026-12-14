use std::collections::HashMap;
use std::fs::File;
use std::io::BufReader;
use std::sync::Arc;
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use kafka_protocol::messages::{
    ApiKey, ApiVersionsRequest, ApiVersionsResponse, RequestHeader, ResponseHeader,
    SaslAuthenticateRequest, SaslAuthenticateResponse, SaslHandshakeRequest, SaslHandshakeResponse,
};
use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, StrBytes};
use rustls::pki_types::ServerName;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

use crate::sasl::{
    build_oauthbearer_auth_bytes, build_plain_auth_bytes, ScramClientState, ScramVariant,
};
use crate::{Result, WireAuth, WireConfig, WireError, WireTlsConfig};

trait AsyncStream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> AsyncStream for T {}

/// Single broker TCP/TLS connection speaking framed Kafka wire protocol.
pub struct BrokerConnection {
    stream: Box<dyn AsyncStream>,
    client_id: String,
    correlation_id: i32,
    timeout: Duration,
    api_versions: HashMap<i16, (i16, i16)>,
}

impl BrokerConnection {
    pub async fn connect(addr: &str, cfg: &WireConfig) -> Result<Self> {
        let connector = match &cfg.tls {
            Some(tls_cfg) => Some(build_tls_connector(tls_cfg)?),
            None => None,
        };
        Self::connect_with(addr, cfg, connector).await
    }

    /// Connect reusing an already-built TLS connector (required iff `cfg.tls` is set), so
    /// pooled clients do not re-read PEM files and rebuild the rustls config per connection.
    pub async fn connect_with(
        addr: &str,
        cfg: &WireConfig,
        connector: Option<TlsConnector>,
    ) -> Result<Self> {
        let timeout = Duration::from_millis(cfg.timeout_ms.max(1000));
        let tcp = tokio::time::timeout(timeout, TcpStream::connect(addr))
            .await
            .map_err(|_| WireError::Timeout)??;
        let _ = tcp.set_nodelay(true);

        let connector = match (&cfg.tls, connector) {
            (Some(_), Some(c)) => Some(c),
            (Some(tls_cfg), None) => Some(build_tls_connector(tls_cfg)?),
            (None, _) => None,
        };
        let stream: Box<dyn AsyncStream> = if let Some(connector) = connector {
            let host = addr
                .rsplit_once(':')
                .map(|(h, _)| h)
                .unwrap_or(addr)
                .trim_start_matches('[')
                .trim_end_matches(']')
                .to_string();
            let server_name = ServerName::try_from(host)
                .map_err(|e| WireError::Tls(format!("Invalid TLS server name: {e}")))?;
            let tls_stream = tokio::time::timeout(timeout, connector.connect(server_name, tcp))
                .await
                .map_err(|_| WireError::Timeout)?
                .map_err(|e| WireError::Tls(e.to_string()))?;
            Box::new(tls_stream)
        } else {
            Box::new(tcp)
        };

        let mut conn = Self {
            stream,
            client_id: cfg.client_id.clone(),
            correlation_id: 1,
            timeout,
            api_versions: HashMap::new(),
        };

        conn.negotiate_api_versions().await?;
        conn.authenticate(&cfg.auth).await?;
        Ok(conn)
    }

    pub fn negotiated_version(&self, api_key: ApiKey, max_supported: i16) -> Result<i16> {
        let key_i16 = api_key as i16;
        let (min_v, max_v) = self
            .api_versions
            .get(&key_i16)
            .copied()
            .ok_or(WireError::UnsupportedVersion { api_key: key_i16 })?;
        let chosen = max_v.min(max_supported);
        if chosen < min_v {
            return Err(WireError::UnsupportedVersion { api_key: key_i16 });
        }
        Ok(chosen)
    }

    pub fn supported_api_versions(&self) -> &HashMap<i16, (i16, i16)> {
        &self.api_versions
    }

    pub async fn send_request<Req, Resp>(
        &mut self,
        api_key: ApiKey,
        api_version: i16,
        request: &Req,
    ) -> Result<Resp>
    where
        Req: Encodable + HeaderVersion,
        Resp: Decodable + HeaderVersion,
    {
        let corr_id = self.correlation_id;
        self.correlation_id = self.correlation_id.wrapping_add(1);

        let req_header_ver = Req::header_version(api_version);
        let mut header = RequestHeader::default();
        header.request_api_key = api_key as i16;
        header.request_api_version = api_version;
        header.correlation_id = corr_id;
        header.client_id = Some(StrBytes::from_string(self.client_id.clone()));

        let mut payload = BytesMut::new();
        header
            .encode(&mut payload, req_header_ver)
            .map_err(|e| WireError::Protocol(e.to_string()))?;
        request
            .encode(&mut payload, api_version)
            .map_err(|e| WireError::Protocol(e.to_string()))?;

        let mut frame = BytesMut::with_capacity(4 + payload.len());
        frame.put_i32(payload.len() as i32);
        frame.put_slice(&payload);

        tokio::time::timeout(self.timeout, self.stream.write_all(&frame))
            .await
            .map_err(|_| WireError::Timeout)??;
        tokio::time::timeout(self.timeout, self.stream.flush())
            .await
            .map_err(|_| WireError::Timeout)??;

        let mut len_buf = [0u8; 4];
        tokio::time::timeout(self.timeout, self.stream.read_exact(&mut len_buf))
            .await
            .map_err(|_| WireError::Timeout)??;
        let resp_len = i32::from_be_bytes(len_buf) as usize;
        if resp_len > 64 * 1024 * 1024 {
            return Err(WireError::Protocol(format!(
                "Response frame too large: {resp_len} bytes"
            )));
        }

        let mut resp_buf = vec![0u8; resp_len];
        tokio::time::timeout(self.timeout, self.stream.read_exact(&mut resp_buf))
            .await
            .map_err(|_| WireError::Timeout)??;

        let mut bytes = Bytes::from(resp_buf);
        let resp_header_ver = Resp::header_version(api_version);
        let resp_header = ResponseHeader::decode(&mut bytes, resp_header_ver)
            .map_err(|e| WireError::Protocol(e.to_string()))?;
        if resp_header.correlation_id != corr_id {
            return Err(WireError::Protocol(format!(
                "Correlation ID mismatch: expected {corr_id}, got {}",
                resp_header.correlation_id
            )));
        }

        let response = Resp::decode(&mut bytes, api_version)
            .map_err(|e| WireError::Protocol(e.to_string()))?;
        Ok(response)
    }

    async fn negotiate_api_versions(&mut self) -> Result<()> {
        let mut req = ApiVersionsRequest::default();
        req.client_software_name = StrBytes::from_static_str("kafka-ui-rust");
        req.client_software_version = StrBytes::from_static_str("0.1.0");

        // Try v3 first; fallback to v0 for older brokers (Kafka 2.3)
        let resp: ApiVersionsResponse = match self
            .send_request::<_, ApiVersionsResponse>(ApiKey::ApiVersions, 3, &req)
            .await
        {
            Ok(r) if r.error_code == 0 => r,
            _ => {
                self.send_request(ApiKey::ApiVersions, 0, &ApiVersionsRequest::default())
                    .await?
            }
        };

        if resp.error_code != 0 {
            return Err(WireError::KafkaError {
                code: resp.error_code,
                message: "ApiVersions negotiation failed".to_string(),
            });
        }

        self.api_versions.clear();
        for api in resp.api_keys {
            self.api_versions
                .insert(api.api_key, (api.min_version, api.max_version));
        }
        Ok(())
    }

    async fn authenticate(&mut self, auth: &WireAuth) -> Result<()> {
        let mechanism = match auth {
            WireAuth::None => return Ok(()),
            WireAuth::Plain { .. } => "PLAIN",
            WireAuth::ScramSha256 { .. } => "SCRAM-SHA-256",
            WireAuth::ScramSha512 { .. } => "SCRAM-SHA-512",
            WireAuth::OauthBearer { .. } => "OAUTHBEARER",
        };

        let hs_ver = self.negotiated_version(ApiKey::SaslHandshake, 1)?;
        let mut hs_req = SaslHandshakeRequest::default();
        hs_req.mechanism = StrBytes::from_static_str(mechanism);
        let hs_resp: SaslHandshakeResponse = self
            .send_request(ApiKey::SaslHandshake, hs_ver, &hs_req)
            .await?;
        if hs_resp.error_code != 0 {
            return Err(WireError::Sasl(format!(
                "SaslHandshake failed for {mechanism} with code {}",
                hs_resp.error_code
            )));
        }

        let auth_ver = self.negotiated_version(ApiKey::SaslAuthenticate, 2)?;
        match auth {
            WireAuth::Plain { username, password } => {
                let mut req = SaslAuthenticateRequest::default();
                req.auth_bytes = Bytes::from(build_plain_auth_bytes(username, password));
                let resp: SaslAuthenticateResponse = self
                    .send_request(ApiKey::SaslAuthenticate, auth_ver, &req)
                    .await?;
                check_sasl_resp(&resp)?;
            }
            WireAuth::OauthBearer { token } => {
                let mut req = SaslAuthenticateRequest::default();
                req.auth_bytes = Bytes::from(build_oauthbearer_auth_bytes(token));
                let resp: SaslAuthenticateResponse = self
                    .send_request(ApiKey::SaslAuthenticate, auth_ver, &req)
                    .await?;
                check_sasl_resp(&resp)?;
            }
            WireAuth::ScramSha256 { username, password }
            | WireAuth::ScramSha512 { username, password } => {
                let variant = if matches!(auth, WireAuth::ScramSha256 { .. }) {
                    ScramVariant::Sha256
                } else {
                    ScramVariant::Sha512
                };
                let (state, client_first) = ScramClientState::start(variant, username, password);
                let mut req1 = SaslAuthenticateRequest::default();
                req1.auth_bytes = Bytes::from(client_first);
                let resp1: SaslAuthenticateResponse = self
                    .send_request(ApiKey::SaslAuthenticate, auth_ver, &req1)
                    .await?;
                check_sasl_resp(&resp1)?;

                // PBKDF2 (4096+ HMAC iterations) is CPU-bound: keep it off the async worker.
                let server_first = resp1.auth_bytes.clone();
                let (client_final, _expected_sig) =
                    tokio::task::spawn_blocking(move || state.handle_server_first(&server_first))
                        .await
                        .map_err(|e| WireError::Sasl(format!("SCRAM worker failed: {e}")))??;
                let mut req2 = SaslAuthenticateRequest::default();
                req2.auth_bytes = Bytes::from(client_final);
                let resp2: SaslAuthenticateResponse = self
                    .send_request(ApiKey::SaslAuthenticate, auth_ver, &req2)
                    .await?;
                check_sasl_resp(&resp2)?;
            }
            WireAuth::None => {}
        }

        Ok(())
    }
}

fn check_sasl_resp(resp: &SaslAuthenticateResponse) -> Result<()> {
    if resp.error_code != 0 {
        let msg = resp
            .error_message
            .as_ref()
            .map(|s| s.to_string())
            .unwrap_or_else(|| format!("SASL error code {}", resp.error_code));
        return Err(WireError::Sasl(msg));
    }
    Ok(())
}

pub(crate) fn build_tls_connector(tls_cfg: &WireTlsConfig) -> Result<TlsConnector> {
    let mut root_store = rustls::RootCertStore::empty();
    root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());

    if let Some(ca_path) = &tls_cfg.ca_pem_path {
        let file = File::open(ca_path).map_err(|e| WireError::Tls(e.to_string()))?;
        let mut reader = BufReader::new(file);
        for cert in rustls_pemfile::certs(&mut reader) {
            let cert = cert.map_err(|e| WireError::Tls(e.to_string()))?;
            root_store
                .add(cert)
                .map_err(|e| WireError::Tls(e.to_string()))?;
        }
    }

    #[allow(deprecated)]
    let provider = rustls::crypto::ring::default_provider();
    let builder = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
        .with_safe_default_protocol_versions()
        .map_err(|e| WireError::Tls(e.to_string()))?
        .with_root_certificates(root_store);
    let client_config = if let (Some(cert_path), Some(key_path)) =
        (&tls_cfg.client_cert_path, &tls_cfg.client_key_path)
    {
        let cert_file = File::open(cert_path).map_err(|e| WireError::Tls(e.to_string()))?;
        let mut cert_reader = BufReader::new(cert_file);
        let certs: Vec<_> = rustls_pemfile::certs(&mut cert_reader)
            .collect::<std::result::Result<_, _>>()
            .map_err(|e| WireError::Tls(e.to_string()))?;

        let key_file = File::open(key_path).map_err(|e| WireError::Tls(e.to_string()))?;
        let mut key_reader = BufReader::new(key_file);
        let key = rustls_pemfile::private_key(&mut key_reader)
            .map_err(|e| WireError::Tls(e.to_string()))?
            .ok_or_else(|| WireError::Tls("No private key found in PEM file".to_string()))?;

        builder
            .with_client_auth_cert(certs, key)
            .map_err(|e| WireError::Tls(e.to_string()))?
    } else {
        builder.with_no_client_auth()
    };

    Ok(TlsConnector::from(Arc::new(client_config)))
}
