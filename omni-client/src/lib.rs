//! OmniKV Client Library
//!
//! Production-grade Rust client for OmniKV's REST API.
//! Supports CRUD, batch operations, scans, health checks, and metrics.

#![expect(
    clippy::doc_markdown,
    clippy::missing_const_for_fn,
    clippy::missing_errors_doc,
    clippy::missing_panics_doc,
    clippy::must_use_candidate,
    clippy::return_self_not_must_use,
    clippy::uninlined_format_args,
    reason = "The published client keeps its current API surface while strict clippy groups are introduced; these documented exceptions are staged for follow-up cleanup."
)]

use reqwest::{Client, StatusCode};
use serde::{Deserialize, Serialize};
use std::time::Duration;

/// OmniKV REST API client.
///
/// Writes do not follow redirects. If a reply is lost or incomplete, the
/// write may have committed. Reconcile the outcome before trying again.
#[derive(Clone)]
pub struct OmniClient {
    base_url: String,
    client: Client,
    write_client: Client,
    token: Option<String>,
}

/// Builder for [`OmniClient`].
pub struct OmniClientBuilder {
    base_url: String,
    timeout: Duration,
    accept_invalid_certs: bool,
    token: Option<String>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct KvPair {
    pub key: String,
    pub value: String,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct ApiResponse<T> {
    pub success: bool,
    pub data: Option<T>,
    pub error: Option<String>,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct WriteResult {
    pub seq: u64,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct HealthStatus {
    pub status: String,
    pub version: String,
    pub uptime_secs: u64,
    pub sstable_count: usize,
}

#[derive(Serialize, Debug)]
pub struct BatchOp {
    pub op: String,
    pub key: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
}

#[derive(Serialize, Debug)]
struct BatchRequest {
    operations: Vec<BatchOp>,
}

enum WriteKind {
    Set,
    Delete,
    Batch { empty: bool },
}

#[derive(Serialize, Debug)]
struct SetRequest {
    key: String,
    value: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    expiry: Option<u64>,
}

#[derive(Debug)]
pub enum OmniClientError {
    Http(reqwest::Error),
    Api(String),
}

impl std::fmt::Display for OmniClientError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Http(e) => write!(f, "HTTP error: {}", e),
            Self::Api(msg) => write!(f, "API error: {}", msg),
        }
    }
}

impl std::error::Error for OmniClientError {}

impl From<reqwest::Error> for OmniClientError {
    fn from(e: reqwest::Error) -> Self {
        Self::Http(e)
    }
}

const QUORUM_ERROR_LIMIT: usize = 4096;
const QUORUM_ERROR_TIMEOUT: Duration = Duration::from_secs(1);

async fn quorum_error_reason(mut response: reqwest::Response) -> Option<String> {
    if response
        .content_length()
        .is_some_and(|len| len > QUORUM_ERROR_LIMIT as u64)
    {
        return None;
    }
    let mut body = Vec::with_capacity(QUORUM_ERROR_LIMIT);
    while let Some(chunk) = response.chunk().await.ok()? {
        if chunk.len() > QUORUM_ERROR_LIMIT - body.len() {
            return None;
        }
        body.extend_from_slice(&chunk);
    }
    let error: ApiResponse<()> = serde_json::from_slice(&body).ok()?;
    if error.success || error.data.is_some() {
        return None;
    }
    error.error.filter(|reason| !reason.trim().is_empty())
}

impl OmniClient {
    /// Create a new client pointing to the given base URL.
    pub fn new(base_url: &str) -> Self {
        Self::builder(base_url)
            .build()
            .expect("Failed to build OmniKV HTTP client")
    }

    /// Create a new client that accepts self-signed TLS certificates.
    ///
    /// This is intended for local development only. Production clients should
    /// use [`OmniClient::new`] or [`OmniClient::builder`] so certificates are
    /// verified by default.
    pub fn new_insecure_for_local_dev(base_url: &str) -> Self {
        Self::builder(base_url)
            .accept_invalid_certs_for_local_dev(true)
            .build()
            .expect("Failed to build OmniKV HTTP client")
    }

    /// Start building a client with explicit options.
    pub fn builder(base_url: &str) -> OmniClientBuilder {
        OmniClientBuilder {
            base_url: base_url.trim_end_matches('/').to_string(),
            timeout: Duration::from_secs(30),
            accept_invalid_certs: false,
            token: None,
        }
    }

    /// Set the JWT bearer token for authenticated requests.
    pub fn with_token(mut self, token: &str) -> Self {
        self.token = Some(token.to_string());
        self
    }

    fn key_url(&self, key: &str, quorum: bool) -> Result<reqwest::Url, OmniClientError> {
        // URL normalization would discard these segments or strip characters.
        if matches!(key, "" | "." | "..") || key.contains(['\t', '\r', '\n']) {
            return Err(OmniClientError::Api(
                "Key cannot be represented in a REST path".into(),
            ));
        }
        let invalid_url = || OmniClientError::Api("Invalid REST base URL".into());
        let mut url = reqwest::Url::parse(&self.base_url).map_err(|_| invalid_url())?;
        {
            let mut path = url.path_segments_mut().map_err(|()| invalid_url())?;
            path.pop_if_empty();
            if quorum {
                path.push("quorum");
            }
            path.push("kv").push(key);
        }
        Ok(url)
    }

    /// GET a single key.
    pub async fn get(&self, key: &str) -> Result<Option<String>, OmniClientError> {
        let mut req = self.client.get(self.key_url(key, false)?);
        if let Some(ref t) = self.token {
            req = req.bearer_auth(t);
        }
        let resp = req.send().await?;
        if resp.status().is_success() {
            let body: ApiResponse<KvPair> = resp.json().await?;
            Ok(body.data.map(|kv| kv.value))
        } else if resp.status().as_u16() == 404 {
            Ok(None)
        } else {
            let body: ApiResponse<()> = resp.json().await?;
            Err(OmniClientError::Api(body.error.unwrap_or_default()))
        }
    }

    async fn quorum_response(
        &self,
        url: reqwest::Url,
    ) -> Result<reqwest::Response, OmniClientError> {
        let mut request = self.write_client.get(url);
        if let Some(token) = &self.token {
            request = request.bearer_auth(token);
        }
        let response = request.send().await?;
        let status = response.status();
        let mut headers = response.headers().get_all("x-omnikv-read-index").iter();
        let index = headers
            .next()
            .and_then(|v| v.to_str().ok()?.parse::<u64>().ok());
        if matches!(index, Some(1..)) && headers.next().is_none() {
            return Ok(response);
        }
        let mut message = format!("Quorum read unconfirmed (HTTP {status})");
        if matches!(
            status,
            StatusCode::BAD_REQUEST | StatusCode::SERVICE_UNAVAILABLE
        ) && !response.headers().contains_key("x-omnikv-read-index")
        {
            if let Ok(Some(reason)) =
                tokio::time::timeout(QUORUM_ERROR_TIMEOUT, quorum_error_reason(response)).await
            {
                message.push_str(": ");
                message.push_str(&reason);
            }
        }
        Err(OmniClientError::Api(message))
    }

    /// Read from a Raft voter after quorum confirmation. An unsupported route is an error.
    pub async fn quorum_get(&self, key: &str) -> Result<Option<String>, OmniClientError> {
        let response = self.quorum_response(self.key_url(key, true)?).await?;
        let status = response.status();
        let body: ApiResponse<KvPair> = response.json().await?;
        match (status, body.success, body.data, body.error) {
            (StatusCode::OK, true, Some(row), None) if row.key == key => Ok(Some(row.value)),
            (StatusCode::NOT_FOUND, false, None, Some(error)) if error == "Key not found" => {
                Ok(None)
            }
            (status, false, None, Some(error))
                if (status.is_client_error() || status.is_server_error())
                    && !error.trim().is_empty() =>
            {
                Err(OmniClientError::Api(error))
            }
            _ => Err(OmniClientError::Api(format!(
                "Invalid quorum GET response (HTTP {status})"
            ))),
        }
    }

    async fn send_write(
        &self,
        mut req: reqwest::RequestBuilder,
        kind: WriteKind,
    ) -> Result<u64, OmniClientError> {
        if let Some(ref token) = self.token {
            req = req.bearer_auth(token);
        }
        let response = req.send().await?;
        let status = response.status();
        let body: ApiResponse<WriteResult> = response.json().await?;
        if let Some(error) = body.error {
            return Err(OmniClientError::Api(error));
        }
        let expected = match kind {
            WriteKind::Set => StatusCode::CREATED,
            WriteKind::Delete | WriteKind::Batch { .. } => StatusCode::OK,
        };
        let empty_batch = matches!(kind, WriteKind::Batch { empty: true });
        match body.data {
            Some(write) if status == expected && body.success && (write.seq > 0 || empty_batch) => {
                Ok(write.seq)
            }
            _ => Err(OmniClientError::Api(format!(
                "Invalid write acknowledgement (HTTP {status})"
            ))),
        }
    }

    /// SET a key-value pair.
    pub async fn set(&self, key: &str, value: &str) -> Result<u64, OmniClientError> {
        self.set_with_ttl(key, value, None).await
    }

    /// SET with optional TTL.
    pub async fn set_with_ttl(
        &self,
        key: &str,
        value: &str,
        ttl: Option<u64>,
    ) -> Result<u64, OmniClientError> {
        let url = format!("{}/kv", self.base_url);
        let body = SetRequest {
            key: key.to_string(),
            value: value.to_string(),
            expiry: ttl,
        };
        self.send_write(self.write_client.post(url).json(&body), WriteKind::Set)
            .await
    }

    /// DELETE a key.
    pub async fn delete(&self, key: &str) -> Result<(), OmniClientError> {
        self.send_write(
            self.write_client.delete(self.key_url(key, false)?),
            WriteKind::Delete,
        )
        .await
        .map(|_| ())
    }

    /// Scan an inclusive key range. Oversized responses return an API error.
    pub async fn scan(
        &self,
        start: &str,
        end: &str,
        limit: Option<usize>,
    ) -> Result<Vec<KvPair>, OmniClientError> {
        self.read_scan(start, end, limit, false).await
    }

    /// Scan a Raft voter after quorum confirmation. Never falls back to a local scan.
    pub async fn quorum_scan(
        &self,
        start: &str,
        end: &str,
        limit: Option<usize>,
    ) -> Result<Vec<KvPair>, OmniClientError> {
        self.read_scan(start, end, limit, true).await
    }

    async fn read_scan(
        &self,
        start: &str,
        end: &str,
        limit: Option<usize>,
        quorum: bool,
    ) -> Result<Vec<KvPair>, OmniClientError> {
        let path = if quorum { "quorum/scan" } else { "scan" };
        let mut url = reqwest::Url::parse(&format!("{}/{path}", self.base_url))
            .map_err(|_| OmniClientError::Api("Invalid REST base URL".into()))?;
        url.query_pairs_mut()
            .append_pair("start", start)
            .append_pair("end", end);
        if let Some(limit) = limit {
            url.query_pairs_mut()
                .append_pair("limit", &limit.to_string());
        }
        let resp = if quorum {
            self.quorum_response(url).await?
        } else {
            let mut req = self.client.get(url);
            if let Some(ref t) = self.token {
                req = req.bearer_auth(t);
            }
            req.send().await?
        };
        let status = resp.status();
        let body: ApiResponse<Vec<KvPair>> = resp.json().await?;
        if let Some(error) = body.error {
            return Err(OmniClientError::Api(error));
        }
        match body.data {
            Some(rows) if status == StatusCode::OK && body.success => Ok(rows),
            _ => Err(OmniClientError::Api(format!(
                "Invalid scan response (HTTP {status})"
            ))),
        }
    }

    /// Execute a batch of operations atomically.
    /// A cluster can return zero for an empty batch without appending a log entry.
    pub async fn batch(&self, ops: Vec<BatchOp>) -> Result<u64, OmniClientError> {
        let url = format!("{}/batch", self.base_url);
        let body = BatchRequest { operations: ops };
        let kind = WriteKind::Batch {
            empty: body.operations.is_empty(),
        };
        self.send_write(self.write_client.post(url).json(&body), kind)
            .await
    }

    /// Check server health.
    pub async fn health(&self) -> Result<HealthStatus, OmniClientError> {
        let url = format!("{}/health", self.base_url);
        let resp = self.client.get(&url).send().await?;
        let body: ApiResponse<HealthStatus> = resp.json().await?;
        body.data
            .ok_or_else(|| OmniClientError::Api("No health data".into()))
    }

    /// Fetch Prometheus metrics as raw text.
    pub async fn metrics(&self) -> Result<String, OmniClientError> {
        let url = format!("{}/metrics", self.base_url);
        let resp = self.client.get(&url).send().await?;
        Ok(resp.text().await?)
    }
}

impl OmniClientBuilder {
    /// Set the request timeout.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Set the JWT bearer token for authenticated requests.
    pub fn token(mut self, token: &str) -> Self {
        self.token = Some(token.to_string());
        self
    }

    /// Accept invalid TLS certificates for local development.
    ///
    /// Do not enable this in production.
    pub fn accept_invalid_certs_for_local_dev(mut self, accept: bool) -> Self {
        self.accept_invalid_certs = accept;
        self
    }

    /// Build the configured client.
    pub fn build(self) -> Result<OmniClient, OmniClientError> {
        let builder = || {
            Client::builder()
                .timeout(self.timeout)
                .pool_max_idle_per_host(10)
                .danger_accept_invalid_certs(self.accept_invalid_certs)
        };
        let client = builder().build()?;
        let write_client = builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .build()?;

        Ok(OmniClient {
            base_url: self.base_url,
            client,
            write_client,
            token: self.token,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};
    use tokio::net::TcpListener;

    async fn spawn_one_response(
        status: &str,
        body: &'static str,
    ) -> (String, tokio::task::JoinHandle<String>) {
        let response = format!(
            "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        );
        spawn_reply(response).await
    }

    async fn spawn_reply(response: String) -> (String, tokio::task::JoinHandle<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept test client");
            let mut reader = BufReader::new(&mut stream);
            let mut request = String::new();
            reader.read_line(&mut request).await.unwrap();
            let mut length = 0;
            loop {
                let mut line = String::new();
                assert!(reader.read_line(&mut line).await.unwrap() > 0);
                if line == "\r\n" {
                    break;
                }
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse().unwrap();
                }
            }
            reader.read_exact(&mut vec![0; length]).await.unwrap();
            stream
                .write_all(response.as_bytes())
                .await
                .expect("write test response");
            request
        });

        (format!("http://{addr}"), handle)
    }

    #[tokio::test]
    async fn client_contract_quorum_reads_require_a_confirmed_index() {
        let row = r#"{"success":true,"data":{"key":"a/b","value":"read"},"error":null}"#;
        let missing = r#"{"success":false,"data":null,"error":"Key not found"}"#;
        let empty = r#"{"success":true,"data":[],"error":null}"#;
        let reply = |status: &str, headers: &str, body: &str| {
            spawn_reply(format!(
                "HTTP/1.1 {status}\r\n{headers}content-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            ))
        };
        let confirmed = "x-omnikv-read-index: 17\r\n";
        for header in [
            "",
            "x-omnikv-read-index: 0\r\n",
            "x-omnikv-read-index: invalid\r\n",
            "x-omnikv-read-index: 2\r\nx-omnikv-read-index: 3\r\n",
        ] {
            for (status, body) in [("404 Not Found", missing), ("200 OK", row)] {
                let (url, server) = reply(status, header, body).await;
                assert!(OmniClient::new(&url).quorum_get("a/b").await.is_err());
                server.await.unwrap();
            }
            let (url, server) = reply("200 OK", header, empty).await;
            assert!(OmniClient::new(&url)
                .quorum_scan("a", "z", None)
                .await
                .is_err());
            server.await.unwrap();
        }
        let (url, server) = reply("200 OK", confirmed, row).await;
        assert_eq!(
            OmniClient::new(&url)
                .quorum_get("a/b")
                .await
                .unwrap()
                .as_deref(),
            Some("read")
        );
        assert_eq!(server.await.unwrap(), "GET /quorum/kv/a%2Fb HTTP/1.1\r\n");
        let (url, server) = reply("404 Not Found", confirmed, missing).await;
        assert_eq!(OmniClient::new(&url).quorum_get("a/b").await.unwrap(), None);
        server.await.unwrap();
        let busy =
            r#"{"success":false,"data":null,"error":"point read capacity exhausted, retry later"}"#;
        let (url, server) = reply("503 Service Unavailable", confirmed, busy).await;
        assert!(matches!(
            OmniClient::new(&url).quorum_get("a/b").await,
            Err(OmniClientError::Api(message)) if message == "point read capacity exhausted, retry later"
        ));
        server.await.unwrap();
        for (status, body, key) in [
            ("200 OK", row, "different-key"),
            ("200 OK", busy, "a/b"),
            ("503 Service Unavailable", row, "a/b"),
        ] {
            let (url, server) = reply(status, confirmed, body).await;
            assert!(matches!(
                OmniClient::new(&url).quorum_get(key).await,
                Err(OmniClientError::Api(message)) if message.starts_with("Invalid quorum GET response")
            ));
            server.await.unwrap();
        }
        let (url, server) = reply("200 OK", confirmed, empty).await;
        assert!(OmniClient::new(&url)
            .quorum_scan("a", "z", Some(2))
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            server.await.unwrap(),
            "GET /quorum/scan?start=a&end=z&limit=2 HTTP/1.1\r\n"
        );
    }

    #[tokio::test]
    async fn client_contract_quorum_scan_preserves_rejections_without_accepting_data() {
        for (status, body, reason) in [
            (
                "400 Bad Request",
                r#"{"success":false,"data":null,"error":"scan limit exceeded"}"#,
                Some("scan limit exceeded"),
            ),
            (
                "503 Service Unavailable",
                r#"{"success":false,"data":null,"error":"scan capacity exhausted, retry later"}"#,
                Some("scan capacity exhausted, retry later"),
            ),
            (
                "503 Service Unavailable",
                r#"{"success":true,"data":[],"error":null}"#,
                None,
            ),
            ("400 Bad Request", "invalid query", None),
        ] {
            let (url, server) = spawn_one_response(status, body).await;
            let result = OmniClient::new(&url).quorum_scan("a", "z", None).await;
            let mut expected = format!("Quorum read unconfirmed (HTTP {status})");
            if let Some(reason) = reason {
                expected.push_str(": ");
                expected.push_str(reason);
            }
            assert!(matches!(result, Err(OmniClientError::Api(message)) if message == expected));
            server.await.unwrap();
        }
    }

    #[tokio::test]
    async fn client_contract_stalled_quorum_diagnostic_keeps_the_http_error() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (release, wait) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut reader = BufReader::new(stream);
            loop {
                let mut line = String::new();
                assert!(reader.read_line(&mut line).await.unwrap() > 0);
                if line == "\r\n" {
                    break;
                }
            }
            reader.get_mut().write_all(
                b"HTTP/1.1 503 Service Unavailable\r\ntransfer-encoding: chunked\r\n\r\n1\r\n{\r\n"
            ).await.unwrap();
            wait.await.unwrap();
        });
        let client = OmniClient::new(&format!("http://{addr}"));
        let result = tokio::time::timeout(Duration::from_secs(5), client.quorum_get("k"))
            .await
            .expect("stalled diagnostic consumed the request timeout");
        release.send(()).unwrap();
        server.await.unwrap();
        assert!(matches!(result, Err(OmniClientError::Api(message))
            if message == "Quorum read unconfirmed (HTTP 503 Service Unavailable)"));
    }

    #[tokio::test]
    async fn client_contract_quorum_errors_require_a_complete_bounded_body() {
        let json = r#"{"success":false,"data":null,"error":"busy"}"#;
        let padded = format!("{json:<4096}");
        let generic = "Quorum read unconfirmed (HTTP 503 Service Unavailable)";
        let detailed = format!("{generic}: busy");
        let chunked = format!(
            "transfer-encoding: chunked\r\n\r\n800\r\n{}\r\n800\r\n{}\r\n",
            &padded[..2048],
            &padded[2048..]
        );
        for (response, expected) in [
            (
                format!("content-length: 4096\r\n\r\n{padded}"),
                detailed.as_str(),
            ),
            (format!("content-length: 4097\r\n\r\n{padded} "), generic),
            (format!("{chunked}0\r\n\r\n"), detailed.as_str()),
            (format!("{chunked}1\r\n \r\n0\r\n\r\n"), generic),
            (chunked, generic),
        ] {
            let (url, server) = spawn_reply(format!(
                "HTTP/1.1 503 Service Unavailable\r\nconnection: close\r\n{response}"
            ))
            .await;
            let result = OmniClient::new(&url).quorum_scan("a", "z", None).await;
            assert!(matches!(result, Err(OmniClientError::Api(message)) if message == expected));
            server.await.unwrap();
        }
    }

    #[tokio::test]
    async fn client_contract_scan_distinguishes_empty_pages_from_errors() {
        let empty = r#"{"success":true,"data":[],"error":null}"#;
        for (status, body) in [
            (
                "422 Unprocessable Entity",
                r#"{"success":false,"data":null,"error":"scan response too large"}"#,
            ),
            ("500 Internal Server Error", empty),
            ("200 OK", r#"{"success":false,"data":[],"error":null}"#),
            ("200 OK", r#"{"success":true,"data":null,"error":null}"#),
        ] {
            let (url, server) = spawn_one_response(status, body).await;
            let result = OmniClient::new(&url).scan("a", "z", None).await;
            assert!(
                matches!(result, Err(OmniClientError::Api(_))),
                "{status}: {result:?}"
            );
            server.await.unwrap();
        }
        let (url, server) = spawn_one_response("200 OK", empty).await;
        assert!(OmniClient::new(&url)
            .scan("a&b", "z+#", Some(0))
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            server.await.unwrap(),
            "GET /scan?start=a%26b&end=z%2B%23&limit=0 HTTP/1.1\r\n"
        );
    }

    #[tokio::test]
    async fn client_contract_health_smoke_accepts_stable_rest_envelope() {
        let body = r#"{"success":true,"data":{"status":"ok","version":"0.3.0","uptime_secs":7,"sstable_count":2},"error":null}"#;
        let (base_url, server) = spawn_one_response("200 OK", body).await;

        let health = OmniClient::new(&base_url).health().await.expect("health");
        server.await.expect("server task");

        assert_eq!(health.status, "ok");
        assert_eq!(health.version, "0.3.0");
        assert_eq!(health.uptime_secs, 7);
        assert_eq!(health.sstable_count, 2);
    }

    #[tokio::test]
    async fn client_contract_missing_key_maps_to_none() {
        let body = r#"{"success":false,"data":null,"error":"Key not found"}"#;
        let (base_url, server) = spawn_one_response("404 Not Found", body).await;

        let value = OmniClient::new(&base_url)
            .get("missing")
            .await
            .expect("missing key maps to Ok(None)");
        server.await.expect("server task");

        assert_eq!(value, None);
    }

    #[tokio::test]
    async fn client_contract_rejects_keys_that_url_parsing_would_change() {
        let client = OmniClient::new("http://127.0.0.1:1");
        for key in ["", ".", "..", "a\tb", "a\rb", "a\nb"] {
            assert!(matches!(
                client.delete(key).await,
                Err(OmniClientError::Api(_))
            ));
            assert!(matches!(
                client.get(key).await,
                Err(OmniClientError::Api(_))
            ));
        }
    }

    #[tokio::test]
    async fn client_contract_delete_and_get_address_the_same_literal_key() {
        let key = "account?old#1/%2F";
        let path = "/prefix/kv/account%3Fold%231%2F%252F";
        let (url, server) = spawn_one_response(
            "200 OK",
            r#"{"success":true,"data":{"seq":7},"error":null}"#,
        )
        .await;
        OmniClient::new(&format!("{url}/prefix"))
            .delete(key)
            .await
            .unwrap();
        assert_eq!(server.await.unwrap(), format!("DELETE {path} HTTP/1.1\r\n"));

        let (url, server) = spawn_one_response("404 Not Found", "").await;
        assert_eq!(
            OmniClient::new(&format!("{url}/prefix"))
                .get(key)
                .await
                .unwrap(),
            None
        );
        assert_eq!(server.await.unwrap(), format!("GET {path} HTTP/1.1\r\n"));
    }

    #[tokio::test]
    async fn client_contract_delete_rejects_a_truncated_reply() {
        let (url, server) =
            spawn_reply("HTTP/1.1 200 OK\r\ncontent-length: 40\r\n\r\n{".into()).await;
        let result = OmniClient::new(&url).delete("k").await;
        server.await.unwrap();
        assert!(matches!(result, Err(OmniClientError::Http(_))));
    }

    #[tokio::test]
    async fn client_contract_write_does_not_follow_redirects() {
        let target = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let status = format!(
            "307 Temporary Redirect\r\nlocation: http://{}/kv",
            target.local_addr().unwrap()
        );
        let (url, server) = spawn_one_response(
            &status,
            r#"{"success":false,"data":null,"error":"redirect"}"#,
        )
        .await;
        let client = OmniClient::new(&url);
        tokio::select! {
            result = client.set("k", "old") => assert!(matches!(result, Err(OmniClientError::Api(msg)) if msg == "redirect")),
            _ = target.accept() => panic!("the client followed a write redirect"),
        }
        server.await.unwrap();
    }

    #[tokio::test]
    async fn client_contract_zero_sequence_is_only_valid_for_an_empty_batch() {
        let zero = r#"{"success":true,"data":{"seq":0},"error":null}"#;
        let (url, server) = spawn_one_response("200 OK", zero).await;
        let ops = vec![BatchOp {
            op: "delete".into(),
            key: "k".into(),
            value: None,
        }];
        assert!(OmniClient::new(&url).batch(ops).await.is_err());
        server.await.unwrap();

        let (url, server) = spawn_one_response("200 OK", zero).await;
        assert!(OmniClient::new(&url).delete("k").await.is_err());
        server.await.unwrap();

        for (status, body) in [
            ("503 Service Unavailable", zero),
            (
                "200 OK",
                r#"{"success":false,"data":{"seq":0},"error":null}"#,
            ),
            ("200 OK", r#"{"success":true,"data":null,"error":null}"#),
        ] {
            let (url, server) = spawn_one_response(status, body).await;
            assert!(OmniClient::new(&url).batch(vec![]).await.is_err());
            server.await.unwrap();
        }
        let (url, server) = spawn_one_response("200 OK", zero).await;
        assert_eq!(OmniClient::new(&url).batch(vec![]).await.unwrap(), 0);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn client_contract_batch_preserves_leader_error_and_sequence() {
        let ops = || {
            vec![BatchOp {
                op: "delete".into(),
                key: "k".into(),
                value: None,
            }]
        };
        let body = r#"{"success":false,"data":null,"error":"NOT_LEADER the leader is node 2"}"#;
        let (url, server) = spawn_one_response("503 Service Unavailable", body).await;
        let result = OmniClient::new(&url).batch(ops()).await;
        server.await.unwrap();
        assert!(
            matches!(result, Err(OmniClientError::Api(msg)) if msg == "NOT_LEADER the leader is node 2")
        );
        let (url, server) = spawn_one_response(
            "200 OK",
            r#"{"success":true,"data":{"seq":9},"error":null}"#,
        )
        .await;
        assert_eq!(OmniClient::new(&url).batch(ops()).await.unwrap(), 9);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn client_contract_delete_checks_the_reply() {
        let body = r#"{"success":false,"data":null,"error":"denied"}"#;
        for status in ["403 Forbidden", "200 OK"] {
            let (url, server) = spawn_one_response(status, body).await;
            let result = OmniClient::new(&url).delete("k").await;
            server.await.unwrap();
            assert!(matches!(result, Err(OmniClientError::Api(msg)) if msg == "denied"));
        }
        let (url, server) = spawn_one_response(
            "200 OK",
            r#"{"success":true,"data":{"seq":7},"error":null}"#,
        )
        .await;
        OmniClient::new(&url).delete("k").await.unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn client_contract_set_requires_a_valid_acknowledgement() {
        let ok = r#"{"success":true,"data":{"seq":7},"error":null}"#;
        for (status, body) in [
            ("503 Service Unavailable", ok),
            ("202 Accepted", ok),
            (
                "201 Created",
                r#"{"success":true,"data":null,"error":null}"#,
            ),
            (
                "201 Created",
                r#"{"success":true,"data":{"seq":0},"error":null}"#,
            ),
            (
                "201 Created",
                r#"{"success":true,"data":{"seq":7},"error":"failed"}"#,
            ),
            ("201 Created", r#"{"success":true,"data":"#),
        ] {
            let (url, server) = spawn_one_response(status, body).await;
            let result = OmniClient::new(&url).set("k", "v").await;
            server.await.unwrap();
            assert!(result.is_err(), "{status} {body} returned {result:?}");
        }
        let (url, server) = spawn_one_response("201 Created", ok).await;
        assert_eq!(OmniClient::new(&url).set("k", "v").await.unwrap(), 7);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn client_contract_api_error_preserves_stable_error_code() {
        let body = r#"{"success":false,"data":null,"error":"VALUE_TOO_LARGE"}"#;
        let (base_url, server) = spawn_one_response("400 Bad Request", body).await;

        let err = OmniClient::new(&base_url)
            .set("large", "value")
            .await
            .expect_err("server error");
        server.await.expect("server task");

        match err {
            OmniClientError::Api(message) => assert_eq!(message, "VALUE_TOO_LARGE"),
            OmniClientError::Http(error) => panic!("expected API error, got HTTP error: {error}"),
        }
    }
}
