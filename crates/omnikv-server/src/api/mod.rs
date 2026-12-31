//! REST API Server (Axum)
//!
//! Production-grade HTTP/1.1 + HTTP/2 REST API with:
//! - CRUD operations (GET, SET, DELETE, SCAN)
//! - Transaction support (BEGIN, COMMIT, ROLLBACK)
//! - Backup/restore endpoints
//! - Prometheus metrics export
//! - JWT authentication middleware
//! - Health checks

use axum::{
    Json, Router,
    body::Body,
    extract::DefaultBodyLimit,
    extract::Request,
    extract::connect_info::ConnectInfo,
    extract::{Extension, MatchedPath, Path, Query, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    middleware,
    response::{IntoResponse, Response},
};
use omni_engine::hardening::RateLimiter;
use omni_engine::metrics_prometheus;
use omni_engine::{OmniError, OmniKV, WriteBatch};
use omnikv_server::api_contracts::{BatchRequest, ScanQuery, SetRequest, TokenRequest};
use serde::{Deserialize, Serialize};
use std::net::SocketAddr;
use std::path::{Component, Path as FsPath, PathBuf};
use std::sync::Arc;
use tower_http::cors::CorsLayer;

pub mod readiness;

/// Default number of rows returned by REST `/scan` when no limit is supplied.
const DEFAULT_REST_SCAN_LIMIT: usize = 1_000;

/// Hard cap for REST `/scan` responses.
const MAX_REST_SCAN_LIMIT: usize = 10_000;

/// Hard cap for JSON request bodies accepted by the REST API.
const MAX_REST_BODY_BYTES: usize = 1024 * 1024;

/// Default JWT lifetime minted by the bootstrap token endpoint.
const DEFAULT_TOKEN_TTL_SECS: u64 = 60 * 60;

/// Maximum JWT lifetime accepted by the bootstrap token endpoint.
const MAX_TOKEN_TTL_SECS: u64 = 24 * 60 * 60;

const VALID_TOKEN_ROLES: &[&str] = &["read", "write", "backup", "restore", "cluster", "admin"];

/// Application state shared across all handlers.
#[derive(Clone)]
pub struct AppState {
    pub(crate) scans: crate::ScanBudget,
    pub db: Arc<OmniKV>,
    pub jwt_secret: String,
    pub bootstrap_admin_key: String,
    pub manifest_path: String,
    pub wal_path: String,
    pub backup_dir: String,
    pub rate_limiter: Arc<RateLimiter>,
    /// The cluster write gateway when this server booted as a Raft
    /// member. `None` = single-node mode.
    pub cluster_gateway: Option<Arc<omni_engine::raft_gateway::ClusterGateway>>,
    /// This node's openraft id when clustered.
    pub cluster_node_id: Option<u64>,
    pub cluster_address: Option<String>,
    pub read_lag_entries: u64,
}

#[derive(Serialize)]
pub struct ApiResponse<T: Serialize> {
    pub success: bool,
    pub data: Option<T>,
    pub error: Option<String>,
}

impl<T: Serialize> ApiResponse<T> {
    pub fn ok(data: T) -> Json<Self> {
        Json(Self {
            success: true,
            data: Some(data),
            error: None,
        })
    }
    pub fn err(msg: &str) -> Json<Self> {
        Json(Self {
            success: false,
            data: None,
            error: Some(msg.to_string()),
        })
    }
}

#[derive(Serialize)]
pub struct KeyValue {
    pub key: String,
    pub value: String,
}

#[derive(Serialize)]
pub struct WriteResult {
    pub seq: u64,
}

#[derive(Serialize)]
pub struct HealthStatus {
    pub status: String,
    pub version: String,
    pub uptime_secs: u64,
    pub sstable_count: usize,
}

#[derive(Serialize)]
pub struct MetricsOutput {
    pub text: String,
}

// The role model lives in `crate::auth` so the TCP command interface and
// this middleware enforce identical rules from one definition.
use crate::auth::RequiredRole;

#[derive(Clone, Copy)]
enum AuditOutcome {
    Success,
    Denied,
    Failure,
}

impl AuditOutcome {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Denied => "denied",
            Self::Failure => "failure",
        }
    }
}

fn audit_event(
    event: &'static str,
    outcome: AuditOutcome,
    subject: &str,
    role: &str,
    route: &str,
    reason: &str,
) {
    tracing::info!(
        target: "omnikv.audit",
        audit_event = event,
        outcome = outcome.as_str(),
        subject,
        role,
        route,
        reason,
        "security audit event"
    );
}

fn audit_claims_event(
    event: &'static str,
    outcome: AuditOutcome,
    claims: &crate::auth::Claims,
    route: &str,
    reason: &str,
) {
    audit_event(event, outcome, &claims.sub, &claims.role, route, reason);
}

fn audit_anonymous_event(event: &'static str, outcome: AuditOutcome, route: &str, reason: &str) {
    audit_event(event, outcome, "anonymous", "unknown", route, reason);
}

fn matched_route_template(req: &Request<Body>) -> String {
    req.extensions().get::<MatchedPath>().map_or_else(
        || req.uri().path().to_string(),
        |path| path.as_str().to_string(),
    )
}

fn is_valid_token_role(role: &str) -> bool {
    VALID_TOKEN_ROLES.contains(&role)
}

/// Map internal storage errors to stable, sanitized client-facing error codes.
/// Internal error details are never exposed to clients — they are logged server-side.
fn sanitize_storage_err(e: &OmniError) -> String {
    tracing::error!(error = ?e, "internal storage error");
    match e {
        OmniError::KeyNotFound => "NOT_FOUND".to_string(),
        OmniError::BatchTooLarge(_) => "BATCH_TOO_LARGE".to_string(),
        OmniError::ValueTooLarge(_) => "VALUE_TOO_LARGE".to_string(),
        OmniError::UnsupportedVersion { .. } => "UNSUPPORTED_VERSION".to_string(),
        OmniError::StaleSnapshot { .. } => "STALE_SNAPSHOT".to_string(),
        // The one client-caused error that is safe — and useful — to
        // explain: the write hit a follower, and the caller needs the
        // leader's id to retry there. Without it, a clustered client
        // sees STORAGE_ERROR on every write to a follower and has no
        // way to recover.
        OmniError::NotLeader { leader_id } => match leader_id {
            Some(id) => format!("NOT_LEADER the leader is node {id}"),
            None => "NOT_LEADER no leader elected yet".to_string(),
        },
        _ => "STORAGE_ERROR".to_string(),
    }
}

/// Map a generic std::error::Error to a sanitized client-facing message.
fn sanitize_err(e: &impl std::fmt::Debug) -> String {
    tracing::error!(error = ?e, "internal error");
    "INTERNAL_ERROR".to_string()
}

/// Derive correct HTTP status code from OmniError variant.
fn http_status_for_storage_err(e: &OmniError) -> StatusCode {
    match e {
        OmniError::KeyNotFound => StatusCode::NOT_FOUND,
        OmniError::StaleSnapshot { .. } => StatusCode::CONFLICT,
        OmniError::BatchTooLarge(_) | OmniError::ValueTooLarge(_) => StatusCode::BAD_REQUEST,
        // The client asked the wrong node: the write is well-formed, it
        // just has to go to the leader. 503 (not 500) keeps it out of the
        // "server is broken" bucket for operators' alerting.
        OmniError::NotLeader { .. } => StatusCode::SERVICE_UNAVAILABLE,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

pub fn build_router(state: AppState) -> Router {
    let quorum_routes = Router::new()
        .route("/quorum/kv/:key", axum::routing::get(get_handler::<true>))
        .route("/quorum/scan", axum::routing::get(scan_handler::<true>))
        .route_layer(middleware::map_response(no_store));
    let read_routes = Router::new()
        .route("/kv/:key", axum::routing::get(get_handler::<false>))
        .route("/scan", axum::routing::get(scan_handler::<false>))
        .merge(quorum_routes)
        .route_layer(middleware::from_fn_with_state(state.clone(), require_read));

    let write_routes = Router::new()
        .route("/kv", axum::routing::post(set_handler))
        .route("/kv/:key", axum::routing::delete(delete_handler))
        .route("/batch", axum::routing::post(batch_handler))
        .route_layer(middleware::from_fn_with_state(state.clone(), require_write));

    let backup_routes = Router::new()
        .route("/admin/backup", axum::routing::post(backup_handler))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            require_backup,
        ));

    let restore_routes = Router::new()
        .route("/admin/restore", axum::routing::post(restore_handler))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            require_restore,
        ));

    let cluster_routes = Router::new()
        .route("/ready/write", axum::routing::get(readiness::handler))
        .route(
            "/cluster/status",
            axum::routing::get(cluster_status_handler),
        )
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            require_cluster,
        ));

    let admin_routes = Router::new()
        .route("/metrics", axum::routing::get(metrics_handler))
        .route("/admin/compact", axum::routing::post(compact_handler))
        .route_layer(middleware::from_fn_with_state(state.clone(), require_admin));

    Router::new()
        .route("/health", axum::routing::get(health_handler))
        .route("/ready", axum::routing::get(readiness::handler))
        .route("/ready/read", axum::routing::get(readiness::handler))
        .route("/auth/token", axum::routing::post(token_handler))
        .merge(read_routes)
        .merge(write_routes)
        .merge(backup_routes)
        .merge(restore_routes)
        .merge(cluster_routes)
        .merge(admin_routes)
        .layer(Extension(Arc::new(readiness::Probes::default())))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            rest_rate_limit,
        ))
        .layer(DefaultBodyLimit::max(MAX_REST_BODY_BYTES))
        .layer(CorsLayer::permissive())
        .with_state(state)
}

#[expect(
    clippy::result_large_err,
    reason = "Axum middleware convention returns Result<Response, Response>; boxing the error side would obscure the handler contract for no runtime benefit."
)]
async fn rest_rate_limit(
    State(state): State<AppState>,
    req: Request<Body>,
    next: middleware::Next,
) -> Result<Response, Response> {
    let peer_addr = req
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|ConnectInfo(addr)| *addr);
    let identity = rest_rate_limit_identity(req.headers(), &state.jwt_secret, peer_addr);
    match state.rate_limiter.try_acquire(&identity) {
        Ok(_) => Ok(next.run(req).await),
        Err(retry_after_ms) => {
            metrics_prometheus::record_rate_limit_rejection("rest");
            Err(rate_limit_response(retry_after_ms))
        }
    }
}

fn rest_rate_limit_identity(
    headers: &HeaderMap,
    jwt_secret: &str,
    peer_addr: Option<SocketAddr>,
) -> String {
    if let Some(header_value) = headers.get(header::AUTHORIZATION)
        && let Ok(header_value) = header_value.to_str()
        && let Some(token) = crate::auth::extract_bearer(header_value)
        && let Ok(claims) = crate::auth::verify_token(token, jwt_secret)
    {
        return format!("rest:user:{}", claims.sub);
    }

    if let Some(addr) = peer_addr {
        return format!("rest:ip:{}", addr.ip());
    }

    if let Some(forwarded_for) = headers.get("x-forwarded-for").and_then(|v| v.to_str().ok())
        && let Some(first_ip) = forwarded_for.split(',').next()
    {
        return format!("rest:ip:{}", first_ip.trim());
    }

    if let Some(real_ip) = headers.get("x-real-ip").and_then(|v| v.to_str().ok()) {
        return format!("rest:ip:{}", real_ip.trim());
    }

    "rest:anonymous".to_string()
}

fn rate_limit_response(retry_after_ms: u64) -> Response {
    let retry_after_secs = retry_after_ms.div_ceil(1000).max(1);
    let mut response = (
        StatusCode::TOO_MANY_REQUESTS,
        ApiResponse::<()>::err("rate limit exceeded"),
    )
        .into_response();
    if let Ok(value) = HeaderValue::from_str(&retry_after_secs.to_string()) {
        response.headers_mut().insert(header::RETRY_AFTER, value);
    }
    response
}

#[expect(
    clippy::result_large_err,
    reason = "Axum middleware convention returns Result<Response, Response>; boxing the error side would obscure the handler contract for no runtime benefit."
)]
async fn require_read(
    State(state): State<AppState>,
    req: Request<Body>,
    next: middleware::Next,
) -> Result<Response, Response> {
    require_role(state, req, next, RequiredRole::Read).await
}

#[expect(
    clippy::result_large_err,
    reason = "Axum middleware convention returns Result<Response, Response>; boxing the error side would obscure the handler contract for no runtime benefit."
)]
async fn require_write(
    State(state): State<AppState>,
    req: Request<Body>,
    next: middleware::Next,
) -> Result<Response, Response> {
    require_role(state, req, next, RequiredRole::Write).await
}

#[expect(
    clippy::result_large_err,
    reason = "Axum middleware convention returns Result<Response, Response>; boxing the error side would obscure the handler contract for no runtime benefit."
)]
async fn require_backup(
    State(state): State<AppState>,
    req: Request<Body>,
    next: middleware::Next,
) -> Result<Response, Response> {
    require_role(state, req, next, RequiredRole::Backup).await
}

#[expect(
    clippy::result_large_err,
    reason = "Axum middleware convention returns Result<Response, Response>; boxing the error side would obscure the handler contract for no runtime benefit."
)]
async fn require_restore(
    State(state): State<AppState>,
    req: Request<Body>,
    next: middleware::Next,
) -> Result<Response, Response> {
    require_role(state, req, next, RequiredRole::Restore).await
}

#[expect(
    clippy::result_large_err,
    reason = "Axum middleware convention returns Result<Response, Response>; boxing the error side would obscure the handler contract for no runtime benefit."
)]
async fn require_cluster(
    State(state): State<AppState>,
    req: Request<Body>,
    next: middleware::Next,
) -> Result<Response, Response> {
    require_role(state, req, next, RequiredRole::Cluster).await
}

#[expect(
    clippy::result_large_err,
    reason = "Axum middleware convention returns Result<Response, Response>; boxing the error side would obscure the handler contract for no runtime benefit."
)]
async fn require_admin(
    State(state): State<AppState>,
    req: Request<Body>,
    next: middleware::Next,
) -> Result<Response, Response> {
    require_role(state, req, next, RequiredRole::Admin).await
}

#[expect(
    clippy::result_large_err,
    reason = "Axum middleware convention returns Result<Response, Response>; boxing the error side would obscure the handler contract for no runtime benefit."
)]
async fn require_role(
    state: AppState,
    req: Request<Body>,
    next: middleware::Next,
    required: RequiredRole,
) -> Result<Response, Response> {
    let route = matched_route_template(&req);
    let Some(header_value) = req.headers().get(header::AUTHORIZATION) else {
        audit_anonymous_event(
            "auth.failure",
            AuditOutcome::Denied,
            &route,
            "missing_bearer_token",
        );
        return Err(auth_error(StatusCode::UNAUTHORIZED, "missing bearer token"));
    };
    let Ok(header_value) = header_value.to_str() else {
        audit_anonymous_event(
            "auth.failure",
            AuditOutcome::Denied,
            &route,
            "invalid_authorization_header",
        );
        return Err(auth_error(
            StatusCode::UNAUTHORIZED,
            "invalid authorization header",
        ));
    };
    let Some(token) = crate::auth::extract_bearer(header_value) else {
        audit_anonymous_event(
            "auth.failure",
            AuditOutcome::Denied,
            &route,
            "invalid_authorization_scheme",
        );
        return Err(auth_error(
            StatusCode::UNAUTHORIZED,
            "authorization header must use Bearer token",
        ));
    };

    match crate::auth::verify_token(token, &state.jwt_secret) {
        Ok(claims) if required.allows(&claims.role) => {
            let mut req = req;
            req.extensions_mut().insert(claims);
            Ok(next.run(req).await)
        }
        Ok(claims) => {
            audit_claims_event(
                "authz.denied",
                AuditOutcome::Denied,
                &claims,
                &route,
                required.as_str(),
            );
            Err(auth_error(StatusCode::FORBIDDEN, "insufficient role"))
        }
        Err(_) => {
            audit_anonymous_event(
                "auth.failure",
                AuditOutcome::Denied,
                &route,
                "invalid_bearer_token",
            );
            Err(auth_error(StatusCode::UNAUTHORIZED, "invalid bearer token"))
        }
    }
}

fn auth_error(status: StatusCode, message: &str) -> Response {
    (status, ApiResponse::<()>::err(message)).into_response()
}

// ─── Handlers ───────────────────────────────────────────

static START_TIME: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();

async fn health_handler(State(state): State<AppState>) -> impl IntoResponse {
    let uptime = START_TIME
        .get_or_init(std::time::Instant::now)
        .elapsed()
        .as_secs();
    ApiResponse::ok(HealthStatus {
        status: "ok".into(),
        version: env!("CARGO_PKG_VERSION").into(),
        uptime_secs: uptime,
        sstable_count: state.db.sstable_count(),
    })
}

/// Local topology for the cluster and admin roles.
#[derive(Serialize)]
struct ClusterStatus {
    mode: &'static str,
    node_id: Option<u64>,
    leader_id: Option<u64>,
    term: u64,
    last_applied_index: u64,
    members: Vec<(u64, String)>,
    effective_voter_sets: Vec<std::collections::BTreeSet<u64>>,
}

impl ClusterStatus {
    fn from_metrics(
        node_id: Option<u64>,
        metrics: &openraft::RaftMetrics<u64, openraft::BasicNode>,
    ) -> Self {
        let membership = metrics.membership_config.membership();
        Self {
            mode: "raft-cluster",
            node_id,
            leader_id: metrics.current_leader,
            term: metrics.current_term,
            last_applied_index: metrics.last_applied.map_or(0, |l| l.index),
            members: membership
                .nodes()
                .map(|(id, node)| (*id, node.addr.clone()))
                .collect(),
            effective_voter_sets: membership.get_joint_config().clone(),
        }
    }
}

async fn cluster_status_handler(
    State(state): State<AppState>,
    Extension(claims): Extension<crate::auth::Claims>,
) -> impl IntoResponse {
    audit_claims_event(
        "cluster.status",
        AuditOutcome::Success,
        &claims,
        "/cluster/status",
        "topology_read",
    );
    let Some(gateway) = &state.cluster_gateway else {
        return (
            StatusCode::OK,
            ApiResponse::ok(ClusterStatus {
                mode: "single-node",
                node_id: None,
                leader_id: None,
                term: 0,
                last_applied_index: 0,
                members: Vec::new(),
                effective_voter_sets: Vec::new(),
            }),
        );
    };
    let metrics = gateway.metrics().borrow().clone();
    (
        StatusCode::OK,
        ApiResponse::ok(ClusterStatus::from_metrics(state.cluster_node_id, &metrics)),
    )
}

async fn no_store(mut response: Response) -> Response {
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

async fn serve_read<const QUORUM: bool>(
    db: &OmniKV,
    read: impl Future<Output = Response>,
) -> Response {
    if !QUORUM {
        return read.await;
    }
    let index = match db.cluster_gateway() {
        Some(gateway) => gateway.quorum_read_index().await,
        None => None,
    };
    if let Some(index) = index {
        let mut reply = read.await;
        reply
            .headers_mut()
            .insert("x-omnikv-read-index", index.into());
        reply
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            [(header::RETRY_AFTER, "1")],
            ApiResponse::<()>::err("quorum read unavailable"),
        )
            .into_response()
    }
}

async fn get_handler<const QUORUM: bool>(
    State(state): State<AppState>,
    Path(key): Path<String>,
) -> Response {
    serve_read::<QUORUM>(&state.db, get_response(&state.db, key)).await
}

async fn get_response(db: &Arc<OmniKV>, key: String) -> Response {
    match crate::point_read::lookup(db, &key).await {
        Ok(Some(val)) => (
            StatusCode::OK,
            ApiResponse::ok(KeyValue { key, value: val }),
        ),
        Ok(None) => (StatusCode::NOT_FOUND, ApiResponse::err("Key not found")),
        Err(crate::point_read::Error::Busy) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                [(header::RETRY_AFTER, "1")],
                ApiResponse::<KeyValue>::err("point read capacity exhausted, retry later"),
            )
                .into_response();
        }
        Err(crate::point_read::Error::Worker) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            ApiResponse::err("internal error"),
        ),
        Err(crate::point_read::Error::Storage(e)) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            ApiResponse::err(&sanitize_storage_err(&e)),
        ),
    }
    .into_response()
}

async fn set_handler(
    State(state): State<AppState>,
    Json(req): Json<SetRequest>,
) -> impl IntoResponse {
    let mut batch = WriteBatch::new();
    if let Some(ttl) = req.expiry {
        if let Err(e) = batch.set_with_ttl(&req.key, req.value, ttl) {
            return (
                http_status_for_storage_err(&e),
                ApiResponse::<WriteResult>::err(&sanitize_storage_err(&e)),
            );
        }
    } else if let Err(e) = batch.set(&req.key, req.value) {
        return (
            http_status_for_storage_err(&e),
            ApiResponse::<WriteResult>::err(&sanitize_storage_err(&e)),
        );
    }

    match state.db.commit_batch(&batch) {
        Ok(seq) => (StatusCode::CREATED, ApiResponse::ok(WriteResult { seq })),
        Err(e) => (
            http_status_for_storage_err(&e),
            ApiResponse::<WriteResult>::err(&sanitize_storage_err(&e)),
        ),
    }
}

async fn delete_handler(
    State(state): State<AppState>,
    Extension(claims): Extension<crate::auth::Claims>,
    Path(key): Path<String>,
) -> impl IntoResponse {
    let mut batch = WriteBatch::new();
    match batch.delete(&key) {
        Ok(_) => match state.db.commit_batch(&batch) {
            Ok(seq) => {
                audit_claims_event(
                    "data.delete",
                    AuditOutcome::Success,
                    &claims,
                    "/kv/:key",
                    "delete_committed",
                );
                (StatusCode::OK, ApiResponse::ok(WriteResult { seq }))
            }
            Err(e) => {
                audit_claims_event(
                    "data.delete",
                    AuditOutcome::Failure,
                    &claims,
                    "/kv/:key",
                    "delete_failed",
                );
                (
                    http_status_for_storage_err(&e),
                    ApiResponse::<WriteResult>::err(&sanitize_storage_err(&e)),
                )
            }
        },
        Err(e) => {
            audit_claims_event(
                "data.delete",
                AuditOutcome::Failure,
                &claims,
                "/kv/:key",
                "delete_rejected",
            );
            (
                http_status_for_storage_err(&e),
                ApiResponse::<WriteResult>::err(&sanitize_storage_err(&e)),
            )
        }
    }
}

fn build_write_batch(req: BatchRequest) -> Result<WriteBatch, (StatusCode, String)> {
    let mut batch = WriteBatch::new();
    for op in req.operations {
        if op.key.len() > omni_engine::MAX_KEY_SIZE {
            return Err((StatusCode::BAD_REQUEST, "KEY_TOO_LARGE".into()));
        }
        match op.op.as_str() {
            "set" => {
                let value = op
                    .value
                    .ok_or_else(|| (StatusCode::BAD_REQUEST, "MISSING_VALUE".into()))?;
                batch.set(&op.key, value)
            }
            "delete" => batch.delete(&op.key),
            _ => return Err((StatusCode::BAD_REQUEST, format!("Unknown op: {}", op.op))),
        }
        .map_err(|e| (http_status_for_storage_err(&e), sanitize_storage_err(&e)))?;
    }
    Ok(batch)
}

async fn batch_handler(
    State(state): State<AppState>,
    Extension(claims): Extension<crate::auth::Claims>,
    Json(req): Json<BatchRequest>,
) -> impl IntoResponse {
    let has_delete = req.operations.iter().any(|op| op.op == "delete");
    let batch = match build_write_batch(req) {
        Ok(batch) => batch,
        Err((status, message)) => {
            if has_delete {
                audit_claims_event(
                    "data.batch_delete",
                    AuditOutcome::Failure,
                    &claims,
                    "/batch",
                    "batch_with_delete_rejected",
                );
            }
            return (status, ApiResponse::<WriteResult>::err(&message));
        }
    };

    match state.db.commit_batch(&batch) {
        Ok(seq) => {
            if has_delete {
                audit_claims_event(
                    "data.batch_delete",
                    AuditOutcome::Success,
                    &claims,
                    "/batch",
                    "batch_with_delete_committed",
                );
            }
            (StatusCode::OK, ApiResponse::ok(WriteResult { seq }))
        }
        Err(e) => {
            if has_delete {
                audit_claims_event(
                    "data.batch_delete",
                    AuditOutcome::Failure,
                    &claims,
                    "/batch",
                    "batch_with_delete_failed",
                );
            }
            (
                http_status_for_storage_err(&e),
                ApiResponse::<WriteResult>::err(&sanitize_storage_err(&e)),
            )
        }
    }
}

fn scan_busy() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        [(header::RETRY_AFTER, "1")],
        ApiResponse::<Vec<KeyValue>>::err("scan capacity exhausted, retry later"),
    )
        .into_response()
}

async fn scan_handler<const QUORUM: bool>(
    State(state): State<AppState>,
    Query(q): Query<ScanQuery>,
    version: axum::http::Version,
    connection: Option<Extension<crate::https::ScanConnection>>,
) -> Response {
    let limit = match bounded_rest_scan_limit(q.limit) {
        Ok(limit) => limit,
        Err(msg) => {
            return (
                StatusCode::BAD_REQUEST,
                ApiResponse::<Vec<KeyValue>>::err(&msg),
            )
                .into_response();
        }
    };
    if QUORUM && limit > 0 && state.db.is_clustered() && !state.scans.preflight_rest() {
        return scan_busy();
    }
    serve_read::<QUORUM>(&state.db, async {
        if limit == 0 {
            return ApiResponse::ok(Vec::<KeyValue>::new()).into_response();
        }
        let Some(permit) = state.scans.try_rest() else {
            return scan_busy();
        };
        let db = state.db.clone();
        tokio::task::spawn_blocking(move || {
            encode_scan(
                &db,
                &q,
                limit,
                crate::MAX_SCAN_RESPONSE_BYTES,
                permit,
                connection.map(|Extension(c)| c),
                version,
            )
        })
        .await
        .unwrap_or_else(|err| {
            tracing::error!(%err, "REST scan worker failed");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                ApiResponse::<Vec<KeyValue>>::err("internal error"),
            )
                .into_response()
        })
    })
    .await
}

fn encode_scan(
    db: &Arc<OmniKV>,
    q: &ScanQuery,
    limit: usize,
    max_bytes: usize,
    mut permit: crate::scan_budget::ScanPermit,
    connection: Option<crate::https::ScanConnection>,
    version: axum::http::Version,
) -> Response {
    use std::io::Write;

    let start = q.start.as_deref().unwrap_or("");
    let suffix = br#"],"error":null}"#;
    let mut body = crate::ScanBody::new(max_bytes.saturating_sub(suffix.len()));
    let mut oversized = body.write_all(br#"{"success":true,"data":["#).is_err();
    let mut first = true;
    let result = db.try_visit_local_rows(
        start,
        q.end.as_deref(),
        limit,
        None,
        |bytes| permit.reserve_merge(bytes),
        |key, value| {
            oversized = oversized
                || (!first && body.write_all(b",").is_err())
                || serde_json::to_writer(&mut body, &KeyValue { key, value }).is_err();
            first = false;
            !oversized
        },
    );
    if matches!(result, Ok(false)) {
        return scan_busy();
    }
    if let Err(e) = result {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            ApiResponse::<Vec<KeyValue>>::err(&sanitize_storage_err(&e)),
        )
            .into_response();
    }
    if oversized {
        return (
            StatusCode::UNPROCESSABLE_ENTITY,
            ApiResponse::<Vec<KeyValue>>::err(
                "scan response too large, reduce the limit or narrow the range",
            ),
        )
            .into_response();
    }
    body.bytes.reserve_exact(suffix.len());
    body.bytes.extend_from_slice(suffix);
    let reply = if version == axum::http::Version::HTTP_2 {
        permit.http2_body(body.bytes)
    } else {
        axum::body::Body::from(permit.attach(body.bytes, connection))
    };
    ([(header::CONTENT_TYPE, "application/json")], reply).into_response()
}

fn bounded_rest_scan_limit(limit: Option<usize>) -> Result<usize, String> {
    match limit {
        Some(limit) if limit > MAX_REST_SCAN_LIMIT => Err(format!(
            "scan limit {limit} exceeds maximum of {MAX_REST_SCAN_LIMIT}"
        )),
        Some(limit) => Ok(limit),
        None => Ok(DEFAULT_REST_SCAN_LIMIT),
    }
}

async fn metrics_handler(State(state): State<AppState>) -> impl IntoResponse {
    let mut text = omni_engine::metrics_prometheus::render_metrics_for(&state.db);
    state.scans.append_metrics(&mut text);
    (
        StatusCode::OK,
        [(
            axum::http::header::CONTENT_TYPE,
            "text/plain; version=0.0.4",
        )],
        text,
    )
}

async fn backup_handler(
    State(state): State<AppState>,
    Extension(claims): Extension<crate::auth::Claims>,
) -> impl IntoResponse {
    let timestamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    let backup_dir = FsPath::new(&state.backup_dir);
    if let Err(error) = std::fs::create_dir_all(backup_dir) {
        audit_claims_event(
            "backup.created",
            AuditOutcome::Failure,
            &claims,
            "/admin/backup",
            "backup_directory_unavailable",
        );
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            ApiResponse::<String>::err(&sanitize_err(&error)),
        );
    }
    let backup_path = backup_dir.join(format!("backup_{timestamp}.tar.gz"));
    let backup_path = backup_path.to_string_lossy().into_owned();

    match omni_engine::backup::create_backup_with_wal(
        &state.db,
        &state.manifest_path,
        &state.wal_path,
        &backup_path,
    ) {
        Ok(_) => {
            let backup_name = FsPath::new(&backup_path)
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap_or_default()
                .to_string();
            audit_claims_event(
                "backup.created",
                AuditOutcome::Success,
                &claims,
                "/admin/backup",
                "backup_created",
            );
            (StatusCode::OK, ApiResponse::ok(backup_name))
        }
        Err(e) => {
            audit_claims_event(
                "backup.created",
                AuditOutcome::Failure,
                &claims,
                "/admin/backup",
                "backup_failed",
            );
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                ApiResponse::<String>::err(&sanitize_err(&e)),
            )
        }
    }
}

#[derive(Deserialize)]
pub struct RestoreRequest {
    /// Backup filename relative to the configured backup directory.
    pub backup_path: String,
    /// Restore directory relative to the database data directory.
    pub restore_dir: Option<String>,
}

fn resolve_safe_child(root: &FsPath, requested: &str, label: &str) -> Result<PathBuf, String> {
    let path = FsPath::new(requested);
    if path.as_os_str().is_empty()
        || path.is_absolute()
        || path.components().any(|component| {
            matches!(
                component,
                Component::CurDir
                    | Component::ParentDir
                    | Component::RootDir
                    | Component::Prefix(_)
            )
        })
    {
        return Err(format!("{label} must stay inside its configured root"));
    }

    let root = root
        .canonicalize()
        .map_err(|e| format!("cannot resolve configured {label} directory: {e}"))?;
    let candidate = root.join(path);

    // `candidate` may not exist yet (restore creates its destination), so
    // canonicalizing only the final path is insufficient: an existing
    // symlink in an intermediate component could otherwise escape `root`.
    let mut existing_parent = candidate.as_path();
    while !existing_parent.exists() {
        existing_parent = existing_parent
            .parent()
            .ok_or_else(|| format!("cannot resolve {label} inside its configured root"))?;
    }
    let canonical_parent = existing_parent
        .canonicalize()
        .map_err(|e| format!("cannot resolve {label} parent: {e}"))?;
    if !canonical_parent.starts_with(&root) {
        return Err(format!("{label} escapes its configured root"));
    }

    if candidate.exists() {
        let canonical = candidate
            .canonicalize()
            .map_err(|e| format!("cannot resolve {label}: {e}"))?;
        if !canonical.starts_with(&root) {
            return Err(format!("{label} escapes its configured root"));
        }
        Ok(canonical)
    } else {
        let suffix = candidate
            .strip_prefix(existing_parent)
            .map_err(|_| format!("cannot resolve {label} inside its configured root"))?;
        Ok(canonical_parent.join(suffix))
    }
}

#[allow(clippy::too_many_lines)]
async fn restore_handler(
    State(state): State<AppState>,
    Extension(claims): Extension<crate::auth::Claims>,
    Json(req): Json<RestoreRequest>,
) -> impl IntoResponse {
    let backup_root = FsPath::new(&state.backup_dir);
    let data_root = FsPath::new(&state.manifest_path)
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| FsPath::new("."));
    if !backup_root.is_dir() {
        audit_claims_event(
            "restore.started",
            AuditOutcome::Failure,
            &claims,
            "/admin/restore",
            "backup_directory_not_found",
        );
        return (
            StatusCode::NOT_FOUND,
            ApiResponse::<String>::err("backup not found"),
        );
    }
    let backup_path = match resolve_safe_child(backup_root, &req.backup_path, "backup path") {
        Ok(path) => path,
        Err(error) => {
            audit_claims_event(
                "restore.started",
                AuditOutcome::Denied,
                &claims,
                "/admin/restore",
                "unsafe_backup_path",
            );
            return (StatusCode::BAD_REQUEST, ApiResponse::<String>::err(&error));
        }
    };
    let restore_dir_name = req.restore_dir.as_deref().unwrap_or("restore").to_string();
    let restore_dir = match resolve_safe_child(data_root, &restore_dir_name, "restore directory") {
        Ok(path) => path,
        Err(error) => {
            audit_claims_event(
                "restore.started",
                AuditOutcome::Denied,
                &claims,
                "/admin/restore",
                "unsafe_restore_path",
            );
            return (StatusCode::BAD_REQUEST, ApiResponse::<String>::err(&error));
        }
    };

    if !backup_path.is_file() {
        audit_claims_event(
            "restore.started",
            AuditOutcome::Failure,
            &claims,
            "/admin/restore",
            "backup_not_found",
        );
        return (
            StatusCode::NOT_FOUND,
            ApiResponse::<String>::err("backup not found"),
        );
    }
    let active_restore = match ActiveRestoreGuard::acquire(&restore_dir) {
        Some(guard) => guard,
        None => {
            audit_claims_event(
                "restore.started",
                AuditOutcome::Denied,
                &claims,
                "/admin/restore",
                "restore_in_progress",
            );
            return (
                StatusCode::CONFLICT,
                ApiResponse::<String>::err("restore already in progress for target path"),
            );
        }
    };
    if let Some(parent) = restore_dir.parent()
        && !parent.as_os_str().is_empty()
        && let Err(e) = std::fs::create_dir_all(parent)
    {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            ApiResponse::<String>::err(&sanitize_err(&e)),
        );
    }
    match std::fs::create_dir(&restore_dir) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            audit_claims_event(
                "restore.started",
                AuditOutcome::Denied,
                &claims,
                "/admin/restore",
                "restore_target_exists",
            );
            return (
                StatusCode::CONFLICT,
                ApiResponse::<String>::err("restore directory already exists"),
            );
        }
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                ApiResponse::<String>::err(&sanitize_err(&e)),
            );
        }
    }

    let backup_path = backup_path.to_string_lossy().into_owned();
    let restore_dir = restore_dir.to_string_lossy().into_owned();
    let restore_dir_cleanup = restore_dir.clone();
    audit_claims_event(
        "restore.started",
        AuditOutcome::Success,
        &claims,
        "/admin/restore",
        "restore_accepted",
    );
    let audit_claims = claims.clone();
    let handle = tokio::spawn(async move {
        let _active_restore = active_restore;
        let result = tokio::task::spawn_blocking(move || {
            omni_engine::backup::restore_backup(&backup_path, &restore_dir)
        })
        .await;
        match &result {
            Ok(Ok(())) => audit_claims_event(
                "restore.completed",
                AuditOutcome::Success,
                &audit_claims,
                "/admin/restore",
                "restore_completed",
            ),
            Ok(Err(_)) => {
                let _ = std::fs::remove_dir_all(&restore_dir_cleanup);
                audit_claims_event(
                    "restore.completed",
                    AuditOutcome::Failure,
                    &audit_claims,
                    "/admin/restore",
                    "restore_failed",
                );
            }
            Err(_) => {
                let _ = std::fs::remove_dir_all(&restore_dir_cleanup);
                audit_claims_event(
                    "restore.completed",
                    AuditOutcome::Failure,
                    &audit_claims,
                    "/admin/restore",
                    "restore_task_panicked",
                );
            }
        }
        result
    });
    match handle.await {
        Ok(Ok(Ok(()))) => (StatusCode::OK, ApiResponse::ok(restore_dir_name)),
        Ok(Ok(Err(error))) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            ApiResponse::<String>::err(&sanitize_err(&error)),
        ),
        Ok(Err(join_error)) | Err(join_error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            ApiResponse::<String>::err(&format!("restore task failed: {join_error}")),
        ),
    }
}

struct ActiveRestoreGuard {
    path: std::path::PathBuf,
}

impl ActiveRestoreGuard {
    fn registry() -> &'static std::sync::Mutex<Vec<std::path::PathBuf>> {
        static ACTIVE: std::sync::OnceLock<std::sync::Mutex<Vec<std::path::PathBuf>>> =
            std::sync::OnceLock::new();
        ACTIVE.get_or_init(|| std::sync::Mutex::new(Vec::new()))
    }

    fn acquire(target: &std::path::Path) -> Option<Self> {
        let mut active = Self::registry()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if active
            .iter()
            .any(|existing| target.starts_with(existing) || existing.starts_with(target))
        {
            return None;
        }
        let path = target.to_path_buf();
        active.push(path.clone());
        drop(active);
        Some(Self { path })
    }
}

impl Drop for ActiveRestoreGuard {
    fn drop(&mut self) {
        let mut active = Self::registry()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        active.retain(|existing| existing != &self.path);
    }
}

async fn compact_handler(
    State(state): State<AppState>,
    Extension(claims): Extension<crate::auth::Claims>,
) -> impl IntoResponse {
    match state.db.compact_sstables() {
        Ok(()) => {
            audit_claims_event(
                "admin.compact",
                AuditOutcome::Success,
                &claims,
                "/admin/compact",
                "compaction_complete",
            );
            (
                StatusCode::OK,
                ApiResponse::ok("Compaction complete".to_string()),
            )
        }
        Err(e) => {
            audit_claims_event(
                "admin.compact",
                AuditOutcome::Failure,
                &claims,
                "/admin/compact",
                "compaction_failed",
            );
            (
                http_status_for_storage_err(&e),
                ApiResponse::<String>::err(&sanitize_storage_err(&e)),
            )
        }
    }
}

async fn token_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<TokenRequest>,
) -> impl IntoResponse {
    let Some(header_value) = headers.get("x-omni-admin-key") else {
        audit_anonymous_event(
            "auth.token.denied",
            AuditOutcome::Denied,
            "/auth/token",
            "missing_bootstrap_admin_key",
        );
        return (
            StatusCode::UNAUTHORIZED,
            ApiResponse::<String>::err("missing bootstrap admin key"),
        );
    };
    let Ok(provided_key) = header_value.to_str() else {
        audit_anonymous_event(
            "auth.token.denied",
            AuditOutcome::Denied,
            "/auth/token",
            "invalid_bootstrap_admin_key_header",
        );
        return (
            StatusCode::UNAUTHORIZED,
            ApiResponse::<String>::err("invalid bootstrap admin key"),
        );
    };
    if !crate::auth::validate_api_key(provided_key, &state.bootstrap_admin_key) {
        audit_anonymous_event(
            "auth.token.denied",
            AuditOutcome::Denied,
            "/auth/token",
            "invalid_bootstrap_admin_key",
        );
        return (
            StatusCode::UNAUTHORIZED,
            ApiResponse::<String>::err("invalid bootstrap admin key"),
        );
    }

    let role = req.role.as_deref().unwrap_or("read");
    if !is_valid_token_role(role) {
        audit_event(
            "auth.token.denied",
            AuditOutcome::Denied,
            &req.username,
            role,
            "/auth/token",
            "invalid_role",
        );
        return (
            StatusCode::BAD_REQUEST,
            ApiResponse::<String>::err(
                "role must be one of: read, write, backup, restore, cluster, admin",
            ),
        );
    }

    let ttl_seconds = req.ttl_seconds.unwrap_or(DEFAULT_TOKEN_TTL_SECS);
    if ttl_seconds == 0 || ttl_seconds > MAX_TOKEN_TTL_SECS {
        audit_event(
            "auth.token.denied",
            AuditOutcome::Denied,
            &req.username,
            role,
            "/auth/token",
            "invalid_ttl_seconds",
        );
        return (
            StatusCode::BAD_REQUEST,
            ApiResponse::<String>::err("ttl_seconds must be between 1 and 86400"),
        );
    }

    match crate::auth::generate_token(&req.username, role, &state.jwt_secret, ttl_seconds) {
        Ok(token) => {
            audit_event(
                "auth.token.created",
                AuditOutcome::Success,
                &req.username,
                role,
                "/auth/token",
                "token_created",
            );
            (StatusCode::OK, ApiResponse::ok(token))
        }
        Err(e) => {
            audit_event(
                "auth.token.failed",
                AuditOutcome::Failure,
                &req.username,
                role,
                "/auth/token",
                "token_generation_failed",
            );
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                ApiResponse::<String>::err(&e),
            )
        }
    }
}

#[cfg(test)]
mod tests {
    mod scan_tls;

    use super::*;
    use axum::body::Body;
    use axum::http::{Method, Request};
    use axum::response::Response;
    use serde_json::{Value, json};
    use tower::ServiceExt;

    fn test_router() -> (Router, tempfile::TempDir, String) {
        let (router, dir, secret, _) = test_router_with_db();
        (router, dir, secret)
    }

    fn test_router_with_db() -> (Router, tempfile::TempDir, String, Arc<OmniKV>) {
        test_router_with_budget(crate::ScanBudget::new(2))
    }

    fn test_router_with_budget(
        scans: crate::ScanBudget,
    ) -> (Router, tempfile::TempDir, String, Arc<OmniKV>) {
        let dir = tempfile::tempdir().expect("tempdir");
        let manifest = dir.path().join("manifest.json");
        let wal = dir.path().join("wal.bin");
        let db = OmniKV::open(
            manifest.to_str().expect("manifest path"),
            wal.to_str().expect("wal path"),
        )
        .expect("open db");
        let jwt_secret = "0123456789abcdef0123456789abcdef".to_string();
        let bootstrap_admin_key = "bootstrap-admin-key-0123456789abcdef".to_string();
        let router = build_router(AppState {
            scans,
            db: Arc::clone(&db),
            jwt_secret: jwt_secret.clone(),
            bootstrap_admin_key,
            manifest_path: manifest.to_string_lossy().to_string(),
            wal_path: wal.to_string_lossy().to_string(),
            backup_dir: dir.path().join("backups").to_string_lossy().to_string(),
            rate_limiter: Arc::new(RateLimiter::new(1000.0, 100, 10_000)),
            cluster_gateway: None,
            cluster_node_id: None,
            cluster_address: None,
            read_lag_entries: 0,
        });
        (router, dir, jwt_secret, db)
    }

    async fn response_json(response: Response) -> Value {
        let bytes = axum::body::to_bytes(response.into_body(), MAX_REST_BODY_BYTES)
            .await
            .expect("response body bytes");
        serde_json::from_slice(&bytes).expect("json response body")
    }

    #[test]
    fn rest_contract_cluster_status_distinguishes_joint_votes_from_learners() {
        use std::collections::BTreeSet;

        let status = |sets| {
            let mut metrics = openraft::RaftMetrics::new_initial(1);
            let membership = openraft::Membership::new(sets, BTreeSet::from([4, 5]));
            metrics.membership_config = Arc::new(openraft::StoredMembership::new(None, membership));
            serde_json::to_value(ClusterStatus::from_metrics(Some(1), &metrics)).unwrap()
        };
        let voters = BTreeSet::from([1, 2, 3]);
        let stable = status(vec![voters.clone()]);
        let joint = status(vec![voters, BTreeSet::from([1, 2, 4])]);
        assert_eq!(stable["members"], joint["members"]);
        assert_eq!(stable["members"].as_array().unwrap().len(), 5);
        assert_eq!(stable["effective_voter_sets"], json!([[1, 2, 3]]));
        assert_eq!(joint["effective_voter_sets"], json!([[1, 2, 3], [1, 2, 4]]));
    }

    #[tokio::test]
    async fn rest_contract_readiness_separates_read_and_write_pressure() {
        let (router, _dir, secret, db) = test_router_with_db();
        let probe = |path: &'static str, role: Option<&'static str>| {
            let mut request = Request::get(path);
            if let Some(role) = role {
                let token = crate::auth::generate_token("operator", role, &secret, 60).unwrap();
                request = request.header(header::AUTHORIZATION, format!("Bearer {token}"));
            }
            let app = router.clone();
            async move {
                let response = app
                    .oneshot(request.body(Body::empty()).unwrap())
                    .await
                    .unwrap();
                let code = response.status();
                let data = response_json(response).await["data"].take();
                (code, data)
            }
        };
        let (status, initial) = probe("/ready", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(initial["checks"]["sequence_advancing"], false);
        assert_eq!(
            probe("/ready/write", None).await.0,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            probe("/ready/write", Some("read")).await.0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            probe("/ready/write", Some("cluster")).await.0,
            StatusCode::OK
        );

        let mut policy = db.compaction_policy().unwrap();
        policy.l0_compaction_trigger = 1;
        policy.l0_write_stall_threshold = 2;
        db.set_compaction_policy(policy).unwrap();
        for key in ["first", "second"] {
            let mut batch = WriteBatch::new();
            batch.set(key, "value".into()).unwrap();
            db.commit_batch(&batch).unwrap();
            db.compact_sstables().unwrap();
        }
        let (status, pressure) = probe("/ready", None).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(pressure["reason"], "write_stall");
        assert_eq!(pressure["checks"]["sequence_advancing"], true);
        assert_eq!(pressure["checks"]["sstable_count"], 2);
        assert_eq!(pressure["checks"]["compaction_backlog"], 2);
        assert_eq!(
            probe("/ready/write", Some("admin")).await.0,
            StatusCode::SERVICE_UNAVAILABLE
        );
        let (status, read) = probe("/ready/read", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(read["checks"]["sequence_advancing"], false);
        db.compact_l0_to_l1().unwrap();
        assert_eq!(
            probe("/ready/write", Some("cluster")).await.0,
            StatusCode::OK
        );
        assert_eq!(probe("/ready", None).await.0, StatusCode::OK);
    }

    #[tokio::test]
    async fn rest_contract_quorum_routes_require_read_access_and_raft() {
        let (router, _dir, secret) = test_router();
        for path in ["/quorum/kv/k", "/quorum/scan?start=k&limit=0"] {
            for (role, status) in [
                (None, StatusCode::UNAUTHORIZED),
                (Some("backup"), StatusCode::FORBIDDEN),
                (Some("read"), StatusCode::SERVICE_UNAVAILABLE),
            ] {
                let mut request = Request::get(path);
                if let Some(role) = role {
                    let token = crate::auth::generate_token("test", role, &secret, 60).unwrap();
                    request = request.header(header::AUTHORIZATION, format!("Bearer {token}"));
                }
                let response = router
                    .clone()
                    .oneshot(request.body(Body::empty()).unwrap())
                    .await
                    .unwrap();
                assert_eq!(response.status(), status);
                assert!(!response.headers().contains_key("x-omnikv-read-index"));
            }
        }
    }

    #[tokio::test]
    async fn rest_contract_quorum_scans_validate_before_confirmation() {
        let scans = crate::ScanBudget::new(1);
        let (router, _dir, secret, _db) = test_router_with_budget(scans.clone());
        let reader = crate::auth::generate_token("user", "read", &secret, 60).unwrap();
        let denied = crate::auth::generate_token("user", "backup", &secret, 60).unwrap();
        let held = scans.try_tcp().unwrap();
        for path in ["/quorum/scan?limit=10001", "/quorum/scan?limit=oops"] {
            assert_eq!(
                budget_get(&router, &denied, path).await.status(),
                StatusCode::FORBIDDEN
            );
            let response = budget_get(&router, &reader, path).await;
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
            assert!(!response.headers().contains_key("x-omnikv-read-index"));
        }
        let unavailable = budget_get(&router, &reader, "/quorum/scan").await;
        assert_eq!(unavailable.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(unavailable.headers()[header::RETRY_AFTER], "1");
        assert_eq!(unavailable.headers()[header::CACHE_CONTROL], "no-store");
        assert!(!unavailable.headers().contains_key("x-omnikv-read-index"));
        assert_eq!(
            response_json(unavailable).await["error"],
            "quorum read unavailable"
        );
        let empty = budget_get(&router, &reader, "/quorum/scan?limit=0").await;
        assert_eq!(
            response_json(empty).await["error"],
            "quorum read unavailable"
        );
        drop(held);
        let retry = budget_get(&router, &reader, "/quorum/scan").await;
        assert_eq!(
            response_json(retry).await["error"],
            "quorum read unavailable"
        );
        assert_eq!(scans.in_flight(), 0);
    }

    #[tokio::test]
    async fn rest_contract_single_node_cluster_status_has_no_voter_sets() {
        let (router, _dir, secret) = test_router();
        for role in ["cluster", "admin"] {
            let token = crate::auth::generate_token("operator", role, &secret, 60).unwrap();
            let response = router
                .clone()
                .oneshot(
                    Request::get("/cluster/status")
                        .header(header::AUTHORIZATION, format!("Bearer {token}"))
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let data = &response_json(response).await["data"];
            assert_eq!(data["mode"], "single-node");
            assert_eq!(data["effective_voter_sets"], json!([]));
        }
    }

    #[tokio::test]
    async fn admin_metrics_scrape_includes_live_compaction_backlog() {
        let (router, _dir, secret) = test_router();
        let token = crate::auth::generate_token("operator", "admin", &secret, 60).unwrap();
        let response = router
            .oneshot(
                Request::get("/metrics")
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), MAX_REST_BODY_BYTES)
            .await
            .unwrap();
        let body = std::str::from_utf8(&bytes).unwrap();
        assert!(body.contains("omnikv_compaction_backlog_bytes "));
    }

    #[tokio::test]
    async fn rest_contract_health_envelope_is_stable() {
        let (router, _dir, _secret) = test_router();
        let response = router
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/health")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        let body = response_json(response).await;
        assert_eq!(body["success"], true);
        assert_eq!(body["error"], Value::Null);
        assert_eq!(body["data"]["status"], "ok");
        assert_eq!(body["data"]["version"], env!("CARGO_PKG_VERSION"));
        assert!(
            body["data"]["uptime_secs"].is_u64(),
            "health uptime must remain a numeric field"
        );
        assert!(
            body["data"]["sstable_count"].is_u64(),
            "health sstable_count must remain a numeric field"
        );
    }

    #[tokio::test]
    async fn rest_contract_write_then_read_envelopes_are_stable() {
        let (router, _dir, secret) = test_router();
        let write_token =
            crate::auth::generate_token("writer", "write", &secret, 60).expect("write token");
        let read_token =
            crate::auth::generate_token("reader", "read", &secret, 60).expect("read token");

        let write_response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/kv")
                    .header(header::AUTHORIZATION, format!("Bearer {write_token}"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({"key":"contract-key","value":"contract-value"}).to_string(),
                    ))
                    .expect("request"),
            )
            .await
            .expect("write response");

        assert_eq!(write_response.status(), StatusCode::CREATED);
        let write_body = response_json(write_response).await;
        assert_eq!(write_body["success"], true);
        assert_eq!(write_body["error"], Value::Null);
        assert!(
            write_body["data"]["seq"].as_u64().unwrap_or_default() > 0,
            "write contract must expose a positive sequence number"
        );

        let read_response = router
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/kv/contract-key")
                    .header(header::AUTHORIZATION, format!("Bearer {read_token}"))
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("read response");

        assert_eq!(read_response.status(), StatusCode::OK);
        let read_body = response_json(read_response).await;
        assert_eq!(
            read_body,
            json!({
                "success": true,
                "data": {
                    "key": "contract-key",
                    "value": "contract-value"
                },
                "error": null
            })
        );
    }

    #[tokio::test]
    async fn rest_contract_delete_decodes_the_key_once() {
        let (router, _dir, secret, db) = test_router_with_db();
        let token = crate::auth::generate_token("writer", "write", &secret, 60).unwrap();
        let mut batch = WriteBatch::new();
        let key = "account?old#1/%2F";
        batch.set("account", "keep".into()).unwrap();
        batch.set(key, "remove".into()).unwrap();
        db.commit_batch(&batch).unwrap();
        let response = router
            .oneshot(
                Request::delete("/kv/account%3Fold%231%2F%252F")
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let seq = response_json(response).await["data"]["seq"]
            .as_u64()
            .unwrap();
        assert_eq!(db.find(key, seq).unwrap(), None);
        assert_eq!(db.find("account", seq).unwrap().as_deref(), Some("keep"));
    }

    #[tokio::test]
    async fn rest_contract_batch_validates_every_operation_before_commit() {
        let (router, _dir, secret, db) = test_router_with_db();
        let token = crate::auth::generate_token("writer", "write", &secret, 60).unwrap();
        let post = |operations: Vec<Value>| {
            router.clone().oneshot(
                Request::post("/batch")
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(json!({ "operations": operations }).to_string()))
                    .unwrap(),
            )
        };
        let seed = post(vec![json!({"op":"set","key":"keep","value":"original"})])
            .await
            .unwrap();
        assert_eq!(seed.status(), StatusCode::OK);
        let seq = response_json(seed).await["data"]["seq"].as_u64().unwrap();
        let next_seq = db.get_seq();
        let delete = json!({"op":"delete","key":"keep"});
        let set = json!({"op":"set","key":"new","value":""});
        let long = "k".repeat(omni_engine::MAX_KEY_SIZE + 1);
        for (invalid, error) in [
            (json!({"op":"set","key":"bad"}), "MISSING_VALUE"),
            (
                json!({"op":"set","key":"bad","value":null}),
                "MISSING_VALUE",
            ),
            (json!({"op":"set","key":long,"value":"v"}), "KEY_TOO_LARGE"),
            (json!({"op":"delete","key":long}), "KEY_TOO_LARGE"),
            (json!({"op":"invalid","key":"bad"}), "Unknown op: invalid"),
        ] {
            let response = post(vec![delete.clone(), invalid, set.clone()])
                .await
                .unwrap();
            assert_eq!(
                db.find("keep", db.get_seq()).unwrap().as_deref(),
                Some("original")
            );
            assert_eq!(db.find("new", db.get_seq()).unwrap(), None);
            assert_eq!(db.get_seq(), next_seq);
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            assert_eq!(
                response_json(response).await,
                json!({"success":false,"data":null,"error":error})
            );
        }

        for last in [set.clone(), delete.clone()] {
            let mut ops = vec![json!({"op":"set","key":"x","value":"y"}); WriteBatch::MAX_OPS];
            ops.push(last);
            let response = post(ops).await.unwrap();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            assert_eq!(response_json(response).await["error"], "BATCH_TOO_LARGE");
            assert_eq!(db.get_seq(), next_seq);
            assert_eq!(db.find("x", next_seq).unwrap(), None);
        }

        let response = post(vec![delete, set]).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let committed = response_json(response).await["data"]["seq"]
            .as_u64()
            .unwrap();
        assert!(committed > seq);
        assert_eq!(db.find("keep", committed).unwrap(), None);
        assert_eq!(db.find("new", committed).unwrap().as_deref(), Some(""));
    }

    #[tokio::test]
    async fn rest_contract_missing_bearer_token_error_is_stable() {
        let (router, _dir, _secret) = test_router();
        let response = router
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/kv")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(json!({"key":"a","value":"b"}).to_string()))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            response_json(response).await,
            json!({
                "success": false,
                "data": null,
                "error": "missing bearer token"
            })
        );
    }

    #[tokio::test]
    async fn rest_contract_scan_limits_visible_rows_and_includes_both_bounds() {
        let (router, _dir, secret, db) = test_router_with_db();
        let token = crate::auth::generate_token("reader", "read", &secret, 60).unwrap();
        let mut batch = WriteBatch::new();
        for key in ["a", "b c", "d", "\u{10ffff}tail"] {
            batch.set(key, key.into()).unwrap();
        }
        db.commit_batch(&batch).unwrap();
        for (query, expected) in [
            ("start=b%20c&end=d&limit=0", vec![]),
            ("start=b%20c&end=d&limit=1", vec!["b c"]),
            ("start=b%20c&end=d", vec!["b c", "d"]),
            ("start=d&limit=10000", vec!["d", "\u{10ffff}tail"]),
        ] {
            let response = router
                .clone()
                .oneshot(
                    Request::get(format!("/scan?{query}"))
                        .header(header::AUTHORIZATION, format!("Bearer {token}"))
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let rows: Vec<_> = expected
                .into_iter()
                .map(|key| json!({"key": key, "value": key}))
                .collect();
            assert_eq!(
                response_json(response).await,
                json!({"success": true, "data": rows, "error": null}),
                "{query}"
            );
        }
    }

    async fn budget_get(router: &Router, token: &str, uri: &str) -> Response {
        router
            .clone()
            .oneshot(
                Request::get(uri)
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn rest_contract_scan_capacity_survives_a_hundred_simultaneous_requests() {
        let scans = crate::ScanBudget::new(4);
        let (router, _dir, secret, db) = test_router_with_budget(scans.clone());
        let token = crate::auth::generate_token("tester", "admin", &secret, 120).unwrap();
        let mut batch = WriteBatch::new();
        batch.set("a", "ok".into()).unwrap();
        db.commit_batch(&batch).unwrap();

        let start = Arc::new(tokio::sync::Barrier::new(100));
        let mut clients = tokio::task::JoinSet::new();
        for _ in 0..100 {
            let (router, token, start) = (router.clone(), token.clone(), start.clone());
            clients.spawn(async move {
                start.wait().await;
                budget_get(&router, &token, "/scan").await
            });
        }
        let mut pages = Vec::new();
        while let Some(reply) = clients.join_next().await {
            let reply = reply.unwrap();
            if reply.status() == StatusCode::OK {
                pages.push(reply);
            } else {
                assert_eq!(reply.status(), StatusCode::SERVICE_UNAVAILABLE);
                assert_eq!(reply.headers()[header::RETRY_AFTER], "1");
                let error = response_json(reply).await;
                assert_eq!(error["success"], false);
                assert!(error["data"].is_null());
            }
        }
        assert_eq!(pages.len(), 4);
        assert!(scans.try_tcp().is_none());
        let metrics = budget_get(&router, &token, "/metrics").await;
        let bytes = axum::body::to_bytes(metrics.into_body(), MAX_REST_BODY_BYTES)
            .await
            .unwrap();
        let text = std::str::from_utf8(&bytes).unwrap();
        for expected in [
            "omnikv_scan_slots 4",
            "omnikv_scan_in_flight 4",
            "omnikv_scan_memory_limit_bytes 402653184",
            "omnikv_scan_reserved_bytes 4194304",
            r#"omnikv_scan_rejections_total{protocol="rest"} 96"#,
            r#"omnikv_scan_rejections_total{protocol="tcp"} 1"#,
        ] {
            assert!(text.lines().any(|line| line == expected), "{expected}");
        }
        let bytes = axum::body::to_bytes(pages.pop().unwrap().into_body(), 1024)
            .await
            .unwrap();
        let slice = bytes.slice(1..);
        drop(bytes);
        assert!(scans.try_tcp().is_none());
        drop(slice);
        assert!(scans.try_tcp().is_some());
        drop(pages);
        assert_eq!(scans.in_flight(), 0);
    }

    fn scan_response(db: &Arc<OmniKV>, q: &ScanQuery, max_bytes: usize) -> Response {
        let permit = crate::ScanBudget::new(1).try_rest().unwrap();
        encode_scan(
            db,
            q,
            bounded_rest_scan_limit(q.limit).unwrap(),
            max_bytes,
            permit,
            None,
            axum::http::Version::HTTP_11,
        )
    }

    #[tokio::test]
    async fn rest_contract_scan_budget_counts_the_encoded_envelope() {
        let (_router, _dir, _secret, db) = test_router_with_db();
        let mut batch = WriteBatch::new();
        let mut rows = Vec::new();
        for (k, v) in [("a\"", "é\n"), ("b", "\\\0")] {
            batch.set(k, v.into()).unwrap();
            rows.push(KeyValue {
                key: k.into(),
                value: v.into(),
            });
        }
        db.commit_batch(&batch).unwrap();
        let mut query = ScanQuery {
            start: None,
            end: None,
            limit: None,
        };
        for count in 0..=2 {
            query.limit = Some(count);
            let expected = serde_json::to_vec(&ApiResponse::ok(&rows[..count]).0).unwrap();
            let response = scan_response(&db, &query, expected.len());
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
            let body = axum::body::to_bytes(response.into_body(), expected.len())
                .await
                .unwrap();
            assert_eq!(body.as_ref(), expected);

            let response = scan_response(&db, &query, expected.len() - 1);
            assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
            let body = response_json(response).await;
            assert_eq!(body["success"], false);
            assert!(body["data"].is_null());
        }
    }

    #[tokio::test]
    async fn rest_contract_scan_stops_on_overflow_before_reading_a_bad_tail() {
        let scans = crate::ScanBudget::new(1);
        let (router, _dir, secret, db) = test_router_with_budget(scans.clone());
        let mut batch = WriteBatch::new();
        batch.set("a", "\0".repeat(100)).unwrap();
        db.commit_batch(&batch).unwrap();
        db.try_insert_replica_record(b"b".to_vec(), db.get_seq(), u64::MAX / 2, 1, 0, 0)
            .unwrap();
        let query = ScanQuery {
            start: None,
            end: None,
            limit: None,
        };
        let response = scan_response(&db, &query, 256);
        assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
        assert!(response_json(response).await["data"].is_null());
        let token = crate::auth::generate_token("tester", "read", &secret, 120).unwrap();
        let failure = budget_get(&router, &token, "/scan").await;
        assert_eq!(failure.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(scans.in_flight(), 0);
        let next = db.commit_batch(&batch).unwrap();
        assert_eq!(db.min_active_snapshot(), next);
    }

    #[tokio::test]
    async fn rest_contract_scan_stops_before_unrequested_values() {
        let (router, _dir, secret, db) = test_router_with_db();
        let token = crate::auth::generate_token("reader", "read", &secret, 60).unwrap();
        let mut batch = WriteBatch::new();
        batch.set("a", "first".into()).unwrap();
        db.commit_batch(&batch).unwrap();
        db.try_insert_replica_record(b"b".to_vec(), db.get_seq(), u64::MAX / 2, 1, 0, 0)
            .unwrap();
        for (limit, status) in [(1, StatusCode::OK), (2, StatusCode::INTERNAL_SERVER_ERROR)] {
            let response = router
                .clone()
                .oneshot(
                    Request::get(format!("/scan?start=a&end=b&limit={limit}"))
                        .header(header::AUTHORIZATION, format!("Bearer {token}"))
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), status);
            let body = response_json(response).await;
            if limit == 1 {
                assert_eq!(body["data"], json!([{"key": "a", "value": "first"}]));
            } else {
                assert!(body["data"].is_null());
            }
        }
        let next = db.commit_batch(&batch).unwrap();
        assert_eq!(db.min_active_snapshot(), next);
    }

    #[tokio::test]
    async fn rest_contract_scan_limit_error_is_stable() {
        let (router, _dir, secret) = test_router();
        let token = crate::auth::generate_token("reader", "read", &secret, 60).expect("read token");
        let oversized = MAX_REST_SCAN_LIMIT + 1;

        let response = router
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri(format!("/scan?limit={oversized}"))
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            response_json(response).await,
            json!({
                "success": false,
                "data": null,
                "error": "scan limit 10001 exceeds maximum of 10000"
            })
        );
    }

    #[tokio::test]
    async fn rest_contract_admin_endpoint_auth_error_is_stable() {
        let (router, _dir, _secret) = test_router();
        let response = router
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/admin/compact")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            response_json(response).await,
            json!({
                "success": false,
                "data": null,
                "error": "missing bearer token"
            })
        );
    }

    #[tokio::test]
    async fn unauthenticated_write_is_rejected() {
        let (router, _dir, _secret) = test_router();
        let response = router
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/kv")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(json!({"key":"a","value":"b"}).to_string()))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn read_token_cannot_write() {
        let (router, _dir, secret) = test_router();
        let token = crate::auth::generate_token("reader", "read", &secret, 60).expect("read token");
        let response = router
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/kv")
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(json!({"key":"a","value":"b"}).to_string()))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn write_token_can_write() {
        let (router, _dir, secret) = test_router();
        let token =
            crate::auth::generate_token("writer", "write", &secret, 60).expect("write token");
        let response = router
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/kv")
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(json!({"key":"a","value":"b"}).to_string()))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::CREATED);
    }

    #[tokio::test]
    async fn backup_token_can_create_backup_but_cannot_compact() {
        let (router, dir, secret) = test_router();
        let token =
            crate::auth::generate_token("backup-bot", "backup", &secret, 60).expect("backup token");

        let backup_response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/admin/backup")
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("backup response");

        assert_eq!(backup_response.status(), StatusCode::OK);
        let body = response_json(backup_response).await;
        let backup_name = body["data"].as_str().expect("backup name in response");
        assert!(backup_name.starts_with("backup_"));
        assert!(backup_name.ends_with(".tar.gz"));
        let backup_path = dir.path().join("backups").join(backup_name);
        assert!(backup_path.exists());
        let _ = std::fs::remove_file(backup_path);

        let compact_response = router
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/admin/compact")
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("compact response");

        assert_eq!(compact_response.status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn restore_token_can_restore_but_cannot_create_backup() {
        let (router, dir, secret) = test_router();
        let backup_token =
            crate::auth::generate_token("backup-bot", "backup", &secret, 60).expect("backup token");
        let restore_token = crate::auth::generate_token("restore-bot", "restore", &secret, 60)
            .expect("restore token");

        let backup_response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/admin/backup")
                    .header(header::AUTHORIZATION, format!("Bearer {backup_token}"))
                    .body(Body::empty())
                    .expect("backup request"),
            )
            .await
            .expect("backup response");
        assert_eq!(backup_response.status(), StatusCode::OK);
        let backup_name = response_json(backup_response).await["data"]
            .as_str()
            .expect("backup name")
            .to_string();

        let restore_response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/admin/restore")
                    .header(header::AUTHORIZATION, format!("Bearer {restore_token}"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({
                            "backup_path": backup_name.clone(),
                            "restore_dir": "restored"
                        })
                        .to_string(),
                    ))
                    .expect("restore request"),
            )
            .await
            .expect("restore response");
        assert_eq!(restore_response.status(), StatusCode::OK);
        assert_eq!(response_json(restore_response).await["data"], "restored");
        assert!(dir.path().join("restored/manifest.json").exists());

        let restore_again = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/admin/restore")
                    .header(header::AUTHORIZATION, format!("Bearer {restore_token}"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({
                            "backup_path": backup_name,
                            "restore_dir": "restored"
                        })
                        .to_string(),
                    ))
                    .expect("restore request"),
            )
            .await
            .expect("restore response");
        assert_eq!(restore_again.status(), StatusCode::CONFLICT);

        let backup_denied = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/admin/backup")
                    .header(header::AUTHORIZATION, format!("Bearer {restore_token}"))
                    .body(Body::empty())
                    .expect("backup request"),
            )
            .await
            .expect("backup response");
        assert_eq!(backup_denied.status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn restore_rejects_paths_outside_configured_roots() {
        let (router, dir, secret) = test_router();
        std::fs::create_dir_all(dir.path().join("backups")).expect("backup directory");
        let restore_token = crate::auth::generate_token("restore-bot", "restore", &secret, 60)
            .expect("restore token");
        let response = router
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/admin/restore")
                    .header(header::AUTHORIZATION, format!("Bearer {restore_token}"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({
                            "backup_path": "../outside.tar.gz",
                            "restore_dir": "restored"
                        })
                        .to_string(),
                    ))
                    .expect("restore request"),
            )
            .await
            .expect("restore response");

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            response_json(response).await["error"],
            "backup path must stay inside its configured root"
        );
    }

    #[tokio::test]
    async fn restore_reports_missing_backup_without_exposing_a_path() {
        let (router, _dir, secret) = test_router();
        let restore_token = crate::auth::generate_token("restore-bot", "restore", &secret, 60)
            .expect("restore token");
        let response = router
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/admin/restore")
                    .header(header::AUTHORIZATION, format!("Bearer {restore_token}"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({
                            "backup_path": "missing.tar.gz",
                            "restore_dir": "restored"
                        })
                        .to_string(),
                    ))
                    .expect("restore request"),
            )
            .await
            .expect("restore response");

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        assert_eq!(response_json(response).await["error"], "backup not found");
    }

    #[tokio::test]
    async fn write_token_cannot_create_backup() {
        let (router, _dir, secret) = test_router();
        let token =
            crate::auth::generate_token("writer", "write", &secret, 60).expect("write token");

        let response = router
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/admin/backup")
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn token_endpoint_requires_bootstrap_key() {
        let (router, _dir, _secret) = test_router();
        let response = router
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/auth/token")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({"username":"admin","role":"admin"}).to_string(),
                    ))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn token_endpoint_mints_scoped_token_with_bounded_ttl() {
        let (router, _dir, secret) = test_router();
        let response = router
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/auth/token")
                    .header("x-omni-admin-key", "bootstrap-admin-key-0123456789abcdef")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({
                            "username": "backup-bot",
                            "role": "backup",
                            "ttl_seconds": 300
                        })
                        .to_string(),
                    ))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        let body = response_json(response).await;
        let token = body["data"].as_str().expect("token in response");
        let claims = crate::auth::verify_token(token, &secret).expect("valid token");
        assert_eq!(claims.sub, "backup-bot");
        assert_eq!(claims.role, "backup");
        assert!(claims.exp > claims.iat);
        assert!(claims.exp - claims.iat <= 300);
    }

    #[tokio::test]
    async fn token_endpoint_rejects_ttl_above_security_cap() {
        let (router, _dir, _secret) = test_router();
        let response = router
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/auth/token")
                    .header("x-omni-admin-key", "bootstrap-admin-key-0123456789abcdef")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({
                            "username": "admin",
                            "role": "admin",
                            "ttl_seconds": MAX_TOKEN_TTL_SECS + 1
                        })
                        .to_string(),
                    ))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            response_json(response).await,
            json!({
                "success": false,
                "data": null,
                "error": "ttl_seconds must be between 1 and 86400"
            })
        );
    }

    #[tokio::test]
    async fn rest_body_limit_rejects_oversized_json_payloads() {
        let (router, _dir, secret) = test_router();
        let token =
            crate::auth::generate_token("writer", "write", &secret, 60).expect("write token");
        let oversized_value = "x".repeat(MAX_REST_BODY_BYTES + 1);

        let response = router
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/kv")
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({"key":"oversized","value": oversized_value}).to_string(),
                    ))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[tokio::test]
    async fn scan_rejects_limits_above_rest_cap() {
        let (router, _dir, secret) = test_router();
        let token = crate::auth::generate_token("reader", "read", &secret, 60).expect("read token");
        let oversized = MAX_REST_SCAN_LIMIT + 1;

        let response = router
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri(format!("/scan?limit={oversized}"))
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn rest_rate_limiter_rejects_abusive_authenticated_client() {
        let dir = tempfile::tempdir().expect("tempdir");
        let manifest = dir.path().join("manifest.json");
        let wal = dir.path().join("wal.bin");
        let db = OmniKV::open(
            manifest.to_str().expect("manifest path"),
            wal.to_str().expect("wal path"),
        )
        .expect("open db");
        let jwt_secret = "0123456789abcdef0123456789abcdef".to_string();
        let router = build_router(AppState {
            scans: crate::ScanBudget::new(1),
            db,
            jwt_secret: jwt_secret.clone(),
            bootstrap_admin_key: "bootstrap-admin-key-0123456789abcdef".to_string(),
            manifest_path: manifest.to_string_lossy().to_string(),
            wal_path: wal.to_string_lossy().to_string(),
            backup_dir: dir.path().join("backups").to_string_lossy().to_string(),
            rate_limiter: Arc::new(RateLimiter::new(0.01, 1, 10)),
            cluster_gateway: None,
            cluster_node_id: None,
            cluster_address: None,
            read_lag_entries: 0,
        });
        let token =
            crate::auth::generate_token("reader", "read", &jwt_secret, 60).expect("read token");

        let first = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/kv/missing")
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("first response");
        assert_ne!(first.status(), StatusCode::TOO_MANY_REQUESTS);

        let second = router
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/kv/missing")
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("second response");
        assert_eq!(second.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(second.headers().contains_key(header::RETRY_AFTER));
    }

    #[test]
    fn sanitize_exposes_leader_redirect_but_hides_internals() {
        // A follower write is the common clustered failure, and the client
        // can act on it: it needs the leader's id. That is safe to expose.
        let msg = sanitize_storage_err(&OmniError::NotLeader { leader_id: Some(3) });
        assert_eq!(msg, "NOT_LEADER the leader is node 3");
        assert_eq!(
            http_status_for_storage_err(&OmniError::NotLeader { leader_id: Some(3) }),
            StatusCode::SERVICE_UNAVAILABLE
        );
        // No leader yet (election in flight): still a redirect-class error.
        assert!(
            sanitize_storage_err(&OmniError::NotLeader { leader_id: None }).contains("NOT_LEADER")
        );
        assert_eq!(
            http_status_for_storage_err(&OmniError::NotLeader { leader_id: None }),
            StatusCode::SERVICE_UNAVAILABLE
        );

        // Everything else stays opaque: paths and lock names never reach a
        // client.
        let internal = sanitize_storage_err(&OmniError::DatabaseAlreadyOpen {
            lock_path: "/var/lib/omnikv/.lock".into(),
        });
        assert_eq!(internal, "STORAGE_ERROR");
        assert!(!internal.contains("/var/lib"));
    }
}
