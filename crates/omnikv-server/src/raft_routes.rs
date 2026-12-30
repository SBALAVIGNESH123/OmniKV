//! Raft RPC HTTP Handlers
//!
//! These routes handle the Raft consensus protocol RPCs:
//! - POST /raft/append  — AppendEntries RPC
//! - POST /raft/vote    — RequestVote RPC
//! - POST /raft/read-index/v1 — quorum confirmation for a voting peer
//! - POST /raft/snapshot — InstallSnapshot RPC
//! - POST /raft/snapshot/v1 — raw continuation chunks
//!
//! Each handler deserializes the request, forwards it to the local Raft node,
//! and returns the serialized response.

use axum::Json;
use axum::extract::Request;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::{self, Next};
use axum::response::IntoResponse;

use omni_engine::raft_gateway::quorum_read;
use omni_engine::raft_impl::{OmniRaft, TypeConfig};
use omni_engine::raft_network::{
    GUARDED_APPEND, GUARDED_CAPABILITY, PROTOCOL_APPEND, PROTOCOL_CAPABILITY, PROTOCOL_HEADER,
    snapshot_wire,
};
use openraft::error::{InstallSnapshotError, RaftError};
use openraft::raft::{
    AppendEntriesRequest, InstallSnapshotRequest, InstallSnapshotResponse, VoteRequest,
};
use std::sync::Arc;

/// Shared state for Raft RPC routes.
#[derive(Clone)]
pub struct RaftState {
    pub raft: Arc<OmniRaft>,
    pub auth_token: String,
}

pub const MAX_RAFT_RPC_BODY_BYTES: usize = 64 * 1024 * 1024;

fn apply_raft_rpc_layers(router: axum::Router, auth_token: String) -> axum::Router {
    router
        .layer(axum::extract::DefaultBodyLimit::max(
            MAX_RAFT_RPC_BODY_BYTES,
        ))
        .route_layer(middleware::from_fn_with_state(
            auth_token,
            authenticate_peer,
        ))
}

fn raw_chunk_limit(raft: &OmniRaft) -> usize {
    let configured = raft.config().snapshot_max_chunk_size;
    usize::try_from(configured)
        .unwrap_or(snapshot_wire::CHUNK_BYTES)
        .clamp(snapshot_wire::CHUNK_BYTES, snapshot_wire::MAX_CHUNK_BYTES)
}

pub fn build_raft_router(state: RaftState) -> axum::Router {
    let auth_token = state.auth_token.clone();
    let frame_limit = snapshot_wire::MAX_HEADER_BYTES + 1 + raw_chunk_limit(&state.raft);
    let router = axum::Router::new()
        .route(
            quorum_read::PATH,
            axum::routing::post(read_index).layer(axum::extract::DefaultBodyLimit::max(1024)),
        )
        .route("/raft/append", axum::routing::post(raft_append_handler))
        .route(GUARDED_APPEND, axum::routing::post(raft_append_handler))
        .route(PROTOCOL_APPEND, axum::routing::post(raft_append_handler))
        .route(GUARDED_CAPABILITY, axum::routing::get(guarded_capability))
        .route("/raft/vote", axum::routing::post(raft_vote_handler))
        .route("/raft/snapshot", axum::routing::post(raft_snapshot_handler))
        .route(
            snapshot_wire::PATH,
            axum::routing::post(raft_raw_snapshot_handler)
                .layer(axum::extract::DefaultBodyLimit::max(frame_limit)),
        )
        .with_state(state);
    apply_raft_rpc_layers(router, auth_token)
}

async fn read_index(
    State(state): State<RaftState>,
    Json(request): Json<quorum_read::ReadRequest>,
) -> axum::response::Response {
    match request.answer(&state.raft).await {
        Some(reply) => (
            StatusCode::NO_CONTENT,
            [
                (quorum_read::HEADER, reply.as_str()),
                ("cache-control", "no-store"),
            ],
        )
            .into_response(),
        None => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

async fn guarded_capability(State(state): State<RaftState>) -> impl IntoResponse {
    let id = state.raft.metrics().borrow().id;
    (
        StatusCode::NO_CONTENT,
        [
            ("x-omnikv-guarded-v1", id.to_string()),
            (PROTOCOL_HEADER, PROTOCOL_CAPABILITY.to_owned()),
        ],
    )
}

async fn authenticate_peer(
    State(expected): State<String>,
    request: Request,
    next: Next,
) -> axum::response::Response {
    if let Err(response) = authorize_peer(request.headers(), &expected) {
        return response;
    }
    next.run(request).await
}

async fn raft_append_handler(
    State(state): State<RaftState>,
    Json(req): Json<AppendEntriesRequest<TypeConfig>>,
) -> impl IntoResponse {
    match state.raft.append_entries(req).await {
        Ok(resp) => Json(resp).into_response(),
        Err(e) => (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            format!("append_entries error: {}", e),
        )
            .into_response(),
    }
}

async fn raft_vote_handler(
    State(state): State<RaftState>,
    Json(req): Json<VoteRequest<u64>>,
) -> impl IntoResponse {
    match state.raft.vote(req).await {
        Ok(resp) => Json(resp).into_response(),
        Err(e) => (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            format!("vote error: {}", e),
        )
            .into_response(),
    }
}

async fn raft_raw_snapshot_handler(
    state: State<RaftState>,
    body: axum::body::Bytes,
) -> axum::response::Response {
    let Some(req) = snapshot_wire::decode_with_limit(&body, raw_chunk_limit(&state.raft)) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    raft_snapshot_handler(state, Json(req))
        .await
        .into_response()
}

async fn raft_snapshot_handler(
    State(state): State<RaftState>,
    Json(req): Json<InstallSnapshotRequest<TypeConfig>>,
) -> impl IntoResponse {
    let limit = raw_chunk_limit(&state.raft);
    let advertise = req.offset == 0 && !req.done;
    let retry =
        (req.done && req.offset != 0 && (1..=limit).contains(&req.data.len())).then(|| req.clone());
    let result = state.raft.install_snapshot(req).await;
    let result = match result {
        Err(RaftError::APIError(InstallSnapshotError::SnapshotMismatch(_)))
            if let Some(last) = retry.as_ref()
                && installed_tail_matches(&state.raft, last).await =>
        {
            Ok(InstallSnapshotResponse { vote: last.vote })
        }
        Err(RaftError::APIError(InstallSnapshotError::SnapshotMismatch(mismatch)))
            if mismatch.expect.offset == 0 && mismatch.got.offset != 0 =>
        {
            return (
                StatusCode::CONFLICT,
                [(snapshot_wire::HEADER, snapshot_wire::RESTART)],
            )
                .into_response();
        }
        other => other,
    };
    match result {
        Ok(resp) => {
            let mut response = (
                [(snapshot_wire::HEADER, snapshot_wire::VERSION)],
                Json(resp),
            )
                .into_response();
            if advertise && limit > snapshot_wire::CHUNK_BYTES {
                response.headers_mut().insert(
                    snapshot_wire::LIMIT_HEADER,
                    axum::http::HeaderValue::from(limit),
                );
            }
            response
        }
        Err(e) => (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            format!("install_snapshot error: {}", e),
        )
            .into_response(),
    }
}

// OpenRaft discards the stream before installation. Only the state machine
// can confirm that a missing stream belongs to an already installed snapshot.
async fn installed_tail_matches(
    raft: &OmniRaft,
    last: &InstallSnapshotRequest<TypeConfig>,
) -> bool {
    let Ok(Some(installed)) = raft.get_snapshot().await else {
        return false;
    };
    confirm_installed_tail(raft, last, installed).await
}

pub async fn confirm_installed_tail(
    raft: &OmniRaft,
    last: &InstallSnapshotRequest<TypeConfig>,
    installed: openraft::Snapshot<TypeConfig>,
) -> bool {
    let Ok(offset) = usize::try_from(last.offset) else {
        return false;
    };
    if installed.meta != last.meta
        || installed.snapshot.get_ref().get(offset..) != Some(last.data.as_slice())
    {
        return false;
    }
    let vote = last.vote;
    let meta = installed.meta;
    raft.with_raft_state(move |state| {
        state.vote_ref() == &vote
            && state.snapshot_meta == meta
            && meta.last_log_id.is_some()
            && state.committed >= meta.last_log_id
    })
    .await
    .unwrap_or(false)
}

#[expect(
    clippy::result_large_err,
    reason = "The helper feeds Axum handlers directly; boxing would add an allocation to every rejected peer RPC without changing the response contract."
)]
fn authorize_peer(headers: &HeaderMap, expected: &str) -> Result<(), axum::response::Response> {
    let Some(provided) = headers
        .get("x-omnikv-raft-auth")
        .and_then(|value| value.to_str().ok())
    else {
        return Err((StatusCode::UNAUTHORIZED, "missing raft peer credentials").into_response());
    };
    if !crate::auth::validate_api_key(provided, expected) {
        return Err((StatusCode::FORBIDDEN, "invalid raft peer credentials").into_response());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tower::ServiceExt;

    #[tokio::test]
    async fn peer_auth_runs_before_json_deserialization() {
        let app = axum::Router::new()
            .route(
                "/raft/vote",
                axum::routing::post(|Json(_): Json<serde_json::Value>| async {}),
            )
            .route_layer(middleware::from_fn_with_state(
                "shared-peer-secret".to_string(),
                authenticate_peer,
            ));
        let request = axum::http::Request::builder()
            .uri("/raft/vote")
            .method("POST")
            .header("content-type", "application/json")
            .body(axum::body::Body::from("not JSON"))
            .unwrap();
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    #[test]
    fn peer_auth_rejects_missing_and_wrong_credentials() {
        let empty = HeaderMap::new();
        assert_eq!(
            authorize_peer(&empty, "shared-peer-secret")
                .unwrap_err()
                .status(),
            StatusCode::UNAUTHORIZED
        );

        let mut wrong = HeaderMap::new();
        wrong.insert("x-omnikv-raft-auth", "wrong-secret".parse().unwrap());
        assert_eq!(
            authorize_peer(&wrong, "shared-peer-secret")
                .unwrap_err()
                .status(),
            StatusCode::FORBIDDEN
        );
    }

    #[test]
    fn peer_auth_accepts_the_configured_shared_secret() {
        let mut headers = HeaderMap::new();
        headers.insert("x-omnikv-raft-auth", "shared-peer-secret".parse().unwrap());
        assert!(authorize_peer(&headers, "shared-peer-secret").is_ok());
    }

    #[tokio::test]
    async fn raft_body_limit_accepts_payloads_above_axum_2mib_default() {
        let app = apply_raft_rpc_layers(
            axum::Router::new().route(
                "/raft/append",
                axum::routing::post(|Json(val): Json<serde_json::Value>| async move {
                    let len = val["blob"].as_str().map_or(0, str::len);
                    (StatusCode::OK, len.to_string())
                }),
            ),
            "shared-peer-secret".to_string(),
        );
        let large_json = serde_json::json!({ "blob": "A".repeat(3 * 1024 * 1024) }).to_string();
        let request = axum::http::Request::builder()
            .uri("/raft/append")
            .method("POST")
            .header("content-type", "application/json")
            .header("x-omnikv-raft-auth", "shared-peer-secret")
            .body(axum::body::Body::from(large_json))
            .unwrap();
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }
}
