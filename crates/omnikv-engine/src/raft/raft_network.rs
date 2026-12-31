use openraft::error::{
    InstallSnapshotError, NetworkError, RPCError, RaftError, RemoteError, SnapshotMismatch,
};
use openraft::network::{RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};

use crate::metrics_prometheus::{RAFT_SNAPSHOT_ACTIVE, RAFT_SNAPSHOT_WAITING};
use crate::raft_impl::{OmniNode, OmniTypeConfig};
use std::sync::Arc;
#[cfg(feature = "snapshot-bench")]
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::Semaphore;

#[path = "snapshot_wire.rs"]
pub mod snapshot_wire;

const SNAPSHOT_SEND_LIMIT: usize = 2;

#[cfg(feature = "snapshot-bench")]
pub const SNAPSHOT_ATTEMPT_HEADER: &str = "x-omnikv-bench-attempt";

#[cfg(feature = "snapshot-bench")]
struct SnapshotTrace {
    tx: std::sync::mpsc::Sender<SnapshotSend>,
    next_id: AtomicU64,
}

#[cfg(feature = "snapshot-bench")]
struct Attempt {
    id: u64,
    requests: AtomicU64,
}

#[cfg(feature = "snapshot-bench")]
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SnapshotOutcome {
    Completed,
    HigherVote,
    Failed,
    Cancelled,
}

#[cfg(feature = "snapshot-bench")]
#[derive(Debug)]
pub struct SnapshotSend {
    pub attempt_id: u64,
    pub requests_prepared: u64,
    pub outcome: SnapshotOutcome,
    pub peer: u64,
    pub was_pending: bool,
    pub queued: std::time::Instant,
    pub acquired: std::time::Instant,
    pub finished: std::time::Instant,
}

#[cfg(feature = "snapshot-bench")]
struct TimedSlot<'a, F: FnOnce(std::time::Instant, SnapshotOutcome)> {
    held: Option<(GaugeGuard, tokio::sync::SemaphorePermit<'a>)>,
    publish: Option<F>,
    outcome: SnapshotOutcome,
}

#[cfg(feature = "snapshot-bench")]
impl<F: FnOnce(std::time::Instant, SnapshotOutcome)> Drop for TimedSlot<'_, F> {
    fn drop(&mut self) {
        if let Some(publish) = self.publish.take() {
            let finished = std::time::Instant::now();
            drop(self.held.take());
            publish(finished, self.outcome);
        }
    }
}

struct GaugeGuard(&'static prometheus::IntGauge);

impl GaugeGuard {
    fn enter(gauge: &'static prometheus::IntGauge) -> Self {
        gauge.inc();
        Self(gauge)
    }
}

impl Drop for GaugeGuard {
    fn drop(&mut self) {
        self.0.dec();
    }
}

pub const GUARDED_APPEND: &str = "/raft/guarded-v1/append";
pub const GUARDED_CAPABILITY: &str = "/raft/guarded-v1/capability";
pub const PROTOCOL_APPEND: &str = "/raft/guarded-v1/protocol/append";
pub const PROTOCOL_HEADER: &str = "x-omnikv-protocol-record";
/// Capability 2 requires a durable manifest upgrade before a protocol log append.
pub const PROTOCOL_CAPABILITY: &str = "2";

#[cfg(feature = "raft-guarded-writes")]
#[derive(Clone, Copy)]
pub(crate) enum GuardedCapability {
    Writes,
    ProtocolRecord,
}

#[cfg(feature = "raft-guarded-writes")]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum GuardedProbe {
    Supported,
    Unavailable,
    Rejected,
}

#[cfg(feature = "raft-guarded-writes")]
fn peer_unavailable(error: &reqwest::Error) -> bool {
    error.is_timeout() || transport_outage(error)
}

#[cfg(feature = "raft-guarded-writes")]
fn transport_outage(error: &(dyn std::error::Error + 'static)) -> bool {
    use std::io::ErrorKind;
    // A connection error can also be a failed TLS verification.
    let mut cause = Some(error);
    while let Some(err) = cause {
        if let Some(io) = err.downcast_ref::<std::io::Error>() {
            return matches!(
                io.kind(),
                ErrorKind::ConnectionRefused
                    | ErrorKind::ConnectionReset
                    | ErrorKind::ConnectionAborted
                    | ErrorKind::NetworkUnreachable
                    | ErrorKind::HostUnreachable
                    | ErrorKind::TimedOut
            );
        }
        cause = err.source();
    }
    false
}

/// Consensus transport for openraft RPCs. HTTPS in production, HTTP for dev.
#[derive(Clone)]
pub struct OmniNetwork {
    client: reqwest::Client,
    snapshot_slots: Arc<Semaphore>,
    #[cfg(feature = "snapshot-bench")]
    snapshot_trace: Arc<std::sync::OnceLock<SnapshotTrace>>,
    auth_token: String,
    tls: bool,
}

impl Default for OmniNetwork {
    fn default() -> Self {
        Self::new(crate::config::DEV_RAFT_AUTH_TOKEN)
    }
}

impl OmniNetwork {
    pub(crate) async fn read_index(
        &self,
        leader: &OmniNode,
        request: &crate::raft_gateway::quorum_read::ReadRequest,
    ) -> Option<u64> {
        use crate::raft_gateway::quorum_read::{HEADER, PATH};
        let scheme = if self.tls { "https" } else { "http" };
        let response = self
            .client
            .post(format!("{scheme}://{}{PATH}", leader.addr))
            .header("x-omnikv-raft-auth", &self.auth_token)
            .json(request)
            .send()
            .await
            .ok()?;
        if response.status() != reqwest::StatusCode::NO_CONTENT {
            return None;
        }
        let mut values = response.headers().get_all(HEADER).iter();
        let value = values.next()?.to_str().ok()?;
        if values.next().is_some() {
            return None;
        }
        request.parse_reply(value)
    }

    #[cfg(all(feature = "snapshot-bench", feature = "raft-guarded-writes"))]
    pub(crate) fn benchmark_snapshot_sends(
        &self,
        slots: usize,
    ) -> Result<std::sync::mpsc::Receiver<SnapshotSend>, &'static str> {
        if !matches!(slots, 1 | 2 | 4) {
            return Err("snapshot benchmark requires 1, 2 or 4 slots");
        }
        if self.snapshot_trace.get().is_some() {
            return Err("benchmark already started");
        }
        let capacity = u32::try_from(SNAPSHOT_SEND_LIMIT)
            .map_err(|_| "snapshot send limit exceeds the semaphore acquisition range")?;
        // Reserve the entire idle pool until the trace and capacity are ready.
        let permits = self
            .snapshot_slots
            .try_acquire_many(capacity)
            .map_err(|_| "benchmark needs an idle network")?;
        let (tx, rx) = std::sync::mpsc::channel();
        self.snapshot_trace
            .set(SnapshotTrace {
                tx,
                next_id: AtomicU64::new(1),
            })
            .map_err(|_| "benchmark already started")?;
        permits.forget();
        self.snapshot_slots.add_permits(slots);
        Ok(rx)
    }

    #[cfg(feature = "raft-guarded-writes")]
    pub(crate) async fn probe_guarded_entries(
        &self,
        id: u64,
        node: &OmniNode,
        capability: GuardedCapability,
    ) -> GuardedProbe {
        let scheme = if self.tls { "https" } else { "http" };
        let url = format!("{scheme}://{}{GUARDED_CAPABILITY}", node.addr);
        let response = match self
            .client
            .get(url)
            .header("x-omnikv-raft-auth", &self.auth_token)
            .timeout(std::time::Duration::from_secs(2))
            .send()
            .await
        {
            Ok(response) => response,
            Err(err) if peer_unavailable(&err) => return GuardedProbe::Unavailable,
            Err(_) => return GuardedProbe::Rejected,
        };
        let headers = response.headers();
        let mut identities = headers.get_all("x-omnikv-guarded-v1").iter();
        let identity = identities.next();
        if response.status() == reqwest::StatusCode::SERVICE_UNAVAILABLE
            && identity.is_none()
            && !headers.contains_key(PROTOCOL_HEADER)
        {
            return GuardedProbe::Unavailable;
        }
        if response.status() == reqwest::StatusCode::NO_CONTENT
            && identities.next().is_none()
            && identity
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<u64>().ok())
                == Some(id)
            && match capability {
                GuardedCapability::Writes => true,
                GuardedCapability::ProtocolRecord => {
                    let mut versions = headers.get_all(PROTOCOL_HEADER).iter();
                    versions.next().is_some_and(|v| v == PROTOCOL_CAPABILITY)
                        && versions.next().is_none()
                }
            }
        {
            GuardedProbe::Supported
        } else {
            GuardedProbe::Rejected
        }
    }

    pub fn new(auth_token: impl Into<String>) -> Self {
        Self::build_client(auth_token.into(), false, None, None, false)
            .expect("Failed to build Raft HTTP client")
    }

    /// Builds a TLS-protected peer client.
    pub fn new_tls(
        auth_token: impl Into<String>,
        ca_pem: Option<&[u8]>,
        identity_pem: Option<&[u8]>,
        insecure_skip: bool,
    ) -> Result<Self, String> {
        if ca_pem.is_none() && !insecure_skip {
            return Err(
                "Raft TLS requires a CA bundle unless insecure verification is explicitly enabled"
                    .into(),
            );
        }
        Self::build_client(auth_token.into(), true, ca_pem, identity_pem, insecure_skip)
    }

    fn build_client(
        auth_token: String,
        tls: bool,
        ca_pem: Option<&[u8]>,
        identity_pem: Option<&[u8]>,
        insecure_skip: bool,
    ) -> Result<Self, String> {
        let mut builder = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .https_only(tls)
            .pool_max_idle_per_host(32)
            .pool_idle_timeout(std::time::Duration::from_secs(90))
            .timeout(std::time::Duration::from_secs(10))
            .connect_timeout(std::time::Duration::from_secs(5))
            .tcp_keepalive(std::time::Duration::from_secs(30))
            .tcp_nodelay(true);
        if let Some(ca_pem) = ca_pem {
            let certs = reqwest::Certificate::from_pem_bundle(ca_pem)
                .map_err(|error| format!("invalid Raft TLS CA bundle: {error}"))?;
            if certs.is_empty() {
                return Err("Raft TLS CA bundle contains no certificates".into());
            }
            builder = builder.tls_certs_only(certs);
        }
        if let Some(identity_pem) = identity_pem {
            let identity = reqwest::Identity::from_pem(identity_pem)
                .map_err(|error| format!("invalid Raft TLS client identity: {error}"))?;
            builder = builder.identity(identity);
        }
        if insecure_skip {
            builder = builder.danger_accept_invalid_certs(true);
        }
        let client = builder
            .build()
            .map_err(|error| format!("failed to build Raft HTTP client: {error}"))?;
        Ok(Self {
            client,
            snapshot_slots: Arc::new(Semaphore::new(SNAPSHOT_SEND_LIMIT)),
            #[cfg(feature = "snapshot-bench")]
            snapshot_trace: Arc::default(),
            auth_token,
            tls,
        })
    }
}

#[derive(Default)]
struct SnapshotProgress {
    // OpenRaft retries a whole chunk even if the peer accepted some of its frames.
    confirmed_offset: u64,
    restarted: bool,
}

pub struct OmniNetworkConnection {
    #[cfg(feature = "snapshot-bench")]
    attempt: Option<Arc<Attempt>>,
    target_id: u64,
    network: OmniNetwork,
    raw_snapshot: Option<(String, usize)>,
    progress: Option<SnapshotProgress>,
    target: OmniNode,
}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "openraft's storage/network traits declare async fns; the storage and network adapters are synchronous internally and async is required by the trait signatures."
)]
impl RaftNetworkFactory<OmniTypeConfig> for OmniNetwork {
    type Network = OmniNetworkConnection;

    async fn new_client(&mut self, target: u64, node: &OmniNode) -> Self::Network {
        OmniNetworkConnection {
            #[cfg(feature = "snapshot-bench")]
            attempt: None,
            target_id: target,
            network: self.clone(),
            raw_snapshot: None,
            progress: None,
            target: node.clone(),
        }
    }
}

fn snapshot_header(headers: &reqwest::header::HeaderMap, expected: &str) -> bool {
    let mut values = headers.get_all(snapshot_wire::HEADER).iter();
    values.next().is_some_and(|value| value == expected) && values.next().is_none()
}

fn snapshot_limit(headers: &reqwest::header::HeaderMap) -> usize {
    let mut values = headers.get_all(snapshot_wire::LIMIT_HEADER).iter();
    let Some(value) = values.next() else {
        return snapshot_wire::CHUNK_BYTES;
    };
    if values.next().is_some() {
        return snapshot_wire::CHUNK_BYTES;
    }
    value
        .to_str()
        .ok()
        .filter(|s| s.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|s| s.parse::<usize>().ok())
        .filter(|n| (snapshot_wire::CHUNK_BYTES..=snapshot_wire::MAX_CHUNK_BYTES).contains(n))
        .unwrap_or(snapshot_wire::CHUNK_BYTES)
}

impl OmniNetworkConnection {
    fn stream_mismatch(
        &mut self,
        req: &InstallSnapshotRequest<OmniTypeConfig>,
        status: reqwest::StatusCode,
        headers: &reqwest::header::HeaderMap,
    ) -> Option<SnapshotMismatch> {
        if req.offset == 0
            || status != reqwest::StatusCode::CONFLICT
            || !snapshot_header(headers, snapshot_wire::RESTART)
        {
            return None;
        }
        if let Some(progress) = &mut self.progress {
            // OpenRaft resets its retry budget on a typed mismatch.
            if progress.restarted {
                return None;
            }
            progress.restarted = true;
            progress.confirmed_offset = 0;
        }
        self.raw_snapshot = None;
        let id = &req.meta.snapshot_id;
        Some(SnapshotMismatch {
            expect: (id, 0).into(),
            got: (id, req.offset).into(),
        })
    }

    fn raw_limit(&self, id: &str) -> Option<usize> {
        self.raw_snapshot
            .as_ref()
            .filter(|(current, _)| current == id)
            .map(|(_, limit)| *limit)
    }

    fn snapshot_post(&self, path: &str) -> reqwest::RequestBuilder {
        let scheme = if self.network.tls { "https" } else { "http" };
        let request = self
            .network
            .client
            .post(format!("{scheme}://{}{path}", self.target.addr))
            .header("x-omnikv-raft-auth", &self.network.auth_token);
        #[cfg(feature = "snapshot-bench")]
        if let Some(attempt) = &self.attempt {
            let seq = attempt.requests.fetch_add(1, Ordering::Relaxed) + 1;
            return request.header(SNAPSHOT_ATTEMPT_HEADER, format!("{}/{seq}", attempt.id));
        }
        request
    }

    #[expect(
        clippy::result_large_err,
        reason = "Forward OpenRaft's InstallSnapshot RPC error unchanged without boxing it for one call."
    )]
    async fn send_snapshot_chunk(
        &mut self,
        req: &InstallSnapshotRequest<OmniTypeConfig>,
        started: tokio::time::Instant,
        timeout: std::time::Duration,
    ) -> Result<
        Option<InstallSnapshotResponse<u64>>,
        RPCError<u64, OmniNode, RaftError<u64, InstallSnapshotError>>,
    > {
        let first = req.offset == 0;
        let raw = if let Some(limit) = self.raw_limit(&req.meta.snapshot_id) {
            snapshot_wire::encode_with_limit(req, limit)
                .map_err(|e| RPCError::Network(NetworkError::new(&e)))?
        } else {
            None
        };
        let target = self.target_id;
        let timed_out = || {
            RPCError::Timeout(openraft::error::Timeout {
                action: openraft::RPCTypes::InstallSnapshot,
                id: req.vote.leader_id.node_id,
                target,
                timeout,
            })
        };
        let transport_error = |error: reqwest::Error| {
            if error.is_timeout() {
                timed_out()
            } else {
                RPCError::Network(NetworkError::new(&error))
            }
        };
        let negotiate = first && !req.done;
        let id = negotiate.then(|| req.meta.snapshot_id.clone());
        let done = req.done;
        let remaining = || {
            timeout
                .checked_sub(started.elapsed())
                .filter(|d| !d.is_zero())
        };
        let mut response = None;
        if let Some(body) = raw {
            let resp = self
                .snapshot_post(snapshot_wire::PATH)
                .timeout(remaining().ok_or_else(timed_out)?)
                .header("content-type", "application/octet-stream")
                .body(body)
                .send()
                .await
                .map_err(transport_error)?;
            match resp.status() {
                reqwest::StatusCode::PAYLOAD_TOO_LARGE
                    if req.data.len() > snapshot_wire::CHUNK_BYTES =>
                {
                    // A proxy can accept smaller frames than the receiver advertises.
                    self.raw_snapshot =
                        Some((req.meta.snapshot_id.clone(), snapshot_wire::CHUNK_BYTES));
                    return Ok(None);
                }
                reqwest::StatusCode::NOT_FOUND | reqwest::StatusCode::METHOD_NOT_ALLOWED => {
                    self.raw_snapshot = None;
                }
                _ => response = Some(resp),
            }
        }
        let resp = if let Some(resp) = response {
            resp
        } else {
            // A missing raw route or oversized header must not expand a large frame into JSON.
            if req.data.len() > snapshot_wire::CHUNK_BYTES {
                self.raw_snapshot = None;
                return Ok(None);
            }
            let request = self.snapshot_post("/raft/snapshot").json(req);
            request
                .timeout(remaining().ok_or_else(timed_out)?)
                .send()
                .await
                .map_err(transport_error)?
        };
        if let Some(mismatch) = self.stream_mismatch(req, resp.status(), resp.headers()) {
            let error = RaftError::APIError(InstallSnapshotError::SnapshotMismatch(mismatch));
            return Err(RPCError::RemoteError(RemoteError::new(target, error)));
        }
        let resp = resp.error_for_status().map_err(transport_error)?;
        let supported = snapshot_header(resp.headers(), snapshot_wire::VERSION);
        let limit = snapshot_limit(resp.headers());
        let res = resp.json().await.map_err(transport_error)?;
        if done {
            self.raw_snapshot = None;
        } else if negotiate && supported {
            self.raw_snapshot = id.map(|id| (id, limit));
        }
        Ok(Some(res))
    }
}

impl RaftNetwork<OmniTypeConfig> for OmniNetworkConnection {
    async fn append_entries(
        &mut self,
        req: AppendEntriesRequest<OmniTypeConfig>,
        _option: openraft::network::RPCOption,
    ) -> Result<AppendEntriesResponse<u64>, RPCError<u64, OmniNode, RaftError<u64>>> {
        let scheme = if self.network.tls { "https" } else { "http" };
        // A peer can be replaced after admission. Never send guarded data
        // to the legacy route, including during follower catch-up.
        let mut path = "/raft/append";
        for entry in &req.entries {
            if let openraft::EntryPayload::Normal(data) = &entry.payload {
                if data.starts_with(crate::raft_command::PROTOCOL_V1) {
                    path = PROTOCOL_APPEND;
                    break;
                }
                if data.starts_with(crate::raft_command::AT_INDEX) {
                    path = GUARDED_APPEND;
                }
            }
        }
        let url = format!("{scheme}://{}{path}", self.target.addr);
        let resp = self
            .network
            .client
            .post(&url)
            .header("x-omnikv-raft-auth", &self.network.auth_token)
            .json(&req)
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(|e| RPCError::Network(NetworkError::new(&e)))?;

        let res = resp
            .json()
            .await
            .map_err(|e| RPCError::Network(NetworkError::new(&e)))?;
        Ok(res)
    }

    async fn full_snapshot(
        &mut self,
        vote: openraft::Vote<u64>,
        snapshot: openraft::Snapshot<OmniTypeConfig>,
        cancel: impl std::future::Future<Output = openraft::error::ReplicationClosed>
        + openraft::OptionalSend
        + 'static,
        option: openraft::network::RPCOption,
    ) -> Result<
        openraft::raft::SnapshotResponse<u64>,
        openraft::error::StreamingError<OmniTypeConfig, openraft::error::Fatal<u64>>,
    > {
        use openraft::network::snapshot_transport::{Chunked, SnapshotTransport};

        let mut sender = self.network.new_client(self.target_id, &self.target).await;
        sender.progress = Some(SnapshotProgress::default());
        let slots = &self.network.snapshot_slots;
        let transfer = async {
            let waiting = GaugeGuard::enter(&RAFT_SNAPSHOT_WAITING);
            #[cfg(feature = "snapshot-bench")]
            let trace = self
                .network
                .snapshot_trace
                .get()
                .map(|trace| (trace, std::time::Instant::now()));
            let acquire = slots.acquire();
            #[cfg(feature = "snapshot-bench")]
            let mut was_pending = false;
            #[cfg(feature = "snapshot-bench")]
            let mut acquire = std::pin::pin!(acquire);
            #[cfg(feature = "snapshot-bench")]
            let acquire = std::future::poll_fn(|cx| {
                let result = acquire.as_mut().poll(cx);
                was_pending |= result.is_pending();
                result
            });
            let _slot = acquire.await.expect("snapshot semaphore stays open");
            #[cfg(feature = "snapshot-bench")]
            let publish = trace.map(|(trace, queued)| {
                let acquired = std::time::Instant::now();
                let peer = self.target_id;
                let attempt = Arc::new(Attempt {
                    id: trace.next_id.fetch_add(1, Ordering::Relaxed),
                    requests: AtomicU64::new(0),
                });
                sender.attempt = Some(Arc::clone(&attempt));
                move |finished, outcome| {
                    let _ = trace.tx.send(SnapshotSend {
                        attempt_id: attempt.id,
                        requests_prepared: attempt.requests.load(Ordering::Relaxed),
                        outcome,
                        peer,
                        was_pending,
                        queued,
                        acquired,
                        finished,
                    });
                }
            });
            drop(waiting);
            let _active = GaugeGuard::enter(&RAFT_SNAPSHOT_ACTIVE);
            #[cfg(feature = "snapshot-bench")]
            let mut timed = TimedSlot {
                held: Some((_active, _slot)),
                publish,
                outcome: SnapshotOutcome::Cancelled,
            };
            let result =
                Chunked::send_snapshot(&mut sender, vote, snapshot, std::future::pending(), option)
                    .await;
            #[cfg(feature = "snapshot-bench")]
            {
                timed.outcome = match &result {
                    Ok(response) if response.vote > vote => SnapshotOutcome::HigherVote,
                    Ok(_) => SnapshotOutcome::Completed,
                    Err(_) => SnapshotOutcome::Failed,
                };
            }
            result
        };
        tokio::select! {
            biased;
            closed = cancel => Err(closed.into()),
            result = transfer => result,
        }
    }

    async fn install_snapshot(
        &mut self,
        req: InstallSnapshotRequest<OmniTypeConfig>,
        option: openraft::network::RPCOption,
    ) -> Result<
        InstallSnapshotResponse<u64>,
        RPCError<u64, OmniNode, RaftError<u64, InstallSnapshotError>>,
    > {
        let started = tokio::time::Instant::now();
        let timeout = option.soft_ttl();
        let end = req
            .offset
            .checked_add(req.data.len() as u64)
            .ok_or_else(|| {
                RPCError::Network(NetworkError::new(&std::io::Error::other(
                    "snapshot offset overflow",
                )))
            })?;
        let mut next = self
            .progress
            .as_ref()
            .map(|progress| progress.confirmed_offset)
            .filter(|n| (req.offset..end).contains(n))
            .unwrap_or(req.offset);
        if next == 0 {
            self.raw_snapshot = None;
        }
        loop {
            let limit = self
                .raw_limit(&req.meta.snapshot_id)
                .unwrap_or(snapshot_wire::CHUNK_BYTES);
            let at = (next - req.offset) as usize;
            let len = (req.data.len() - at).min(limit);
            let fragment;
            let frame = if len == req.data.len() {
                &req
            } else {
                fragment = InstallSnapshotRequest {
                    vote: req.vote,
                    meta: req.meta.clone(),
                    offset: next,
                    done: req.done && at + len == req.data.len(),
                    data: req.data[at..at + len].to_vec(),
                };
                &fragment
            };
            let Some(response) = self.send_snapshot_chunk(frame, started, timeout).await? else {
                continue;
            };
            next += len as u64;
            if response.vote > req.vote || next == end {
                return Ok(response);
            }
            if let Some(progress) = &mut self.progress {
                progress.confirmed_offset = next;
            }
        }
    }

    async fn vote(
        &mut self,
        req: VoteRequest<u64>,
        _option: openraft::network::RPCOption,
    ) -> Result<VoteResponse<u64>, RPCError<u64, OmniNode, RaftError<u64>>> {
        let scheme = if self.network.tls { "https" } else { "http" };
        let url = format!("{scheme}://{}/raft/vote", self.target.addr);
        let resp = self
            .network
            .client
            .post(&url)
            .header("x-omnikv-raft-auth", &self.network.auth_token)
            .json(&req)
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(|e| RPCError::Network(NetworkError::new(&e)))?;

        let res = resp
            .json()
            .await
            .map_err(|e| RPCError::Network(NetworkError::new(&e)))?;
        Ok(res)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use openraft::error::{ReplicationClosed, StreamingError};
    use openraft::network::RPCOption;
    use std::time::Duration;

    #[cfg(feature = "snapshot-bench")]
    #[tokio::test]
    #[ignore = "local comparison of HTTP request preparation with and without attempt IDs"]
    async fn snapshot_request_overhead() {
        const N: u64 = 20_000;
        let node = OmniNode::new("127.0.0.1:8080");
        let mut network = OmniNetwork::default();
        let mut peer = network.new_client(5, &node).await;
        let mut measure = |traced: bool| {
            peer.attempt = traced.then(|| {
                Arc::new(Attempt {
                    id: 1,
                    requests: AtomicU64::new(0),
                })
            });
            let start = std::time::Instant::now();
            for _ in 0..N {
                let req = peer.snapshot_post(snapshot_wire::PATH).build().unwrap();
                drop(std::hint::black_box(req));
            }
            let elapsed = start.elapsed().as_nanos();
            if let Some(attempt) = &peer.attempt {
                assert_eq!(attempt.requests.load(Ordering::Relaxed), N);
            }
            elapsed
        };
        measure(false);
        measure(true);
        for pair in 0..12 {
            let traced_first = pair % 2 == 1;
            let first = measure(traced_first);
            let second = measure(!traced_first);
            let (plain, traced) = if traced_first {
                (second, first)
            } else {
                (first, second)
            };
            println!("pair={pair} requests={N} plain_ns={plain} traced_ns={traced}");
        }
    }

    #[cfg(feature = "snapshot-bench")]
    #[test]
    fn snapshot_slot_is_reusable_before_timing_publication() {
        static ACTIVE: std::sync::LazyLock<prometheus::IntGauge> = std::sync::LazyLock::new(|| {
            prometheus::IntGauge::new("active", "active sends").unwrap()
        });
        let slots = Semaphore::new(1);
        let mut published = false;
        let guard = TimedSlot {
            held: Some((GaugeGuard::enter(&ACTIVE), slots.try_acquire().unwrap())),
            outcome: SnapshotOutcome::Cancelled,
            publish: Some(|_, outcome| {
                assert_eq!(outcome, SnapshotOutcome::Cancelled);
                assert_eq!(ACTIVE.get(), 0);
                let _next = slots.try_acquire().expect("slot held during publication");
                published = true;
            }),
        };
        assert_eq!(slots.available_permits(), 0);
        assert_eq!(ACTIVE.get(), 1);
        drop(guard);
        assert!(published);
    }

    #[test]
    fn snapshot_limit_requires_a_single_bounded_value() {
        use reqwest::header::HeaderMap;
        let mut headers = HeaderMap::new();
        assert_eq!(snapshot_limit(&headers), snapshot_wire::CHUNK_BYTES);
        for value in [
            "0",
            "65536",
            "4194305",
            "+1048576",
            "invalid",
            "524288,1048576",
        ] {
            headers.insert(snapshot_wire::LIMIT_HEADER, value.parse().unwrap());
            assert_eq!(snapshot_limit(&headers), snapshot_wire::CHUNK_BYTES);
        }
        headers.insert(snapshot_wire::LIMIT_HEADER, "4194304".parse().unwrap());
        assert_eq!(snapshot_limit(&headers), snapshot_wire::MAX_CHUNK_BYTES);
        headers.append(snapshot_wire::LIMIT_HEADER, "1048576".parse().unwrap());
        assert_eq!(snapshot_limit(&headers), snapshot_wire::CHUNK_BYTES);
    }

    #[tokio::test]
    async fn snapshot_restart_is_explicit_and_bounded_per_transfer() {
        use reqwest::{StatusCode, header::HeaderMap};
        let mut peer = OmniNetwork::default()
            .new_client(2, &OmniNode::default())
            .await;
        let mut req = InstallSnapshotRequest {
            vote: openraft::Vote::new_committed(1, 1),
            meta: openraft::SnapshotMeta::default(),
            offset: 42,
            data: vec![1],
            done: false,
        };
        let raw = Some((req.meta.snapshot_id.clone(), snapshot_wire::CHUNK_BYTES));
        peer.raw_snapshot.clone_from(&raw);
        peer.progress = Some(SnapshotProgress {
            confirmed_offset: 42,
            restarted: false,
        });
        let conflict = StatusCode::CONFLICT;
        let mut headers = HeaderMap::new();
        assert!(peer.stream_mismatch(&req, conflict, &headers).is_none());
        headers.insert(
            snapshot_wire::HEADER,
            snapshot_wire::RESTART.parse().unwrap(),
        );
        headers.append(
            snapshot_wire::HEADER,
            snapshot_wire::RESTART.parse().unwrap(),
        );
        assert!(peer.stream_mismatch(&req, conflict, &headers).is_none());
        headers.insert(
            snapshot_wire::HEADER,
            snapshot_wire::RESTART.parse().unwrap(),
        );
        assert!(
            peer.stream_mismatch(&req, StatusCode::INTERNAL_SERVER_ERROR, &headers)
                .is_none()
        );
        req.offset = 0;
        assert!(peer.stream_mismatch(&req, conflict, &headers).is_none());
        assert_eq!(peer.progress.as_ref().unwrap().confirmed_offset, 42);
        assert_eq!(peer.raw_snapshot, raw);
        req.offset = 42;
        let mismatch = peer.stream_mismatch(&req, conflict, &headers).unwrap();
        assert_eq!(mismatch.expect.offset, 0);
        assert_eq!(mismatch.got.offset, req.offset);
        assert_eq!(peer.progress.as_ref().unwrap().confirmed_offset, 0);
        assert!(peer.raw_snapshot.is_none());
        assert!(peer.stream_mismatch(&req, conflict, &headers).is_none());
    }

    #[cfg(all(feature = "snapshot-bench", feature = "raft-guarded-writes"))]
    #[test]
    fn rejected_benchmark_setup_leaves_the_network_reusable() {
        let network = OmniNetwork::default();
        assert!(network.benchmark_snapshot_sends(3).is_err());
        let held = network.snapshot_slots.try_acquire().unwrap();
        assert_eq!(
            network.benchmark_snapshot_sends(1).unwrap_err(),
            "benchmark needs an idle network"
        );
        assert!(network.snapshot_trace.get().is_none());
        assert_eq!(
            network.snapshot_slots.available_permits(),
            SNAPSHOT_SEND_LIMIT - 1
        );
        drop(held);

        let _events = network.benchmark_snapshot_sends(4).unwrap();
        assert_eq!(
            network.clone().benchmark_snapshot_sends(1).unwrap_err(),
            "benchmark already started"
        );
        assert_eq!(network.snapshot_slots.available_permits(), 4);
    }

    #[cfg(all(feature = "snapshot-bench", feature = "raft-guarded-writes"))]
    #[tokio::test]
    async fn benchmark_slots_enforce_the_configured_capacity() {
        for limit in [1, 2, 4] {
            let network = OmniNetwork::default();
            let peer = network.clone().new_client(2, &OmniNode::default()).await;
            let _events = network.benchmark_snapshot_sends(limit).unwrap();
            let slots = &peer.network.snapshot_slots;
            let mut held: Vec<_> = (0..limit).map(|_| slots.try_acquire().unwrap()).collect();
            let extra = slots.acquire();
            tokio::pin!(extra);
            tokio::select! {
                biased;
                result = &mut extra => panic!("unexpected extra permit: {result:?}"),
                () = std::future::ready(()) => {}
            }
            drop(held.pop().unwrap());
            let permit = tokio::time::timeout(Duration::from_secs(2), extra)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(slots.available_permits(), 0);
            drop(permit);
            drop(held);
            assert_eq!(slots.available_permits(), limit);
        }
    }

    #[tokio::test]
    async fn cancelled_snapshot_does_not_take_a_send_slot() {
        let network = OmniNetwork::default();
        #[cfg(all(feature = "snapshot-bench", feature = "raft-guarded-writes"))]
        let events = network
            .benchmark_snapshot_sends(SNAPSHOT_SEND_LIMIT)
            .unwrap();
        let mut peer = network.clone().new_client(2, &OmniNode::default()).await;
        assert!(Arc::ptr_eq(
            &network.snapshot_slots,
            &peer.network.snapshot_slots
        ));
        let slots = network.snapshot_slots.clone();
        let occupied = slots
            .acquire_many(u32::try_from(SNAPSHOT_SEND_LIMIT).unwrap())
            .await
            .unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let send = peer.full_snapshot(
            openraft::Vote::new_committed(1, 1),
            openraft::Snapshot {
                meta: openraft::SnapshotMeta::default(),
                snapshot: Box::new(crate::raft_impl::SnapshotData::new(vec![0; 8])),
            },
            async move { rx.await.unwrap() },
            RPCOption::new(Duration::from_secs(1)),
        );
        tokio::pin!(send);
        tokio::select! {
            biased;
            result = &mut send => panic!("send bypassed the queue: {result:?}"),
            () = std::future::ready(()) => {}
        }
        assert_eq!(RAFT_SNAPSHOT_WAITING.get(), 1);
        tx.send(ReplicationClosed::new("term ended")).unwrap();
        let result = tokio::time::timeout(Duration::from_secs(2), send)
            .await
            .unwrap();
        assert!(matches!(result, Err(StreamingError::Closed(_))));
        assert_eq!(RAFT_SNAPSHOT_WAITING.get(), 0);
        drop(occupied);
        assert_eq!(slots.available_permits(), SNAPSHOT_SEND_LIMIT);
        #[cfg(all(feature = "snapshot-bench", feature = "raft-guarded-writes"))]
        assert!(matches!(
            events.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ));
    }

    #[cfg(feature = "raft-guarded-writes")]
    mod probes {
        use super::*;
        use std::io::{Error, ErrorKind};
        use tokio::net::TcpListener;

        #[test]
        fn only_known_transport_outages_qualify() {
            for kind in [
                ErrorKind::TimedOut,
                ErrorKind::ConnectionRefused,
                ErrorKind::ConnectionReset,
                ErrorKind::ConnectionAborted,
                ErrorKind::NetworkUnreachable,
                ErrorKind::HostUnreachable,
            ] {
                assert!(transport_outage(&Error::from(kind)), "{kind:?}");
            }
            for kind in [
                ErrorKind::Other,
                ErrorKind::InvalidData,
                ErrorKind::PermissionDenied,
                ErrorKind::UnexpectedEof,
            ] {
                assert!(!transport_outage(&Error::from(kind)), "{kind:?}");
            }
        }

        #[tokio::test]
        async fn refused_connection_and_silent_peer_are_unavailable() {
            let net = OmniNetwork::default();
            let socket = tokio::net::TcpSocket::new_v4().unwrap();
            socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
            let node = OmniNode::new(socket.local_addr().unwrap());
            assert_eq!(
                net.probe_guarded_entries(2, &node, GuardedCapability::Writes)
                    .await,
                GuardedProbe::Unavailable
            );
            let _silent = socket.listen(1).unwrap();
            assert_eq!(
                net.probe_guarded_entries(2, &node, GuardedCapability::Writes)
                    .await,
                GuardedProbe::Unavailable
            );
        }

        #[tokio::test]
        async fn certificate_with_wrong_peer_name_is_rejected() {
            use rustls::pki_types::PrivatePkcs8KeyDer;
            let _ = rustls::crypto::ring::default_provider().install_default();
            let key = rcgen::KeyPair::generate().unwrap();
            let cert = rcgen::CertificateParams::new(vec!["other.invalid".to_owned()])
                .unwrap()
                .self_signed(&key)
                .unwrap();
            let net =
                OmniNetwork::new_tls("test", Some(cert.pem().as_bytes()), None, false).unwrap();
            let conf = rustls::ServerConfig::builder()
                .with_no_client_auth()
                .with_single_cert(
                    vec![cert.der().clone()],
                    PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
                )
                .unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let peer = OmniNode::new(listener.local_addr().unwrap());
            let server = tokio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                let mut socket = stream.into_std().unwrap();
                tokio::task::spawn_blocking(move || {
                    socket.set_nonblocking(false).unwrap();
                    socket
                        .set_read_timeout(Some(Duration::from_secs(4)))
                        .unwrap();
                    let mut tls = rustls::ServerConnection::new(Arc::new(conf)).unwrap();
                    tls.complete_io(&mut socket)
                        .expect_err("client accepted the wrong certificate");
                })
                .await
                .unwrap();
            });
            assert_eq!(
                net.probe_guarded_entries(2, &peer, GuardedCapability::Writes)
                    .await,
                GuardedProbe::Rejected
            );
            tokio::time::timeout(Duration::from_secs(5), server)
                .await
                .unwrap()
                .unwrap();
        }
    }
}
