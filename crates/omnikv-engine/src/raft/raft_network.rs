use openraft::error::{InstallSnapshotError, NetworkError, RPCError, RaftError};
use openraft::network::{RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};

use crate::raft_impl::{OmniNode, OmniTypeConfig};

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
pub(crate) enum GuardedProbe {
    Supported,
    Unavailable,
    Rejected,
}

#[cfg(feature = "raft-guarded-writes")]
fn peer_unavailable(error: &reqwest::Error) -> bool {
    use std::error::Error;
    use std::io::ErrorKind;

    if error.is_timeout() {
        return true;
    }
    // A connection error can also be a failed TLS verification.
    let mut cause = error.source();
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
    auth_token: String,
    tls: bool,
}

impl Default for OmniNetwork {
    fn default() -> Self {
        Self::new(crate::config::DEV_RAFT_AUTH_TOKEN)
    }
}

impl OmniNetwork {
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
            auth_token,
            tls,
        })
    }
}

pub struct OmniNetworkConnection {
    client: reqwest::Client,
    target: OmniNode,
    auth_token: String,
    tls: bool,
}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "openraft's storage/network traits declare async fns; the storage and network adapters are synchronous internally and async is required by the trait signatures."
)]
impl RaftNetworkFactory<OmniTypeConfig> for OmniNetwork {
    type Network = OmniNetworkConnection;

    async fn new_client(&mut self, _target: u64, node: &OmniNode) -> Self::Network {
        OmniNetworkConnection {
            client: self.client.clone(),
            target: node.clone(),
            auth_token: self.auth_token.clone(),
            tls: self.tls,
        }
    }
}

impl RaftNetwork<OmniTypeConfig> for OmniNetworkConnection {
    async fn append_entries(
        &mut self,
        req: AppendEntriesRequest<OmniTypeConfig>,
        _option: openraft::network::RPCOption,
    ) -> Result<AppendEntriesResponse<u64>, RPCError<u64, OmniNode, RaftError<u64>>> {
        let scheme = if self.tls { "https" } else { "http" };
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
            .client
            .post(&url)
            .header("x-omnikv-raft-auth", &self.auth_token)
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

    async fn install_snapshot(
        &mut self,
        req: InstallSnapshotRequest<OmniTypeConfig>,
        _option: openraft::network::RPCOption,
    ) -> Result<
        InstallSnapshotResponse<u64>,
        RPCError<u64, OmniNode, RaftError<u64, InstallSnapshotError>>,
    > {
        let scheme = if self.tls { "https" } else { "http" };
        let url = format!("{scheme}://{}/raft/snapshot", self.target.addr);
        let resp = self
            .client
            .post(&url)
            .header("x-omnikv-raft-auth", &self.auth_token)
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

    async fn vote(
        &mut self,
        req: VoteRequest<u64>,
        _option: openraft::network::RPCOption,
    ) -> Result<VoteResponse<u64>, RPCError<u64, OmniNode, RaftError<u64>>> {
        let scheme = if self.tls { "https" } else { "http" };
        let url = format!("{scheme}://{}/raft/vote", self.target.addr);
        let resp = self
            .client
            .post(&url)
            .header("x-omnikv-raft-auth", &self.auth_token)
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
