//! Where a request came from, as the listener proved it (Pass N §2 `ConnectionProof`, §3.3).
//!
//! The accept loop records the [`RequestOrigin`] once.
//! Every multiplexed call reads it from its request extensions.

use std::net::SocketAddr;

use rtdb_crypto::ConnectionProof;

/// A gateway's request marker: its value is `forward` when the gateway routes the call's answers, so each answer is
/// fenced by a routed cutoff, and the response carries that cutoff under the same name.
pub const GATEWAY_ANSWER_DEADLINE_HEADER: &str = "x-rtdb-answer-deadline";
/// The gateway's confirmation, as the value of [`GATEWAY_ANSWER_DEADLINE_HEADER`], that the call has an isolated socket.
pub const ISOLATED_WATCH_FORWARD: &str = "isolated-watch";

/// The transport facts admission reads: the key the TLS handshake proved, the peer address, and whether a pool
/// member relayed the connection on behalf of its client.
#[derive(Clone, Copy, Debug, Default)]
pub struct RequestOrigin {
    pub proof: ConnectionProof,
    pub remote: Option<SocketAddr>,
    pub relayed: bool,
}
