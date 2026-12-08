//! Where a request came from, as the listener proved it (Pass N §2 `ConnectionProof`, §3.3).
//!
//! The accept loop that owns a connection records its [`Connection`] once; every call multiplexed on it reads the
//! same value from its request extensions, whatever protocol serves the call.

use std::{net::SocketAddr, sync::Arc};

use rtdb_cell::database_handle::delivery::egress::ConnectionEgress;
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

/// One accepted connection: its origin, and the answer-egress fence every call on it admits its delivery grants to.
#[derive(Clone)]
pub struct Connection {
    pub origin: RequestOrigin,
    pub egress: Arc<ConnectionEgress>,
}
