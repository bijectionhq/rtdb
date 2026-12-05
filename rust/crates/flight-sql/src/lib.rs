#![recursion_limit = "256"]
mod auth;
mod config;
mod execute;
mod actions;
mod upload;
mod metadata;
mod protocol;
mod server;
mod service;
mod state;
mod ticket;
#[cfg(all(test, feature = "multi"))]
mod dst;
#[cfg(all(test, feature = "multi"))]
#[path = "../tests/support/client.rs"]
mod flight_client;
#[cfg(feature = "multi")]
mod follower;
#[cfg(feature = "multi")]
pub use follower::NativeFollowerAssignment;

pub use config::{EXACT_FAILOVER_PRINCIPAL_HEADER, ExactReplicaAttachment, ExactReplicaRead, ExactReplicaResolver, FORWARDED_PEER_HEADER, FlightConfig, FlightPeerVerifier, WitnessedClocks, TimedStoreClocks, TimedStoreWriter};
#[cfg(all(test, feature = "multi"))]
pub use config::StoreReplyPollGate;
pub use server::{FlightEgress, FlightEgressIo, ServerDriver, ServerHandle, ServerStatus};
pub use service::store_drain::{REQUEST_STORE_DRAIN_HEADER, STORE_DRAIN_PROOF_HEADER};

/// Private Flight gateway request marker and response cutoff.
pub const GATEWAY_ANSWER_DEADLINE_HEADER: &str = "x-rtdb-answer-deadline";
/// The gateway's private confirmation that this request has an isolated socket.
pub const ISOLATED_WATCH_FORWARD: &str = "isolated-watch";

mod v1;
#[path = "v1/store.rs"]
mod store;
mod trace_scope;
#[cfg(feature = "multi")]
mod admin;
#[cfg(feature = "multi")]
mod root_admin;
#[cfg(feature = "multi")]
pub use root_admin::serve_root_admin;
pub use v1::custody::CustodyProviderRoute;
