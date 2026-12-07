#![recursion_limit = "256"]
mod auth;
pub mod capabilities;
mod config;
mod execute;
mod actions;
pub mod ingest;
mod upload;
mod metadata;
mod protocol;
mod server;
mod service;
pub mod sessions;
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

pub use capabilities::flight_sql_capabilities;
pub use config::{ExactReplicaAttachment, ExactReplicaRead, ExactReplicaResolver, FORWARDED_PEER_HEADER, FlightConfig, FlightPeerVerifier};
pub use ingest::IngestMode;
pub use server::{FlightEgress, FlightEgressIo, ServerDriver, ServerHandle, ServerStatus};
pub use sessions::{FlightSessionKeyring, FlightSessionSweeper, FlightSessions};

/// Private Flight gateway request marker and response cutoff.
pub const GATEWAY_ANSWER_DEADLINE_HEADER: &str = "x-rtdb-answer-deadline";
/// The gateway's private confirmation that this request has an isolated socket.
pub const ISOLATED_WATCH_FORWARD: &str = "isolated-watch";

mod v1;
mod trace_scope;
#[cfg(feature = "multi")]
mod admin;
#[cfg(feature = "multi")]
mod root_admin;
#[cfg(feature = "multi")]
pub use root_admin::serve_root_admin;
