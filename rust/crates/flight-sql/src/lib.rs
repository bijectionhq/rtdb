#![recursion_limit = "256"]
#[cfg(feature = "multi")]
mod adapter;
#[cfg(feature = "multi")]
pub use adapter::{
    AdapterCall, AdapterEraseRoute, AdapterHandoffHook, AdapterHandoffRoute, AdapterHeadsRoute, AdapterHoldRoute, AdapterLifecycleRoute, AdapterRead, AdapterReadDelivery,
    AdapterChangesRoute, AdapterRoute, AdapterSubmitRoute, HandedOff, NodeChanges, NodeErase, NodeHandoff, NodeHold, NodeRead, NodeSubmit,
};
mod auth;
mod config;
mod error;
mod execute;
mod actions;
mod upload;
mod lease;
mod metadata;
mod protocol;
mod server;
mod service;
mod state;
mod store_release;
mod ticket;
mod wire;
#[cfg(all(test, feature = "multi"))]
mod dst;
#[cfg(all(test, feature = "multi"))]
#[path = "../tests/support/client.rs"]
mod flight_client;
#[cfg(feature = "multi")]
mod follower;
#[cfg(feature = "multi")]
pub use follower::NativeFollowerAssignment;

pub use config::{EXACT_FAILOVER_PRINCIPAL_HEADER, ExactReplicaAttachment, ExactReplicaResolver, FORWARDED_PEER_HEADER, FlightConfig, FlightPeerVerifier, WitnessedClocks, TimedStoreClocks, TimedStoreWriter};
#[cfg(all(feature = "multi", any(test, feature = "testing")))]
pub use config::StoreReplyPollGate;
pub use server::{FlightEgress, FlightEgressIo, ServerDriver, ServerHandle, ServerStatus};
pub use service::store_drain::{REQUEST_STORE_DRAIN_HEADER, STORE_DRAIN_PROOF_HEADER};
pub use store_release::{HEADER as STORE_RELEASE_HEADER, LINKED_RELEASE as LINKED_STORE_RELEASE};

/// Private Flight gateway request marker and response cutoff.
pub const GATEWAY_ANSWER_DEADLINE_HEADER: &str = "x-rtdb-answer-deadline";
/// Request an isolated gateway-to-writer transport for a retained Store Watch.
pub const RETAINED_STORE_WATCH_HEADER: &str = "x-rtdb-retained-watch";
/// The gateway's private confirmation that this request has an isolated socket.
pub const ISOLATED_WATCH_FORWARD: &str = "isolated-watch";

mod v1;
mod trace_scope;
#[cfg(feature = "multi")]
mod admin;
#[cfg(feature = "multi")]
pub use admin::{DeploymentAdminAction, DeploymentAdminAuthority, DeploymentLifecycle};
pub use v1::custody::CustodyProviderRoute;
pub use v1::{STORE_API, STORE_SCOPED_GRANTS_FEATURE};

pub mod rtdb {
    pub mod v1 {
        include!(concat!(env!("OUT_DIR"), "/rtdb.v1.rs"));
    }
    pub mod store {
        pub mod v1 {
            include!(concat!(env!("OUT_DIR"), "/rtdb.store.v1.rs"));
        }
    }
    pub mod admin {
        pub mod v1 {
            include!(concat!(env!("OUT_DIR"), "/rtdb.admin.v1.rs"));
        }
    }
}
