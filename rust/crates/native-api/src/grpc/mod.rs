//! The native RTDB gRPC service and client.

pub fn cursor_expired() -> tonic::Status {
    rtdb_wire::grpc::anomaly(Anomaly::from_code(
        rtdb_database::errors::CURSOR_EXPIRED,
        "Resume from a fresh query",
    ))
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod capabilities_step;
mod changes;
pub mod client;
pub mod query;
pub mod replica;
mod request_codec;
pub mod session_service;

pub use client::NativeClient;
pub use replica::{ExactReplicaAttachment, ExactReplicaRead, ExactReplicaResolver, ExactReplicaTarget};
pub use session_service::{MAX_MESSAGE_BYTES, NativeCall, NativeService, Output};

use rtdb_value::error::Anomaly;
use rtdb_wire::session::v1::{Capabilities, EffectiveCapabilities, Feature, ServiceLimits};

use session_service::{MAX_CHANGE_GROUPS, MAX_PAGE_ROWS, MAX_WAIT};

/// gRPC paths of `rtdb.v1.Rtdb`.
pub mod native_paths {
    pub const SERVICE: &str = "rtdb.v1.Rtdb";
    pub const CAPABILITIES: &str = "/rtdb.v1.Rtdb/Capabilities";
    pub const QUERY: &str = "/rtdb.v1.Rtdb/Query";
    pub const TRANSACT: &str = "/rtdb.v1.Rtdb/Transact";
    pub const TX_STATUS: &str = "/rtdb.v1.Rtdb/TxStatus";
    pub const CHANGES: &str = "/rtdb.v1.Rtdb/Changes";
}

/// The typed `rtdb.session.v1.Capabilities` of `rtdb.v1`: the features it serves, the limits it enforces and what
/// `caller` may do.
pub fn native_capabilities(caller: EffectiveCapabilities) -> Capabilities {
    let changes = capabilities_step::change_features(
        Feature::ChangesProgressOnly as i32, Feature::ChangesAppliedPositions as i32,
    );
    let (max_page_rows, max_change_groups) = capabilities_step::page_limits(MAX_PAGE_ROWS, MAX_CHANGE_GROUPS);
    let (min_key_bytes, max_key_bytes) = capabilities_step::key_bounds(
        crate::transact::MIN_KEY_BYTES, crate::transact::MAX_KEY_BYTES,
    );
    Capabilities {
        features: capabilities_step::features(Feature::ExactRead as i32, changes).into(),
        limits: Some(ServiceLimits {
            max_page_rows, max_change_groups,
            max_wait_millis: capabilities_step::wait_millis(MAX_WAIT.as_millis()),
            min_key_bytes, max_key_bytes,
            max_row_deadlines: capabilities_step::row_deadlines(),
        }),
        caller: Some(caller),
    }
}
