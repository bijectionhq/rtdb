//! The native RTDB gRPC service and client.

pub fn cursor_expired() -> tonic::Status {
    rtdb_wire::grpc::anomaly(Anomaly::from_code(
        rtdb_database::errors::CURSOR_EXPIRED,
        "Resume from a fresh query",
    ))
}

mod changes;
pub mod client;
pub mod key_births;
pub mod query;
pub mod replica;
pub mod session_service;

pub use client::NativeClient;
pub use key_births::{KeyBirths, KeyOrigin, OriginalReceipt};
pub use replica::{ExactReplicaAttachment, ExactReplicaRead, ExactReplicaResolver, ExactReplicaTarget};
pub use session_service::{MAX_MESSAGE_BYTES, NativeCall, NativeService, Output};

use rtdb_value::error::Anomaly;
use rtdb_wire::session::v1::{Capabilities, Feature, ServiceLimits};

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

/// The typed `rtdb.session.v1.Capabilities` of `rtdb.v1`: the features it serves and the limits it enforces.
pub fn native_capabilities() -> Capabilities {
    Capabilities {
        features: vec![
            Feature::ExactRead as i32,
            Feature::ChangesProgressOnly as i32,
            Feature::ChangesAppliedPositions as i32,
        ],
        limits: Some(ServiceLimits {
            max_page_rows: MAX_PAGE_ROWS,
            max_change_groups: MAX_CHANGE_GROUPS,
            max_wait_millis: u64::try_from(MAX_WAIT.as_millis()).unwrap_or(u64::MAX),
            min_key_bytes: crate::transact::MIN_KEY_BYTES as u32,
            max_key_bytes: crate::transact::MAX_KEY_BYTES as u32,
            max_row_deadlines: 0,
        }),
    }
}
