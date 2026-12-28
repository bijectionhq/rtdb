//! SQL statement execution for the RTDB gRPC service.

pub fn cursor_expired() -> tonic::Status {
    rtdb_wire::grpc::anomaly(Anomaly::from_code(
        rtdb_adapter_feeds::errors::CURSOR_EXPIRED,
        "Resume from a fresh query",
    ))
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod capabilities_step;
mod changes;
pub mod query;
pub mod replica;
pub mod session_service;

pub use replica::{ExactReplicaAttachment, ExactReplicaRead, ExactReplicaResolver, ExactReplicaTarget};
pub use session_service::{NativeCall, NativeService, Output};

use rtdb_value::error::Anomaly;
use rtdb_adapter_api::v1::Capabilities;
use rtdb_wire::session::v1::{Feature, ServiceLimits};

use session_service::{MAX_CHANGE_GROUPS, MAX_WAIT};

/// Session features and limits served by this node.
fn advertise_streams(offered: &mut Capabilities) {
    let changes = capabilities_step::change_features(
        Feature::ChangesProgressOnly as i32, Feature::ChangesAppliedPositions as i32,
    );
    let (max_page_rows, max_change_groups) = capabilities_step::page_limits(rtdb_storage_encoding::MAX_ANSWER_ROWS, MAX_CHANGE_GROUPS);
    let (min_key_bytes, max_key_bytes) = capabilities_step::key_bounds(
        crate::transact::MIN_KEY_BYTES, crate::transact::MAX_KEY_BYTES,
    );
    offered.stream_features = capabilities_step::features(Feature::ExactRead as i32, changes).into();
    offered.limits = Some(ServiceLimits {
        max_page_rows, max_change_groups,
        max_wait_millis: capabilities_step::wait_millis(MAX_WAIT.as_millis()),
        min_key_bytes, max_key_bytes,
    });
}
