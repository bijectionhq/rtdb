//! What a codec answers for a message that it refuses: a code, a text, the bytes of a refusal and the typed error beside them.
//!
//! A process that speaks gRPC sends this answer, so there it is the status of gRPC. A process that does not links no gRPC, so
//! there it is a value of the same parts. One build has one of the two, and a codec names neither.

#[cfg(feature = "grpc")]
pub use crate::grpc::{anomaly, anomaly_with_details, decode_status_anomaly};
#[cfg(feature = "grpc")]
pub use tonic::{Code, Status};

#[cfg(any(not(feature = "grpc"), all(verus_keep_ghost, feature = "verus")))]
mod plain;
#[cfg(not(feature = "grpc"))]
pub use plain::{Code, Status, anomaly, anomaly_with_details, decode_status_anomaly};
