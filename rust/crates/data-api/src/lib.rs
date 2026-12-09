#![recursion_limit = "256"]
#![forbid(unsafe_code)]

//! Tonic gRPC service and data-plane handlers for `rtdb.data.v1` (typed-table reads, submits, holds, the typed change
//! feed, erase status, and census) driven through `rtdb-session` ports (Pass N §3.3).

pub mod adapter;
pub mod decode;
pub mod service;
#[cfg(test)]
pub(crate) mod test_support;
pub mod errors;

pub use adapter::{AdapterIngress, ReaderTarget, WriterPurpose, WriterTarget};
pub use decode::{DecodedDatabaseId, DecodedTable};
pub use service::{DataRoutes, DataService, MAX_MESSAGE_BYTES, PoolData};
