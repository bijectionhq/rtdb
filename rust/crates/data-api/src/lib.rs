#![forbid(unsafe_code)]

//! Tonic gRPC service and data-plane handlers for `rtdb.data.v1` (typed-table reads, submits, holds, the typed change
//! feed, erase status, and census) driven through `rtdb-session` ports (Pass N §3.3).

pub mod adapter;
pub mod decode;
pub mod service;

pub use adapter::{
    AdapterChangesRoute, AdapterEraseRoute, AdapterHandoffHook, AdapterHandoffRoute,
    AdapterHoldRoute, AdapterIngress, AdapterRead, AdapterReadCall, AdapterRoute, AdapterServer,
    AdapterSubmitRoute, AdapterWriteCall, HandedOff, NodeChanges, NodeErase,
    NodeHandoff, NodeHold, NodeRead, NodeSubmit, RequestOrigin, WriterPurpose,
    WriterTarget,
};
pub use decode::{DecodedDatabaseId, DecodedTable};
pub use service::{DATA_SERVICE_NAME, DataPort, DataService, data_capabilities};
