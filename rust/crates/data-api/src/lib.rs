#![forbid(unsafe_code)]

//! Tonic gRPC service and data-plane handlers for `rtdb.data.v1` (byte-table data, holds,
//! changes, `changes_many`, erase, and census) driven through `rtdb-session` ports (Pass N §3.3).

pub mod adapter;
pub mod decode;
pub mod service;

pub use adapter::{
    AdapterChangesRoute, AdapterEraseRoute, AdapterHandoffHook, AdapterHandoffRoute,
    AdapterHoldRoute, AdapterIngress, AdapterRead, AdapterReadCall, AdapterRoute, AdapterServer,
    AdapterSubmitRoute, AdapterWriteCall, ErasePreflight, HandedOff, NodeChanges, NodeErase,
    NodeHandoff, NodeHold, NodeRead, NodeSubmit, RequestOrigin, ResidentAttachment, WriterPurpose,
    WriterTarget,
};
pub use decode::{
    DecodedChangesMany, DecodedChangesManyEntry, DecodedDatabaseId, DecodedTable,
    MAX_CHANGES_MANY_ENTRIES,
};
pub use service::{DATA_SERVICE_NAME, DataPort, DataService, data_capabilities};
