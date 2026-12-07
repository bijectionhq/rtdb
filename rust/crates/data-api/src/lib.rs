#![forbid(unsafe_code)]

//! Tonic gRPC service for `rtdb.data.v1` (byte-table data, holds, changes, `changes_many`,
//! erase, and census) driven exclusively through `rtdb-session` ports (Pass N §3.3).
//!
//! Wire messages come from `rtdb-wire`; input validation happens once in `TryFrom<proto>`
//! decode (`decode`); errors render solely through `rtdb_wire::error_codec::status_from_anomaly`
//! with `rtdb-error-bin` always present (Amendment 9).

pub mod decode;
pub mod service;

pub use decode::{
    DecodedChangesMany, DecodedChangesManyEntry, DecodedDatabaseId, DecodedTable,
    MAX_CHANGES_MANY_ENTRIES,
};
pub use service::{DATA_SERVICE_NAME, DataPort, DataService, data_capabilities};
