#![forbid(unsafe_code)]

//! Tonic gRPC service for `rtdb.cell.v1` (lifecycle, grant roots, pool watch/feed, heads,
//! seals-after, fork-filter opening, serving scope, deployments) driven exclusively through
//! `rtdb-cell` ports with constructor-injected collaborators and zero `OnceLock`s (Pass N §3.3, I09-52).

pub mod decode;
pub mod heads;
pub mod service;

pub use decode::{
    DecodedCellDatabaseId, DecodedForkFilterOpeningRequest, DecodedHeadsRequest,
    MAX_HEADS_QUERIES,
};
pub use heads::{CellHeadsCollaborators, NodeHeads};
pub use service::{CELL_SERVICE_NAME, CellPort, CellService, cell_capabilities};
