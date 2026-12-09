#![forbid(unsafe_code)]

//! The tonic gRPC services `rtdb.cell.v1.Cell` and `rtdb.admin.v1.Admin` and the cell-plane handlers behind them
//! (lifecycle, grant roots, the watch session and pool feed, heads, seals-after, fork-filter opening, serving scope,
//! deployments), driven through `rtdb-cell` ports (Pass N §3.3, I09-52).

pub mod adapter;
pub mod admin;
pub mod decode;
pub mod heads;
pub mod lifecycle;
pub mod protocol;
pub mod purge_seal;
pub mod root_admin;
pub mod routes;
pub mod row_due;
pub mod service;
#[cfg(test)]
pub(crate) mod test_support;

pub use decode::{
    DecodedCellDatabaseId, DecodedForkFilterOpeningRequest, DecodedHeadsRequest,
    MAX_HEADS_QUERIES,
};
pub use admin::{AdminClient, AdminRoutes, AdminService, admin_paths};
pub use heads::collaborators::CellHeadsCollaborators;
pub use heads::route::{HeadsRoute, NodeHeads};
pub use root_admin::serve_root_admin;
pub use routes::{AdapterHeadsRoute, AdapterLifecycleRoute};
pub use service::{CellRoutes, CellService};
