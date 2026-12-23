//! Installed heads, catalog pages, and snapshots of the live and persisted index.

#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]

mod byte_bound;
pub mod derived_kinds;
pub mod catalog;
pub mod census;
pub mod erasure;
pub mod errors;
pub mod head;
mod head_extension;
pub mod history;
pub mod index;
pub mod live;
pub mod meta;
mod partition;
pub mod persisted;
pub mod durable_roots;
pub mod read;
mod row_address;
pub mod sections;
pub mod side_index_stage;
pub mod sketch;
pub mod typed_definition;

/// The `rtdb.fold` messages: rtdb-tx's outcome family carries a declared schema's column types as
/// [`proto::LogicalFields`] ([`history::logical_fields`]).
pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/rtdb.fold.rs"));
}

mod schemas {
    include!(concat!(env!("OUT_DIR"), "/schemas.rs"));
}
pub mod snapshot;
pub mod table_history;
#[cfg(test)]
mod live_index_tests;
#[cfg(test)]
mod transaction_tests;

pub use head::{AppliedFrontier, HeadState, IndexRows};
pub use head_extension::{BaseHead, HeadExtension};
pub use partition::{PartitionState, PartitionValue, PreparedWrite};

pub mod scoped_hold;

