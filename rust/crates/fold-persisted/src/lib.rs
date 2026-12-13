//! Installed heads, catalog pages, and snapshots of the live and persisted index.

#![forbid(unsafe_code)]
#![deny(clippy::disallowed_methods)]

pub mod derived;
pub mod catalog;
pub mod census;
pub mod cow_tree;
pub mod errors;
pub mod exact_mirror;
pub mod head;
mod head_extension;
pub mod history;
pub mod index;
pub mod io;
pub mod ledger;
pub mod live;
pub mod meta;
mod partition;
pub mod persisted;
pub mod durable_roots;
pub mod read;
pub mod row_deadlines;
#[cfg(test)]
mod row_address;
pub mod sections;
pub mod sketch;
pub mod typed_definition;

/// The `rtdb.fold` messages: rtdb-tx's outcome family carries a declared schema's column types as
/// [`proto::LogicalFields`] ([`history::logical_fields`]).
pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/rtdb.fold.rs"));

    /// `rtdb.fold.catalog`: a table's publication record and each trie's catalog entry.
    pub mod catalog {
        include!(concat!(env!("OUT_DIR"), "/rtdb.fold.catalog.rs"));
    }
}

mod schemas {
    include!(concat!(env!("OUT_DIR"), "/schemas.rs"));
}
pub mod snapshot;
pub mod table_history;
#[cfg(test)]
mod transaction_tests;

pub use head::{HeadState, IndexRows};
pub use head_extension::{BaseHead, ErasureCatalogRoot, HeadExtension, HeadRestore, SuccessorLineage};
pub use partition::{PartitionState, PartitionValue, PreparedWrite};

/// The table registry lookup used to address folded rows.
pub trait TableOids {
    fn oid(&self, table: &rtdb_value::id::TableRef) -> Option<u32>;
    fn table_of(&self, oid: u32) -> Option<&rtdb_value::id::TableRef>;
}

pub mod scoped_hold;

