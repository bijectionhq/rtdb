//! Installed heads, catalog pages, and snapshots of the live and persisted index.

#![forbid(unsafe_code)]
#![deny(clippy::disallowed_methods)]

pub mod artefact;
pub mod artefact_contracts;
pub mod catalog;
pub mod census;
pub mod cow_tree;
pub mod exact_mirror;
pub mod head;
pub mod history;
pub mod inventory;
pub mod io;
pub mod ledger;
pub mod live;
pub mod meta;
pub mod pages;
mod partition;
pub mod persisted;
pub mod placed_roots;
pub mod read;
pub mod root_metadata;
pub mod row_deadlines;
#[cfg(test)]
mod row_address;
pub mod search;
pub mod sketch;
pub mod snapshot;
pub mod store;
pub mod table_catalog;
pub mod table_history;
#[cfg(test)]
mod transaction_tests;

pub use head::HeadState;
pub use partition::{PartitionState, PartitionValue, PreparedWrite, TrieCollection};

/// The table registry lookup used to address folded rows.
pub trait TableOids {
    fn oid(&self, table: &rtdb_value::id::TableRef) -> Option<u32>;
    fn table_of(&self, oid: u32) -> Option<&rtdb_value::id::TableRef>;
}

pub mod custody_release;

pub mod erase_predicate;

pub mod scoped_hold;

pub mod range_evidence;

pub mod store_writer;

pub mod valid_time;

pub mod dependent_custody;

pub mod ranked_build;
