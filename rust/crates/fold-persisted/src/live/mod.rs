#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod boundary;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod coverage;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod event_revision;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod install;
pub(crate) mod transaction;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod relation;
mod rows;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod section_mark;
mod state;

pub use boundary::Boundary;
pub use rows::{BatchHeaders, CompactBinaryList, CompactCellRef, IndexBatch, LiveRelation, RowSource, receipt_horizon};
pub(crate) use rows::PutEvent;
pub use state::{
    BlockPages, FrozenLive, LiveBatch, LiveIndex, LivePutCounts, LivePutOrder, LiveTable, LocatedRows, PagePuts,
    SqlIndexEdit, SqlTable, StagedWrite, TableWrite, document_type_bytes, identical_types,
};

pub(crate) use state::absorbs_column_types;

pub use transaction::{PutDocument, TransactionBase, TransactionBuffer, row_iid, sql_cell, sql_place, sql_place_key, sql_placed};

/// Evidence for one unflushed segment within the requested cut.
pub(crate) enum LiveSectionRead<'a> {
    Held(&'a rtdb_index::section::HeadSection),
    Missing(&'a LiveTable),
}
