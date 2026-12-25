#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod boundary;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod coverage;
mod event_revision;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod install;
mod transaction;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod relation;
mod rows;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod section_mark;
mod state;

pub use boundary::Boundary;
pub use rows::{IndexBatch, LiveRelation, LiveRowLineage, LiveRowProof, RowSource, receipt_horizon};
pub use state::{
    BlockPages, FrozenLive, LiveBatch, LiveIndex, LiveTable, LocatedRows,
    SqlIndexEdit, SqlTable, StagedWrite, TableWrite, document_type_bytes, identical_types,
};

pub(crate) use state::absorbs_column_types;

pub use transaction::{TransactionBase, TransactionBuffer, row_iid, sql_cell, sql_place, sql_place_key, sql_placed};

/// Evidence for one unflushed segment within the requested cut.
pub(crate) enum LiveSectionRead<'a> {
    Held(&'a rtdb_index::section::HeadSection),
    Missing(&'a LiveTable),
}
