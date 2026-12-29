//! Payload-free evidence returned by row lookups on a held head.

use rtdb_domain::cell::Cell;
use rtdb_fold_core::erasure::EraseMark;
use rtdb_storage_encoding::{id::TableRef, value::Value};
use rtdb_value::error::Result;
use crate::history::{MaskedGroup, MaskedRow};

/// The typed decoding of a stored row version into a grouped kept total's payload-free group (SHARD-v2 R44): what the row
/// contributes to `projection`'s ordered place, group and sums, read only from the fields its table's birth declaration
/// leaves uncovered. A staged projection can read the columns that its stage `added`. A count-only projection answers `None`.
/// The stored typed row encoding lives above this crate, so the caller that captures the evidence supplies it.
pub trait StoredKeptGroups: Send + Sync {
    #[allow(clippy::too_many_arguments)]
    fn group(
        &self, defined: &rtdb_schema::model::Defined, projection: &rtdb_index::projection::Projection,
        added: &[rtdb_schema::model::ColumnDef], key: &[u8],
        valid: rtdb_value::time::Interval, version: rtdb_index::projection::VersionId,
        cells: &rtdb_storage_encoding::ordered::StructFields<Value>,
    ) -> Result<Option<rtdb_index::kept_total::KeptGroup>>;
}

/// What a head still tells of a row that an inherited mask ends.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RowEvidence {
    /// The head shows no such row, or no total of its table can count it.
    Uncounted,
    /// A total can count the row, but the erase job has already emptied its image, so nothing tells which count it had.
    Gone,
    Held(RowLookup),
}

/// The evidence of the rows that inherited masks end.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MaskedEvidence {
    pub rows: Vec<MaskedRow>,
    /// The rows whose image is gone ([`RowEvidence::Gone`]).
    pub gone: u64,
    /// The rows that were not looked up, because the evidence before them filled the room.
    pub unread: u64,
}

/// What a head holds of one row, without its content.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowLookup {
    /// The visible version.
    pub version: EraseMark,
    /// The row's cell.
    pub cell: Cell,
    /// The row's logical place.
    pub place: Vec<u8>,
    /// The row's admitted expiry deadline in microseconds, `None` where its table does not expire or the row has none.
    pub deadline: Option<i64>,
    /// The total sections that keep the row's count after the erase, by projection identity.
    pub projections: Vec<[u8; 32]>,
    /// The payload-free group of each grouped projection among `projections`.
    pub groups: Vec<MaskedGroup>,
}

/// The address of one row an erase ends at its owner without a row effect naming it (SHARD-v2 R73): its table and typed storage
/// key, which locate the change interests whose selection holds it. No content.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ErasedRow {
    pub table: TableRef,
    pub key: Vec<u8>,
}
