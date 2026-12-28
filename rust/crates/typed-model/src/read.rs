#[cfg(feature = "execution")]
use rtdb_budget::admission::Admission;
use rtdb_value::timestamp::Timestamp;
use std::{collections::{BTreeMap, BTreeSet}, future::Future, sync::Arc};

use rtdb_storage_encoding::{coord::{TimedCut as Cut, Version}, index_key::KeyRange};
use rtdb_value::error::{Anomaly, Result};
use rtdb_domain::{
    cell::CellRange,
};
use sha2::{Digest, Sha256};

use rtdb_index::section::{IndexRead, SectionKey};
use rtdb_index_witness::witness::{DerivedFootprint, MembershipRange};
use crate::query_witness::RowEvidence;
use rtdb_index::lifecycle::SectionCoverage;
use crate::{
    filter::{Predicate, ValidSelect},
    query::{binding::before_request, Answer, Query, ReadFootprint, SectionCursor, Shape},
    seek::{self as index, Posting},
};
use rtdb_schema::model::{Row, TableDef, TableName};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod answer_charge;
pub use page_bytes::AnswerCharge;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod batch_cut;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod page_bytes;
mod page_cuts;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod point_ids;
#[cfg(feature = "arrow")]
pub mod arrow_answer;
#[cfg(feature = "arrow")]
pub mod arrow_rows;
pub mod primary;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod reader_reach;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod read_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod series_step;

#[cfg(feature = "execution")]
pub mod series;
mod work;

pub(crate) fn selects_address(
    predicate: &crate::filter::Predicate, ids: &std::collections::BTreeSet<Vec<u8>>, prefix: Option<&[u8]>,
    place: &[u8], id: &[u8],
) -> bool {
    let admitted = predicate.admits_place(place);
    let listed = series_step::asks_ids(admitted, prefix.is_some()) && ids.contains(id);
    series_step::selected_id(admitted, prefix.map(|p| id.starts_with(p)), listed)
}
pub use primary::{primary_order, primary_position};
#[cfg(feature = "arrow")]
pub use primary::{
    arrow_data_type, arrow_field, arrow_read_schema, arrow_read_schema_with_system_from,
    ARROW_ORIGIN, ARROW_ORIGIN_DATABASE, ARROW_SYSTEM_FROM, ARROW_TYPED_KEY, ColumnarRows,
};
pub use page_cuts::{CursorCut, CursorCuts};
pub(crate) use primary::check_cursor as check_primary_cursor;
pub use work::{AccessPath, ExactFallback, Executor, UNWITNESSED_READ_FEATURE};

/// An operation of a typed read at one cut.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Read {
    Query(Query),
    Describe { table: TableName },
}

impl From<Read> for Query {
    fn from(read: Read) -> Self {
        match read {
            Read::Query(query) => query,
            Read::Describe { table } => Self {
                predicate: Predicate { table, partition_in: BTreeSet::new(), partition_prefixes: BTreeSet::new(), valid: ValidSelect::All, filter: None },
                shape: Shape::Describe,
                staged: Default::default(),
                section_after: None,
            },
        }
    }
}

/// One logical row key and the R57 cell the pool binds it to at the read cut.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowCell {
    pub key: rtdb_schema::model::PrimaryKey,
    pub cell: u64,
}

impl RowCell {
    pub fn windows(rows: &[Self]) -> Vec<CellRange> {
        rows.iter().map(|row| CellRange {
            start: row.cell,
            end: row.cell.checked_add(1),
        }).collect::<BTreeSet<_>>().into_iter().collect()
    }
}

/// The catalog and keyed coverage selected by one typed query.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadBinding {
    pub tables: BTreeMap<TableName, u32>,
    pub windows: Vec<CellRange>,
    pub row_cells: Vec<RowCell>,
}

impl ReadBinding {
    pub fn coverage(bindings: &[Self]) -> (Vec<u32>, Vec<CellRange>) {
        let tables = bindings.iter().flat_map(|binding| binding.tables.values().copied())
            .collect::<BTreeSet<_>>().into_iter().collect();
        let windows = bindings.iter().flat_map(|binding| binding.windows.iter().copied()).collect::<BTreeSet<_>>();
        let windows = if read_step::coverage_is_unbounded(windows.is_empty(), windows.contains(&CellRange::ALL)) {
            vec![CellRange::ALL]
        } else {
            windows.into_iter().collect()
        };
        (tables, windows)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Described {
    pub def: TableDef,
    pub uncovered_fields: BTreeSet<String>,
    pub added: BTreeMap<String, u64>,
    pub staged: Vec<DescribedStage>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DescribedStage {
    pub name: String,
    pub identity: [u8; 32],
    pub definition_digest: [u8; 32],
    pub declared_at_micros: i64,
    pub coverage: SectionCoverage,
    pub failure: Option<StageFailure>,
}

/// A recorded failure to build a section of a stage that is missing at the cut.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StageFailure {
    /// No build takes `row`, so the stage cannot become complete while the row stands.
    Final { code: String, row: rtdb_storage_encoding::id::Iid },
    /// The build is tried again. `code` says why it waits.
    Waits { code: String },
}

impl StageFailure {
    pub fn code(&self) -> &str { match self { Self::Final { code, .. } | Self::Waits { code } => code } }

    pub fn severity(failure: Option<&Self>) -> read_step::FailureSeverity {
        match failure {
            None => read_step::FailureSeverity::None,
            Some(Self::Waits { .. }) => read_step::FailureSeverity::Waits,
            Some(Self::Final { .. }) => read_step::FailureSeverity::Final,
        }
    }

    /// The one of two that a caller acts on: a final one before one that waits.
    pub fn first(held: Option<Self>, next: Option<Self>) -> Option<Self> {
        if read_step::stage_failure_replaces(Self::severity(held.as_ref()), Self::severity(next.as_ref())) { next } else { held }
    }
}

/// A row's read-local origin.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdapterOrigin {
    /// The position in this database's log, or the ancestor's log when accompanied by its id.
    Committed { database: Option<[u8; 16]>, position: u64 },
    Staged,
}

impl AdapterOrigin {
    pub fn rank_position(self, ordinal: u64) -> (Version, u64) {
        match self {
            Self::Committed { position, .. } => (Version(position), ordinal),
            Self::Staged => (Version(0), 0),
        }
    }
}

pub type AdapterRow = (Row, AdapterOrigin);

/// One query's answer, with the definition of the table it read.
#[derive(Clone, Debug, PartialEq)]
pub struct TypedAnswer {
    /// Digest of all selected sample versions before pagination.
    pub series_digest: Option<[u8; 32]>,
    pub def: Arc<TableDef>,
    pub visibility_column: Option<String>,
    pub uncovered_fields: BTreeSet<String>,
    pub answer: Answer<AdapterRow>,
    /// The signed ranges used by an ordered page or an index-served aggregate.
    pub section_footprint: Option<ReadFootprint>,
    /// Dependencies for a row page or the full admitted, pre-filter input of a covered count.
    pub row_erasure: Option<RowEvidence>,
    /// Present only on an explicit held Count redemption.
    pub count_contributors: Option<crate::count_contributors::Page>,
    /// Present only for `PrimaryRows` when `include_system_from` is true; aligned 1:1 with `Answer::Rows`.
    pub row_system_from: Option<Vec<Option<i64>>>,
}

impl TypedAnswer {
    pub fn read_footprint(&self) -> Option<&ReadFootprint> {
        match &self.answer {
            Answer::Ranked(page) | Answer::Nearest { page, .. } => Some(&page.footprint),
            Answer::Fused { page, .. } => Some(&page.footprint),
            // Each side of a join page carries its own footprint; the page as a whole seals no selection witness.
            Answer::Joined { .. } => None,
            _ => self.section_footprint.as_ref(),
        }
    }

    /// Records in the footprint that the read judged expiry later than at its cut.
    /// A witness of the answer then stands although the cut still holds rows that had ended by that instant.
    pub fn record_expiry_instant(&mut self, predicate: &Predicate, cut: Cut, expiry_at: Timestamp) {
        let floor = if self.def.expires || self.def.instant_series() { expiry_at } else { cut.system_time };
        let instant = predicate.expiry_instant(floor);
        if instant <= cut.system_time { return; }
        let footprint = match &mut self.answer {
            Answer::Ranked(page) | Answer::Nearest { page, .. } => Some(&mut page.footprint),
            // A fused page takes the footprints of its components, and each side of a join its own.
            Answer::Fused { .. } | Answer::Joined { .. } => None,
            _ => self.section_footprint.as_mut(),
        };
        if let Some(derived) = footprint.and_then(|footprint| footprint.derived.as_mut()) { derived.set_live_at(instant); }
    }

    pub fn attach_memberships(
        &mut self, predicate: &Predicate, places: BTreeSet<Vec<u8>>, memberships: Vec<MembershipRange>,
        expiry: Option<Timestamp>,
    ) -> Result<()> {
        let footprint = match &mut self.answer {
            Answer::Ranked(page) | Answer::Nearest { page, .. } => &mut page.footprint,
            Answer::Fused { page, .. } => &mut page.footprint,
            Answer::Joined { .. } => return Err(invalid_predicate("A spatial join selects no indexed membership")),
            _ => self.section_footprint.get_or_insert_with(|| ReadFootprint::from(predicate)),
        };
        let data = footprint.derived.take().unwrap_or_else(|| DerivedFootprint::rows(places, expiry));
        footprint.derived = Some(memberships.into_iter().fold(data, DerivedFootprint::with_membership));
        Ok(())
    }
}

#[cfg(feature = "execution")]
/// One required section set for a window of the admitted source.
/// A set may contain no entries. A missing owner cannot supply a set.
pub trait OwnerSectionSource: Sync {
    type Budget: Admission;
    type Sections: ReadSections;

    fn owner_sections(&self, key: &SectionKey, range: &KeyRange, budget: &mut Self::Budget)
        -> impl Future<Output = Result<Self::Sections>> + Send;
}

pub trait ReadSections: Send + Sync {
    fn read(&self) -> IndexRead<'_>;
}

/// The unit or the span that a row query requires, including counts and aggregates over rows.
pub fn query_posting(query: &Query) -> Option<Posting> {
    match query.shape {
        Shape::Rows { .. } | Shape::UnitRows { .. } | Shape::Count | Shape::CompleteCount | Shape::CountContributors(_) | Shape::Aggregate { .. } =>
            query.predicate.row_filter().and_then(index::sought_posting),
        _ => None,
    }
}

pub fn invalid_predicate(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_PREDICATE, message)
}

/// Retained identity shared by ordinary and covering section readers.
pub struct SectionPageCut {
    pub cut: Cut,
    pub scope: [u8; 32],
    pub erasures: [u8; 32],
    pub incarnation: u64,
}

impl SectionPageCut {
    pub fn ranked_generation(&self, generation: [u8; 32]) -> [u8; 32] {
        // A ranked cursor holds the cut itself.
        let Self { cut: _, scope, erasures, incarnation } = self;
        Sha256::new_with_prefix(b"rtdb.typed-ranked.admission\0")
            .chain_update(before_request(&generation, incarnation.to_be_bytes(), *scope, *erasures)).finalize().into()
    }

    pub fn context(&self, query: &Query, section: &SectionKey) -> Result<[u8; 32]> {
        Ok(self.check_after(query, section)?
            .unwrap_or_else(|| SectionCursor::context(query, section, self.scope, self.erasures, self.incarnation)))
    }

    /// Validates an existing section cursor eagerly while deferring cursor context hashing
    /// when no continuation cursor is present or emitted.
    pub fn check_after(&self, query: &Query, section: &SectionKey) -> Result<Option<[u8; 32]>> {
        let Some(after) = &query.section_after else { return Ok(None); };
        let context = SectionCursor::context(query, section, self.scope, self.erasures, self.incarnation);
        if !after.goes_on(self.cut.basis, context) {
            return Err(crate::query::page_ended());
        }
        Ok(Some(context))
    }
}

#[cfg(test)]
mod point_keys_tests {
    use super::*;

    #[test]
    fn exact_row_footprint_windows_deduplicate_the_last_cell() {
        let row = RowCell { key: rtdb_schema::model::PrimaryKey { prefix: b"a".to_vec(), suffix: b"x".to_vec() }, cell: u64::MAX };
        assert_eq!(RowCell::windows(&[row.clone(), row]), vec![CellRange { start: u64::MAX, end: None }]);
    }
}
