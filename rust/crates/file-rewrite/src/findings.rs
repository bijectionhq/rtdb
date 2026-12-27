//! What a rewrite finds wrong with the evidence that a file records of itself, and what an operator reads of it.

use std::collections::BTreeSet;

use rtdb_observe::Incident;
use rtdb_value::{id::TableRef, key_id::KeyId};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod findings_step;

/// Reports of a page that holds rows outside the time bounds that its file records, one for each time a rewrite meets such a
/// page. The merge that finds one writes a file with right bounds, so a file is reported until its merge is published.
pub const ROWS_OUTSIDE_BOUNDS_TOTAL: &str = "rtdb_rows_outside_bounds_total";

/// Rows that lie outside the time bounds that their file records of their page. Reads may have left them out.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct OutsideBounds {
    pub database: uuid::Uuid,
    pub table: TableRef,
    /// The store key of the file's data object.
    pub file: String,
    pub page: usize,
    pub rows: usize,
}

/// What an operator reads: the page, what reads did and what the rewrite does.
impl OutsideBounds {
    pub fn incident(&self) -> Incident {
        Incident::new(ROWS_OUTSIDE_BOUNDS_TOTAL, crate::errors::OUTSIDE_BOUNDS.name, self.to_string()).with_database(self.database.to_string())
    }
}

impl std::fmt::Display for OutsideBounds {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "Page {} of {} of table {} holds {} rows outside the time bounds that the file records. Reads may have \
            left them out, and may have shown rows that one of them ends or erases. This rewrite writes right bounds",
            self.page, self.file, self.table.schema_and_table(), self.rows)
    }
}

/// Reports of a file whose unit filter or unit set leaves out a unit of one of its rows, one for each time a rewrite reads such
/// a file. The merge that finds one writes a file with right evidence, so a file is reported until its merge is published. The
/// patch of an erase keeps the evidence.
pub const UNITS_MISSED_TOTAL: &str = "rtdb_units_missed_total";

/// Patches of an erase that do not fit the page that they replace, one for each time an erase tries. The erase waits.
pub const PATCH_OUTGROWN_TOTAL: &str = "rtdb_patch_outgrown_total";

/// A page that an erase cannot rewrite in its place, because it would be longer than it was. No page of this build's writer is
/// one, so another build wrote it, or a writer broke the rule.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct OutgrownPatch {
    pub database: uuid::Uuid,
    pub table: TableRef,
    /// The store key of the file's data object.
    pub file: String,
    pub block: usize,
}

impl OutgrownPatch {
    pub fn incident(&self) -> Incident {
        Incident::new(PATCH_OUTGROWN_TOTAL, rtdb_ipc::errors::PATCHED_PAGE_OUTGROWN.name, self.to_string()).with_database(self.database.to_string())
    }
}

impl std::fmt::Display for OutgrownPatch {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "Page {} of {} of table {} would be longer without the erased rows than it is, so the erase cannot rewrite it \
            and waits. The rows stay in the file", self.block, self.file, self.table.schema_and_table())
    }
}

/// Which rewrite read the rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum EvidenceRewrite {
    /// A merge reads every row, leaves out what an erase on record closes, and writes new evidence.
    Merge,
    /// The patch of an erase reads the pages that the erase reached, compares the filter alone, and keeps the evidence.
    Erase,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec(out =>
    ensures by is Merge ==> out == merge, by is Erase ==> out == erase,
))]
fn rewrite_text<T>(by: EvidenceRewrite, merge: T, erase: T) -> T {
    match by { EvidenceRewrite::Merge => merge, EvidenceRewrite::Erase => erase }
}

/// Units that a file's rows carry and its unit evidence leaves out. An erase of such a unit may have passed the file over.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct MissedUnits {
    pub database: uuid::Uuid,
    pub table: TableRef,
    /// The store key of the file's data object.
    pub file: String,
    /// The rows that carry such a unit.
    pub rows: u64,
    pub by: EvidenceRewrite,
    /// Every such unit that an erase on record closes, whose content a merge leaves out. For a patch, those that its own erase closes.
    pub closed: BTreeSet<KeyId>,
    /// The others, at most [`Self::MOST_OPEN`] of them.
    pub open: BTreeSet<KeyId>,
}

impl MissedUnits {
    pub const MOST_OPEN: usize = 64;
}

/// What an operator reads: the units by digest, which receipts may be false and what the rewrite does.
impl MissedUnits {
    pub fn incident(&self) -> Incident {
        Incident::new(UNITS_MISSED_TOTAL, crate::errors::UNITS_MISSED.name, self.to_string()).with_database(self.database.to_string())
    }
}

impl std::fmt::Display for MissedUnits {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let named = |units: &BTreeSet<KeyId>| {
            units.iter().map(|unit| rtdb_value::ordered_hex::hex_bytes(&unit.0)).collect::<Vec<_>>().join(", ")
        };
        write!(formatter, "The unit filter or the unit set of {} of table {} leaves out units of {} rows. An erase of such a unit may \
            have passed the file over, and a purge receipt for it may have been false. ",
            self.file, self.table.schema_and_table(), self.rows)?;
        let (closed, open, end) = rewrite_text(self.by,
            (
                "Erases on record close these units, and this rewrite leaves out their content",
                "No erase on record closes these. Their content stays. A retired erase is not on record, so erase again each one that has \
                    a receipt",
                "This rewrite writes a right filter and set",
            ),
            (
                "The erase that reads this closes these units, and its search for them passed the file over, so their content can stay",
                "This erase does not close these. Erase again each one that has a receipt",
                "The patch of an erase keeps the filter and the set. The next merge of the file writes right ones and leaves out what an \
                    erase on record closes",
            ),
        );
        let (show_closed, show_open) = findings_step::unit_details(self.closed.len(), self.open.len());
        if show_closed { write!(formatter, "{closed}: {}. ", named(&self.closed))?; }
        if show_open { write!(formatter, "{open}, at most {} of them named: {}. ", Self::MOST_OPEN, named(&self.open))?; }
        formatter.write_str(end)
    }
}
