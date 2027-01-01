//! The labels under which a decision ends, replaces or erases stored rows.
//!
//! A batch's labels say which label scopes it concerns: a scope's projected basis counts the batches that name a label it
//! reads, and its feeds look only at those. A put names the label it writes. A delete, a move to another label and an
//! erase also change what the readers of the old label see, so the author reads those labels at the decision's base and
//! the record carries them ([`super::ResolvedTransact::ended_labels`]): an erase leaves no row a replay could read
//! them from.

use std::collections::BTreeSet;

use rtdb_fold_core::{erasure::{EraseMark, LineageErasures, Slot}, temporal::time_map::UNKNOWN_LABEL};
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_changes::changes::prior_images;
use rtdb_schema::model::ValidTime;
use {
    rtdb_storage_encoding::id::Iid,
    rtdb_value::{error::Result, time::Interval},
    rtdb_storage_encoding::id::TableRef,
    rtdb_domain::scope::ScopeTagColumn,
};

use super::db_writer::{DbHead, HeadState};
use crate::ended_label_step::{Declared, Left, Part, Taking, Version, asks_history, part, takes_unnamed};
use crate::typed::derive::RowHistories;

#[path = "removed_label_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod removed_label_step;
use removed_label_step::{gives_label, has_columns, takes_place};
#[path = "unnamed_label_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unnamed_label_step;

/// The part of a stored row that an effect takes from its readers.
pub(super) enum Ended<'a> {
    /// What the row shows over one interval, which a put or a delete replaces.
    Slice(Interval),
    /// Every retained version, of an earlier generation too, which an erase of the row removes. A reader may still hold any
    /// of them.
    Row,
    /// The versions an erase by unit names.
    Versions(&'a [EraseMark]),
}

impl Ended<'_> {
    fn taking(&self) -> Taking {
        match self {
            Self::Slice(_) => Taking::Slice,
            Self::Row => Taking::Row,
            Self::Versions(_) => Taking::Named,
        }
    }

    /// Whether an erase by unit names the version at `mark`.
    fn names(&self, mark: &EraseMark) -> bool { matches!(self, Self::Versions(versions) if versions.contains(mark)) }
}

/// The stored versions of one row, as an effect finds them.
struct Row<'a> {
    table: &'a TableRef,
    iid: Iid,
    /// Where the table of today began.
    generation: u64,
    erasures: &'a LineageErasures,
    /// Each column that ever held the label of the table.
    columns: &'a BTreeSet<&'a str>,
}

impl Row<'_> {
    /// What the lineage's erases left of the version at `mark`.
    fn left(&self, mark: &EraseMark) -> Left {
        match self.erasures.slot(self.table, self.iid, mark.time, mark.version, mark.ordinal) {
            None => Left::Whole,
            Some(Slot::Tombstone) => Left::Cover,
            Some(Slot::Erased) => Left::Nothing,
        }
    }

    /// The part that `ended` takes of the version that `event` stored.
    fn part_of(&self, ended: &Ended<'_>, event: &StoredEvent) -> Part {
        let header = event.header();
        let mark = EraseMark { time: event.system_from, version: header.version().transaction_version().0, ordinal: header.ordinal() };
        let (put, earlier) = unnamed_label_step::put_facts(match &event.operation {
            StoredOperation::Put(cells) =>
                Some(rtdb_fold_persisted::census::predates_generation(self.generation, crate::typed::cells::written_position(cells))),
            _ => None,
        });
        part(ended.taking(), Version { put, left: self.left(&mark), earlier, named: ended.names(&mark) })
    }

    fn name(&self, event: &StoredEvent, labels: &mut BTreeSet<Vec<u8>>) {
        let StoredOperation::Put(cells) = &event.operation else { return };
        labels.extend(self.columns.iter().filter_map(|column| ScopeTagColumn::label_in(column, cells)).map(<[u8]>::to_vec));
    }

    /// A label that nobody can read is told as an unknown one, so every scope hears of the erase.
    fn tell_unread(&self, lacks: &BTreeSet<String>, labels: &mut BTreeSet<Vec<u8>>) {
        if self.columns.iter().any(|column| lacks.contains(*column)) { labels.insert(unknown_label()); }
    }

    /// The versions that `ended` can reach, newest first. A put or a delete takes only what stands, and an erase every
    /// version. One version of each label tells those of a row.
    fn held<'h>(
        &self, base: &HeadState, after: &DbHead, histories: &'h dyn RowHistories, ended: &Ended<'_>, labels: &mut BTreeSet<Vec<u8>>,
    ) -> Result<&'h [StoredEvent]> {
        match ended {
            Ended::Slice(valid) => histories.believed(self.table, self.iid, valid.lower()),
            Ended::Row => {
                let mut read = super::db_writer::shown_read(after, base.snapshot(), self.table, self.iid);
                read.columns.extend(self.columns.iter().map(|column| (*column).to_owned()));
                let shown = histories.shown(&read)?;
                self.tell_unread(&shown.lacks, labels);
                Ok(&shown.versions)
            }
            Ended::Versions(_) => {
                let every = histories.retained(self.table, self.iid)?;
                self.tell_unread(&histories.aside_of(self.table, every), labels);
                Ok(every)
            }
        }
    }
}

/// The labels of the stored versions that `ended` takes from readers of `iid` in `table`, over the head `base`.
pub(super) fn ended_labels(
    base: &HeadState, after: &DbHead, histories: &dyn RowHistories, table: &TableRef, iid: Iid, ended: Ended<'_>,
    labels: &mut BTreeSet<Vec<u8>>,
) -> Result<()> {
    if !asks_history(base.snapshot().contains_table(table), named_unknown(&ended, labels)) { return Ok(()); }
    let columns: BTreeSet<&str> = base.meta.visibility_columns(table)
        .chain(after.visibility(table).map(|visibility| visibility.column.as_str())).collect();
    if !has_columns(columns.len()) { return Ok(()); }
    let generation = removed_label_step::generation_of(base.meta.table(table).map(|definition| definition.generation));
    let row = Row { table, iid, generation, erasures: base.snapshot().lineage_erasures(), columns: &columns };
    let held = row.held(base, after, histories, &ended, labels)?;
    name_taken(&row, &ended, held, labels);
    Ok(())
}

/// Whether the labels of a part of an erase have the unknown one. It already counts for every scope, so such a part reads no
/// history to name the others.
fn named_unknown(ended: &Ended<'_>, labels: &BTreeSet<Vec<u8>>) -> Option<bool> {
    matches!(ended, Ended::Versions(_)).then(|| labels.contains(UNKNOWN_LABEL))
}

/// Name the label of each version among `held` that `ended` takes from its readers.
fn name_taken(row: &Row<'_>, ended: &Ended<'_>, held: &[StoredEvent], labels: &mut BTreeSet<Vec<u8>>) {
    let standing = standing_parts(row, ended, held);
    match ended {
        Ended::Slice(valid) => name_replaced(row, standing, slice(*valid), labels),
        Ended::Row | Ended::Versions(_) =>
            standing.filter(|(_, part)| gives_label(*part)).for_each(|(event, _)| row.name(event, labels)),
    }
}

/// The versions above the newest erase of the row, newest first, each with its part. Nothing below that erase stands.
fn standing_parts<'h>(
    row: &Row<'_>, ended: &Ended<'_>, held: &'h [StoredEvent],
) -> impl Iterator<Item = (&'h StoredEvent, Part)> {
    held.iter()
        .take_while(|event| unnamed_label_step::is_standing(matches!(event.operation, StoredOperation::Erase)))
        .map(|event| (event, row.part_of(ended, event)))
}

/// Names the labels that the row shows over `replaced`.
fn name_replaced<'h>(
    row: &Row<'_>, standing: impl Iterator<Item = (&'h StoredEvent, Part)>, replaced: ValidTime, labels: &mut BTreeSet<Vec<u8>>,
) {
    let edits = standing.filter(|(_, part)| takes_place(*part))
        .map(|(event, part)| (slice(event.valid_time), gives_label(part).then_some(event)));
    for (_, event) in prior_images(edits, replaced) { row.name(event, labels); }
}

pub(super) fn slice(valid: Interval) -> ValidTime {
    ValidTime::stored(valid.lower().0, valid.upper().0)
}

/// What a decision's own declarations and family resolutions take from readers without naming a row. The labels are then
/// unknown, and the batch concerns every label scope. A drop stamps the generation of the table, also where the same commit
/// defines the table again.
pub(super) fn ends_unknown_labels(base: &HeadState, metadata: &super::Metadata, effects: &[crate::record_effect::Effect]) -> bool {
    // An ancestor's erase already hides the inherited rows it reached, whose labels this member can no longer read.
    // An erase that leaves its rows to later records ends rows it does not name.
    let resolves = unnamed_label_step::ends_unnamed_labels(
        effects.iter().any(|effect| effect.kind().ends_unnamed_rows()), base.meta.has_visibility_history(),
    );
    unnamed_label_step::is_unknown(resolves, redeclares_labels(base, metadata))
}

/// Whether a declaration takes the rows of a table that has labels, without naming them.
fn redeclares_labels(base: &HeadState, metadata: &super::Metadata) -> bool {
    metadata.defines().iter().any(|(table, definition)| {
        base.meta.table(table).filter(|before| before.visibility.is_some()).is_some_and(|before| takes_unnamed(Declared {
            same_label: definition.visibility == before.visibility, same_generation: definition.generation == before.generation,
        }))
    })
}

/// The label of a batch whose removed labels are unknown.
pub(super) fn unknown_label() -> Vec<u8> { UNKNOWN_LABEL.to_vec() }
