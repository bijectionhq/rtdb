//! The labels under which a decision ends, replaces or erases stored rows.
//!
//! A batch's labels say which label scopes it concerns: a scope's projected basis counts the batches that name a label it
//! reads, and its feeds look only at those. A put names the label it writes. A delete, a move to another label and an
//! erase also change what the readers of the old label see, so the author reads those labels at the decision's base and
//! the record carries them ([`super::ResolvedTransact::ended_labels`]): an erase leaves no row a replay could read
//! them from.

use std::collections::BTreeSet;

use rtdb_fold_core::{erasure::{EraseMark, Slot}, temporal::time_map::UNKNOWN_LABEL};
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_typed::{changes::prior_images, model::ValidTime};
use rtdb_value::{error::Result, id::{Iid, TableRef}, labels::Visibility, time::Interval, timestamp::Timestamp};

use super::db_writer::{DbHead, HeadState};
use crate::typed::derive::RowHistories;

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

/// The labels of the stored versions that `ended` takes from readers of `iid` in `table`, over the head `base`.
pub(super) fn ended_labels(
    base: &HeadState, after: &DbHead, histories: &dyn RowHistories, table: &TableRef, iid: Iid, ended: Ended<'_>,
    labels: &mut BTreeSet<Vec<u8>>,
) -> Result<()> {
    if !base.snapshot().contains_table(table) { return Ok(()); }
    let columns: BTreeSet<&str> = base.meta.visibility_columns(table)
        .chain(after.visibility(table).map(|visibility| visibility.column.as_str())).collect();
    if columns.is_empty() { return Ok(()); }
    // An erase also removes versions of an earlier generation, which a reader at an older instant still holds.
    let generation = match ended {
        Ended::Row | Ended::Versions(_) => 0,
        Ended::Slice(_) => base.meta.table(table).map_or(0, |definition| definition.generation),
    };
    let erasures = base.snapshot().lineage_erasures();
    let slot = |event: &StoredEvent| {
        let version = event.header().version();
        erasures.slot(table, iid, event.system_from, version.transaction_version().0, event.header().ordinal())
    };
    // Newest first: what an erase already removed left no reader anything, and nothing below an erase of the row stands.
    let standing = histories.history(table, iid)?.iter()
        .take_while(|event| !matches!(event.operation, StoredOperation::Erase))
        .filter(|event| slot(event) != Some(Slot::Erased))
        .filter(|event| match &event.operation {
            StoredOperation::Put(cells) =>
                !rtdb_fold_persisted::census::predates_generation(generation, crate::typed::cells::written_position(cells)),
            _ => true,
        });
    let mut name = |event: &StoredEvent| {
        let StoredOperation::Put(cells) = &event.operation else { return };
        labels.extend(columns.iter().filter_map(|column| Visibility::label_in(column, cells)).map(<[u8]>::to_vec));
    };
    match ended {
        Ended::Slice(valid) => {
            let edits = standing.map(|event| {
                let shown = matches!(event.operation, StoredOperation::Put(_)) && slot(event).is_none();
                (slice(event.valid_time), shown.then_some(event))
            });
            for (_, event) in prior_images(edits, slice(valid)) { name(event); }
        }
        Ended::Row => standing.filter(|event| slot(event).is_none()).for_each(name),
        Ended::Versions(versions) => standing.filter(|event| slot(event).is_none()).filter(|event| {
            let header = event.header();
            versions.contains(&EraseMark {
                time: event.system_from, version: header.version().transaction_version().0, ordinal: header.ordinal(),
            })
        }).for_each(name),
    }
    Ok(())
}

pub(super) fn slice(valid: Interval) -> ValidTime {
    ValidTime { from: valid.lower().0, to: (valid.upper() != Timestamp::MAX).then_some(valid.upper().0) }
}

/// What a decision's own declarations and family resolutions take from readers without naming a row. The labels are then
/// unknown, and the batch concerns every label scope. A drop stamps the generation of the table, also where the same commit
/// defines the table again.
pub(super) fn ends_unknown_labels(base: &HeadState, metadata: &super::Metadata, effects: &[crate::record_effect::Effect]) -> bool {
    // An ancestor's erase already hides the inherited rows it reached, whose labels this member can no longer read.
    // An erase that leaves its rows to later records ends rows it does not name.
    let resolves = effects.iter().any(|effect| effect.kind().ends_unnamed_rows())
        && base.meta.has_visibility_history();
    resolves || metadata.defines().iter().any(|(table, definition)| {
        base.meta.table(table).is_some_and(|before| {
            before.visibility.is_some() && (definition.visibility != before.visibility || !before.dropped && definition.generation != before.generation)
        })
    })
}

/// The label of a batch whose removed labels are unknown.
pub(super) fn unknown_label() -> Vec<u8> { UNKNOWN_LABEL.to_vec() }
