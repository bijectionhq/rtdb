//! Locates an erase's numeric text sources at the ordered predecessor.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_fold_core::erasure::EraseMark;
use rtdb_fold_persisted::{head::HeadState, live::{StagedWrite, row_iid, sql_place, sql_place_key}, sections::TextEraseSources, snapshot::Snapshot};
use rtdb_index::projection::VersionId;
use rtdb_text_epochs::epochs::SourceErase;
use rtdb_storage_encoding::{coord::TimedCut, id::{Iid, PlacementClass}};
use {rtdb_value::{error::Result, timestamp::Timestamp}, rtdb_storage_encoding::id::{EntityId, TableRef}};

use crate::{errors::invalid_record, record_effect::Effect};

#[path = "text_erase_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod text_erase_step;
use text_erase_step as step;

/// The typed storage key an erase addresses, including an exact erase that found no version.
pub fn erased_epoch_key(effect: &Effect) -> Option<(&TableRef, &[u8])> {
    let (table, id, _) = erased_row(effect)?;
    let key = match id {
        EntityId::Binary(key) => Some((table, key.as_slice())),
        EntityId::String(_) | EntityId::Keyword(_) | EntityId::Integer(_) | EntityId::Uuid(_) => None,
    };
    crate::typed::derive_step::typed_key(rtdb_schema::model::typed_table(&table.schema, &table.table), key)
}

/// The logical place of an erase that names a well-formed typed storage key.
pub fn erased_epoch_place(effect: &Effect) -> Option<(&TableRef, Vec<u8>)> {
    let (table, key) = erased_epoch_key(effect)?;
    let (place, _) = rtdb_storage_encoding::row_key::split_key(key)?;
    Some((table, place))
}

#[derive(Default)]
struct EraseSelection {
    through: BTreeMap<Iid, EraseMark>,
    exact: BTreeSet<VersionId>,
}

impl EraseSelection {
    /// Adds what `effect` takes of the row `iid`: the versions that it names, or all through `whole`, the row's erase mark.
    fn select(&mut self, effect: &Effect, iid: Iid, whole: Option<EraseMark>) -> Result<()> {
        if let Effect::EraseVersions { versions, .. } = effect {
            self.exact.extend(versions.iter().map(|mark| VersionId {
                iid: iid.0, system_from: mark.time.0, version: mark.version, ordinal: mark.ordinal,
            }));
        } else {
            self.through.insert(iid, whole.ok_or_else(invalid_record)?);
        }
        Ok(())
    }

    /// Adds to `retired` each of a row's `sources` that a whole erase of the row covers.
    fn retire_through<Sources: Iterator<Item = VersionId>>(
        &self, retired: &mut BTreeSet<VersionId>, sources: impl Fn([u8; 16]) -> Sources,
    ) {
        for (iid, mark) in &self.through {
            retired.extend(sources(iid.0).take_while(|source| {
                mark.covers(Timestamp(source.system_from), source.version, source.ordinal)
            }));
        }
    }
}

/// The sources [`plan`] retires whose statistics the write still holds at `meta`, its own head. A write that begins to
/// maintain a projection forgot what was held of it, so nothing of it is left to correct and its next write seeds it from
/// the rows the erase left.
pub fn plan_held(
    base: &HeadState, meta: &rtdb_fold_persisted::history::DbHead, write: &StagedWrite, effects: &[Effect],
) -> Result<TextEraseSources> {
    let mut planned = plan(base, write, effects)?;
    retain_held(meta, &mut planned);
    Ok(planned)
}

pub fn retain_held(meta: &rtdb_fold_persisted::history::DbHead, planned: &mut TextEraseSources) {
    planned.retain(|(key, place), _| {
        let epochs = meta.text_epochs(key, place).is_some();
        step::still_held(epochs, step::asks_partials(epochs).then(|| meta.holds_text_partials(key, place)))
    });
}

/// The row that an erase effect addresses. Only an effect that names its iid has one to give.
fn erased_row(effect: &Effect) -> Option<(&TableRef, &EntityId, Option<Iid>)> {
    match effect {
        Effect::Erase { table, id } => Some((table, id, None)),
        Effect::EraseIid { table, id, iid } | Effect::EraseVersions { table, id, iid, .. } => Some((table, id, Some(*iid))),
        _ => None,
    }
}

/// The mark of every row that the write erases whole.
fn whole_erases(write: &StagedWrite) -> Result<BTreeMap<(TableRef, Iid), EraseMark>> {
    let key = write.tx_key();
    let (time, version) = (key.system_time, step::mark_version(key.tx_id.0));
    Ok(write.erases()?.into_iter().map(|(table, iid, ordinal)| ((table, iid), EraseMark { time, version, ordinal })).collect())
}

/// The places at which a row's text is counted.
fn localities(
    base: &HeadState, effect: &Effect, table: &TableRef, class: &PlacementClass, id: &EntityId, iid: Iid,
) -> Result<BTreeSet<Vec<u8>>> {
    Ok(if let Some((_, place)) = erased_epoch_place(effect) {
        BTreeSet::from([place])
    } else if class.is_home() || class.column() == Some("_id") {
        BTreeSet::from([sql_place_key(table, class, id, None)?])
    } else {
        base.meta.text_locations_of(table, iid).map(|(_, place)| place.to_vec()).collect()
    })
}

fn written_placement<'a>(snapshot: &'a Snapshot, write: &'a StagedWrite, table: &TableRef) -> &'a PlacementClass {
    match write.tables().get(table) {
        Some(written) => written.placement(),
        None => snapshot.placement(table),
    }
}

/// The iid that an effect names, and that of the row at `id` where it names none.
fn addressed_iid(snapshot: &Snapshot, table: &TableRef, class: &PlacementClass, id: &EntityId, named: Option<Iid>) -> Result<Iid> {
    match named {
        Some(iid) => Ok(iid),
        None => row_iid(snapshot.lineage_keys(), table, class, id, None),
    }
}

type SelectedPlaces<'a> = BTreeMap<(&'a TableRef, Vec<u8>), EraseSelection>;

fn selected_places<'a>(base: &HeadState, write: &StagedWrite, effects: &'a [Effect]) -> Result<SelectedPlaces<'a>> {
    let snapshot = base.snapshot();
    let whole = whole_erases(write)?;
    let mut places = SelectedPlaces::new();
    for effect in effects {
        let Some((table, id, iid)) = erased_row(effect) else { continue };
        let class = written_placement(snapshot, write, table);
        let iid = addressed_iid(snapshot, table, class, id, iid)?;
        let mark = whole.get(&(table.clone(), iid)).copied();
        for place in localities(base, effect, table, class, id, iid)? {
            places.entry((table, place)).or_default().select(effect, iid, mark)?;
        }
    }
    Ok(places)
}

pub fn plan(base: &HeadState, write: &StagedWrite, effects: &[Effect]) -> Result<TextEraseSources> {
    let mut corrections = TextEraseSources::new();
    for ((table, place), selection) in selected_places(base, write, effects)? {
        // A shared place's erased rows are retired from the partial of the owner of their cells (SHARD-v2 R57 §3.1, R51).
        if base.meta.holds_text_place_partials(table, &place) {
            retire_partials(base, table, &place, &selection, &mut corrections)?;
        } else {
            retire_checkpoints(base, table, &place, &selection, &mut corrections);
        }
    }
    Ok(corrections)
}

/// Retires from each partial that this owner holds at `place` the selected sources that the partial counts.
fn retire_partials(
    base: &HeadState, table: &TableRef, place: &[u8], selection: &EraseSelection, corrections: &mut TextEraseSources,
) -> Result<()> {
    for key in base.meta.text_partial_keys(table, place) {
        let Some(own) = base.meta.own_text_partial(&key, place)? else { continue };
        let mut retired: BTreeSet<_> = selection.exact.iter().copied().filter(|version| own.contains_source(*version)).collect();
        selection.retire_through(&mut retired, |iid| own.source_versions(iid));
        if step::corrects(retired.len()) {
            corrections.insert((key, place.to_vec()), SourceErase { retired, changes: BTreeMap::new() });
        }
    }
    Ok(())
}

/// A place of which one checkpoint lost its source history is corrected in none.
fn retire_checkpoints(
    base: &HeadState, table: &TableRef, place: &[u8], selection: &EraseSelection, corrections: &mut TextEraseSources,
) {
    let checkpoints: Vec<_> = base.meta.text_checkpoints_at(table, place).collect();
    let live = checkpoints.iter().fold(true, |before, (_, epochs)| step::still_live(before, epochs.has_live_source_history()));
    if !live { return; }
    for (key, epochs) in checkpoints {
        let mut retired = selection.exact.clone();
        selection.retire_through(&mut retired, |iid| epochs.source_versions(iid));
        corrections.insert((key.clone(), place.to_vec()), SourceErase { retired, changes: BTreeMap::new() });
    }
}
