//! Locates an erase's numeric text sources at the ordered predecessor.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_fold_core::erasure::EraseMark;
use rtdb_fold_persisted::{head::HeadState, live::{StagedWrite, row_iid, sql_place, sql_place_key}, sections::TextEraseSources};
use rtdb_index::projection::VersionId;
use rtdb_text_epochs::epochs::SourceErase;
use rtdb_value::{coord::TimedCut, error::Result, id::{Iid, TableRef}, timestamp::Timestamp};

use crate::{errors::invalid_record, record_effect::Effect};

/// The typed storage key an erase addresses, when its effect names a logical place.
pub(crate) fn erased_epoch_place(effect: &Effect) -> Option<(&TableRef, Vec<u8>)> {
    use rtdb_value::{id::EntityId, place::split_key};

    let (table, id) = match effect {
        Effect::Erase { table, id } | Effect::EraseIid { table, id, .. } | Effect::EraseVersions { table, id, .. } => (table, id),
        _ => return None,
    };
    rtdb_typed::model::TableName::new(&table.schema, &table.table)?;
    let EntityId::Binary(key) = id else { return None };
    let (place, _) = split_key(key)?;
    Some((table, place.to_vec()))
}

#[derive(Default)]
struct EraseSelection {
    through: BTreeMap<Iid, EraseMark>,
    exact: BTreeSet<VersionId>,
}

/// The sources [`plan`] retires whose statistics the write still holds at `meta`, its own head. A write that begins to
/// maintain a projection forgot what was held of it, so nothing of it is left to correct and its next write seeds it from
/// the rows the erase left.
pub(crate) fn plan_held(
    base: &HeadState, meta: &rtdb_fold_persisted::history::DbHead, write: &StagedWrite, effects: &[Effect],
) -> Result<TextEraseSources> {
    let mut planned = plan(base, write, effects)?;
    retain_held(meta, &mut planned);
    Ok(planned)
}

pub(crate) fn retain_held(meta: &rtdb_fold_persisted::history::DbHead, planned: &mut TextEraseSources) {
    planned.retain(|(key, place), _| meta.text_epochs(key, place).is_some() || meta.holds_text_partials(key, place));
}

pub(crate) fn plan(base: &HeadState, write: &StagedWrite, effects: &[Effect]) -> Result<TextEraseSources> {
    let snapshot = base.snapshot();
    let whole = write.erases()?.into_iter().map(|(table, iid, ordinal)| {
        ((table, iid), EraseMark { time: write.tx_key().system_time, version: u64::try_from(write.tx_key().tx_id.0).unwrap_or_default(), ordinal })
    }).collect::<BTreeMap<_, _>>();
    let mut places = BTreeMap::<_, EraseSelection>::new();
    for effect in effects {
        let (table, id, iid) = match effect {
            Effect::Erase { table, id } => (table, id, None),
            Effect::EraseIid { table, id, iid } | Effect::EraseVersions { table, id, iid, .. } => (table, id, Some(*iid)),
            _ => continue,
        };
        let class = write.tables().get(table).map_or_else(|| snapshot.placement(table), |written| written.placement());
        let iid = match iid {
            Some(iid) => iid,
            None => row_iid(snapshot.lineage_keys(), table, class, id, None)?,
        };
        let localities = if let Some((_, place)) = erased_epoch_place(effect) {
            BTreeSet::from([place])
        } else if class.is_home() || class.column() == Some("_id") {
            BTreeSet::from([sql_place_key(table, class, id, None)?])
        } else {
            base.meta.text_locations_of(table, iid).map(|(_, place)| place.to_vec()).collect()
        };
        for place in localities {
            let selection = places.entry((table, place)).or_default();
            if let Effect::EraseVersions { versions, .. } = effect {
                selection.exact.extend(versions.iter().map(|mark| VersionId {
                    iid: iid.0, system_from: mark.time.0, version: mark.version, ordinal: mark.ordinal,
                }));
            } else {
                let mark = whole.get(&(table.clone(), iid)).ok_or_else(invalid_record)?;
                selection.through.insert(iid, *mark);
            }
        }
    }

    let mut corrections = TextEraseSources::new();
    for ((table, place), selection) in places {
        // A shared place's erased rows are retired from the partial of the owner of their cells (SHARD-v2 R57 §3.1, R51).
        if base.meta.holds_text_place_partials(table, &place) {
            for key in base.meta.text_partial_keys(table, &place) {
                let Some(own) = base.meta.own_text_partial(&key, &place)? else { continue };
                let mut retired: BTreeSet<_> = selection.exact.iter().copied().filter(|version| own.contains_source(*version)).collect();
                for (iid, mark) in &selection.through {
                    retired.extend(own.source_versions(iid.0).take_while(|source| {
                        mark.covers(Timestamp(source.system_from), source.version, source.ordinal)
                    }));
                }
                if !retired.is_empty() {
                    corrections.insert((key, place.clone()), SourceErase { retired, changes: BTreeMap::new() });
                }
            }
            continue;
        }
        let checkpoints: Vec<_> = base.meta.text_checkpoints_at(table, &place).collect();
        if checkpoints.iter().any(|(_, epochs)| !epochs.has_live_source_history()) { continue; }
        for (key, epochs) in checkpoints {
            let mut retired = selection.exact.clone();
            for (iid, mark) in &selection.through {
                retired.extend(epochs.source_versions(iid.0).take_while(|source| {
                    mark.covers(Timestamp(source.system_from), source.version, source.ordinal)
                }));
            }
            corrections.insert((key.clone(), place.clone()), SourceErase { retired, changes: BTreeMap::new() });
        }
    }
    Ok(corrections)
}
