//! Locates an erase's numeric text sources at the ordered predecessor.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_fold_core::erasure::EraseMark;
use rtdb_fold_persisted::{head::HeadState, live::{StagedWrite, row_iid, sql_place, sql_place_key}, sections::TextEraseSources};
use rtdb_format::log_record::shard::ShardId;
use rtdb_index::{projection::VersionId, text::epochs::SourceErase};
use rtdb_value::{coord::TimedCut, error::Result, id::Iid, timestamp::Timestamp};

use crate::{transact::{Effect, invalid_record}, typed::derive::erased_epoch_place};

#[derive(Default)]
struct EraseSelection {
    through: BTreeMap<Iid, EraseMark>,
    exact: BTreeSet<VersionId>,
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

/// Complete-place corrections cover only a place held in full by this author at the granted cut. A shared place's correction
/// covers only rows at cells this author owns at the cut: it is charged to the partial of the erased rows' cell owner
/// (SHARD-v2 R57 §3.1, R51).
pub(crate) fn check_owner(
    base: &HeadState, write: &StagedWrite, cut: TimedCut, owner: ShardId, sources: &TextEraseSources,
) -> Result<()> {
    let snapshot = base.snapshot();
    let placement = base.meta.shard_placement();
    for ((key, name), edit) in sources {
        let table = &key.table;
        if base.meta.holds_text_partials(key, name) {
            for version in edit.retired.iter().chain(edit.changes.keys()) {
                let cell = rtdb_value::cell::Cell::At(Iid(version.iid).cell());
                if placement.owner_at(cell, cut.basis.position())?.shard != owner {
                    return Err(invalid_record());
                }
            }
            continue;
        }
        let class = write.tables().get(table).map_or_else(|| snapshot.placement(table), |written| written.placement());
        let keys = snapshot.lineage_keys();
        let place = if rtdb_typed::model::typed_table(&table.schema, &table.table) {
            crate::typed::placer::place_in(keys, class, name)
        } else {
            sql_place(keys, class, name)
        };
        if placement.require_sole_owner_at(place, cut.basis.position())?.shard != owner {
            return Err(invalid_record());
        }
    }
    Ok(())
}
