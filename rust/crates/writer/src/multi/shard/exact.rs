//! Exact reads at a past version across shards (SHARD-v1 §4, §8): each shard's state at `v` is its newest root whose
//! frontier is at or below `v` ([`exact_read_root`]) plus its stream's suffix through `v`, which home's multiplexed
//! log holds and [`StreamIndexes`] finds, with home's global records over the same versions (V6). The plan names log
//! positions only, so any pool node that reads home's log can serve it; no writer is asked.
//!
//! At N = 1 the plan is home's alone: its root and its one stream's suffix, today's exact read.

use std::collections::BTreeSet;

use logkeeper_contract::Lsn;
use rtdb_format::{log_record::{Record, shard::{ShardId, ShardRecord}}, schema::Schema};
use rtdb_fold_persisted::{catalog::{ShardRoot, exact_read_root}, history::{KeptFork, RestoreRecord, place_effect}};
use rtdb_tx::{replay::StreamIndexes, transact::{Effect, TransactState, TransactionRecord}};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, coord::Version, timestamp::Timestamp};

use super::port::{CommittedFrame, GlobalRecord};
use super::topology::{StreamTail, global_records};

/// The code of the refusal of an exact read at a version below every root a shard has listed: an older root of roots
/// names the root it starts from.
pub const SHARD_EXACT_ROOT_MISSING: &str = "rtdb.shard/exact-root-missing";

/// One shard's part of an exact read at a version: where it starts and the log positions it adds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExactShard {
    pub shard: ShardId,
    /// The root it starts from; `None` for home, which starts from the root of roots itself.
    pub root: Option<ShardRoot>,
    /// The version the root covers.
    pub frontier: Version,
    /// The frames of its own stream, and of home's (whose global records it applies), with versions in
    /// `(frontier, v]`, in log order.
    pub suffix: Vec<(Lsn, Version)>,
}

/// Plans an exact read at `v` of `shards`: home from its own root, covering `home_frontier`, and every other shard from
/// its newest root among `candidates` (the shard roots of every kept root of roots) whose frontier is at or below `v`.
/// Refuses [`SHARD_EXACT_ROOT_MISSING`] for a shard none of whose roots serves `v`.
pub fn plan_exact(
    home_frontier: Version, candidates: &[ShardRoot], shards: &BTreeSet<ShardId>, indexes: &StreamIndexes, v: Version,
) -> Result<Vec<ExactShard>> {
    let suffix = |shard: ShardId, frontier: Version| -> Vec<(Lsn, Version)> {
        let mut suffix: Vec<(Lsn, Version)> = [shard, ShardId::HOME].into_iter().collect::<BTreeSet<_>>().into_iter()
            .filter_map(|stream| indexes.stream(stream.0))
            .flat_map(|stream| stream.frames_in(frontier, v).iter().copied())
            .collect();
        suffix.sort_unstable();
        suffix
    };
    shards.iter().map(|&shard| {
        if shard == ShardId::HOME {
            if home_frontier > v {
                return Err(missing(shard, v));
            }
            return Ok(ExactShard { shard, root: None, frontier: home_frontier, suffix: suffix(shard, home_frontier) });
        }
        let root = exact_read_root(candidates.iter().filter(|root| root.shard == shard), v).ok_or_else(|| missing(shard, v))?;
        Ok(ExactShard { shard, root: Some(root.clone()), frontier: root.frontier, suffix: suffix(shard, root.frontier) })
    }).collect()
}

fn missing(shard: ShardId, v: Version) -> Anomaly {
    Anomaly::new(AnomalyCategory::NotFound, SHARD_EXACT_ROOT_MISSING, "No root of the shard covers only versions at or below the read's")
        .with_context("shard", shard.0.into())
        .with_context("version", v.0.into())
}

/// The frames one shard's exact read at `v` adds to its root: its own stream's committed frames and home's global
/// records with versions in `(part.frontier, v]`, read from home's log.
pub async fn exact_suffix(log: &dyn StreamTail, part: &ExactShard, v: Version) -> Result<(Vec<CommittedFrame>, Vec<GlobalRecord>)> {
    if part.shard == ShardId::HOME {
        return Ok((log.tail(ShardId::HOME, part.frontier, v).await?, Vec::new()));
    }
    Ok((log.tail(part.shard, part.frontier, v).await?, global_records(log, part.frontier, v).await?))
}

/// Folds one shard's suffix into `state`, its state opened at the part's root: every transaction of its stream, and,
/// interleaved by version, the global records it applies before any later version (V6): a `Place`, and metadata
/// effects that address no table. Home's own frames fold whole.
///
/// A `Restored` at or below `v` caps the read as the single-stream read is capped (SHARD-v1 §8 "Restore"): every batch
/// of the stream in `(position, at)` reads as never written, so its rows are not folded, while its metadata effects
/// that address no table are, so that the restore takes the definitions and custody back to the cap and keeps every
/// revocation, as [`FoldMeta::restored`] keeps them. At the record itself the shard restores as its live writer does
/// ([`HeadState::restored_shard`]): a root holding rows above the restored batch is restored in place under the cap,
/// its live index still empty since every frame after the root was undone, and a shard whose head lies at or below the
/// restored batch restores only its global replica. Every shard reads one restore list: home's global records.
///
/// `own` is the shard whose part this is: a cross-shard share writes its transaction's receipt row only where `own` owns
/// the transaction's anchor ([`rtdb_tx::log_entry::share_for`]).
///
/// [`FoldMeta::restored`]: rtdb_fold_persisted::meta::FoldMeta::restored
/// [`HeadState::restored_shard`]: rtdb_fold_persisted::head::HeadState::restored_shard
pub async fn fold_exact(
    state: &mut TransactState, frames: &[CommittedFrame], globals: &[GlobalRecord], v: Version, own: ShardId,
) -> Result<()> {
    // Home's part carries the restores in its own frames; every other part in home's global records.
    let undone: Vec<(u64, Version)> = frames.iter().map(|frame| (frame.version, &frame.sections))
        .chain(globals.iter().map(|global| (global.version, &global.sections)))
        .filter(|(version, _)| *version <= v)
        .filter_map(|(version, sections)| {
            let section = sections.section(<rtdb_history::lineage::Restored as Schema>::NAME)?;
            let restored: rtdb_history::lineage::Restored = section.decode().ok()?;
            Some((restored.position.0, version))
        })
        .collect();
    let reads_unwritten = |version: Version| undone.iter().any(|(position, at)| *position < version.0 && version < *at);
    // Collected before the folds await: a filtering iterator held across an await keeps the future from being `Send`
    // for every lifetime (rustc's higher-ranked auto-trait check), which a spawned shard writer needs.
    let globals: Vec<&GlobalRecord> = globals.iter().filter(|global| global.version <= v).collect();
    let mut globals = globals.into_iter().peekable();
    // A share whose `Apply` landed above the head is already in it where its slot is not above the head: a participant
    // takes no version above an open slot until the slot ends (SHARD-v1 §13 A2), so it folded the share at the slot.
    let folded = Version(state.cut().basis.position());
    let frames: Vec<&CommittedFrame> = frames.iter().filter(|frame| folds_at(frame) <= v && folds_at(frame) > folded).collect();
    // A cross-shard share folds at its slot's version (SHARD-v1 §6), however late its `Apply` landed.
    for frame in frames {
        while let Some(global) = globals.next_if(|global| global.version < frame.version) {
            fold_global(state, global, own).await?;
        }
        if reads_unwritten(frame.version) {
            fold_table_free_meta(state, frame.version, &frame.sections)?;
            continue;
        }
        // A transaction is its entry's `TxBatch` section (Pass B); any other sections are a global record's.
        if let Some(transaction) = rtdb_tx::transact::TransactionRecord::from_entry(&frame.sections)? {
            state.apply(frame.version.0, transaction)?;
            continue;
        }
        if !frame.sections.is_empty() {
            fold_global(state, &GlobalRecord { version: frame.version, record: frame.record.clone(), sections: frame.sections.clone() }, own).await?;
            continue;
        }
        match &frame.record {
            Record::Shard(ShardRecord::Apply { slot, share }) => {
                let record = rtdb_tx::log_entry::share_for(share, state.head(), own)?;
                state.apply(*slot, record)?;
            }
            Record::Shard(ShardRecord::Place { .. }) => {
                fold_global(state, &GlobalRecord::record(frame.version, frame.record.clone()), own).await?;
            }
            _ => {}
        }
    }
    for global in globals {
        fold_global(state, global, own).await?;
    }
    Ok(())
}

/// The version a frame of a shard's own stream folds at: a cross-shard share's slot, every other frame's own.
fn folds_at(frame: &CommittedFrame) -> Version {
    match &frame.record {
        Record::Shard(ShardRecord::Apply { slot, .. }) => Version(*slot),
        _ => frame.version,
    }
}

async fn fold_global(state: &mut TransactState, global: &GlobalRecord, own: ShardId) -> Result<()> {
    for section in global.sections.sections() {
        match section.family() {
            <rtdb_history::lineage::Restored as Schema>::NAME => {
                let rtdb_history::lineage::Restored { cap, position, at, root, kept, scope_change, previous_marker } = section.decode()?;
                let snapshot: rtdb_fold_persisted::sections::CensusSnapshot = global.sections
                    .section(<rtdb_fold_persisted::sections::CensusSnapshot as Schema>::NAME)
                    .ok_or_else(|| Anomaly::fault("rtdb.census/missing-snapshot", "The restore entry carries no persisted census snapshot"))?
                    .decode()?;
                let restore = RestoreRecord {
                    position: position.0, cap: Timestamp(cap), at: global.version.0, through: at.0, root,
                    kept: kept.map(|kept| KeptFork { child: kept.child.0, name: kept.name }),
                    scope_change,
                    previous_marker: previous_marker.map(|marker| marker.0),
                };
                let restored = state.head().restored_shard(restore.clone())?;
                let census = restored.load_restore_census(&restore, &snapshot.entries, Some(own)).await?;
                state.rebase(restored.with_census(census))?;
            }
            <rtdb_fold_persisted::sections::CensusRegisterEdit as Schema>::NAME => {
                let edit: rtdb_fold_persisted::sections::CensusRegisterEdit = section.decode()?;
                let snapshot: rtdb_fold_persisted::sections::CensusSnapshot = global.sections
                    .section(<rtdb_fold_persisted::sections::CensusSnapshot as Schema>::NAME)
                    .ok_or_else(|| Anomaly::fault("rtdb.census/missing-snapshot", "The census register edit carries no persisted census snapshot"))?
                    .decode()?;
                let head = state.head();
                let census = head.load_edited_census(edit.previous, &edit.declaration, &snapshot.entries, Some(own)).await?;
                state.rebase(head.clone().with_edited_census(global.version.0, census))?;
            }
            <rtdb_fold_persisted::sections::LineageMask as Schema>::NAME => {
                let mask: rtdb_fold_persisted::sections::LineageMask = section.decode()?;
                let snapshot: rtdb_fold_persisted::sections::CensusSnapshot = global.sections
                    .section(<rtdb_fold_persisted::sections::CensusSnapshot as Schema>::NAME)
                    .ok_or_else(|| Anomaly::fault("rtdb.census/missing-snapshot", "The lineage mask carries no persisted census snapshot"))?
                    .decode()?;
                let erases: Vec<([u8; 16], u64)> = mask.erases.iter().map(|(id, pos)| (id.0, pos.0)).collect();
                let head = state.head();
                let census = head.load_lineage_mask_census(&snapshot.entries, own).await?;
                state.rebase(head.clone().with_folded_lineage_mask(&erases, census))?;
            }
            _ => {}
        }
    }
    match &global.record {
        // A head folds home's global records as they land, above its own cut: the `Place` at `v` is already in a head
        // whose placement map's version is `v` or later, and folds there once (SHARD-v1 §9 step 3).
        Record::Shard(ShardRecord::Place { .. }) if global.version.0 <= state.head().meta.shard_placement().version() => Ok(()),
        Record::Shard(ShardRecord::Place { places, shard, epoch }) => state.fold_place(place_effect(places, *shard, *epoch, global.version.0), own),
        _ => fold_table_free_meta(state, global.version, &global.sections),
    }
}

/// Folds the metadata effects of the transaction an entry's `sections` carry (its `TxBatch`) that address no table
/// (definitions, custody), stamped at home's cut, the global record's `version` and the time the transaction took, and
/// the placement classes it declares into the table catalog. An entry without a transaction folds nothing here.
fn fold_table_free_meta(state: &mut TransactState, version: Version, sections: &rtdb_history::Entry) -> Result<()> {
    let Some(TransactionRecord::Tx(tx)) = rtdb_tx::transact::TransactionRecord::from_entry(sections)? else { return Ok(()) };
    let time = tx.receipt().system_time;
    for effect in tx.effects() {
        if let Effect::Meta(change) = effect
            && change.addressed_table().is_none()
        {
            state.fold_global(change.clone(), version.0, time)?;
        }
    }
    state.fold_declared_placements(&tx)?;
    Ok(())
}
