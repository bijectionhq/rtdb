//! Exact reads at a past version across shards (SHARD-v1 §4, §8): each shard's state at `v` is its newest root whose
//! frontier is at or below `v` plus its own database's suffix through `v` (SHARD-v2 §2), with home's global records
//! over the same versions (V6), folded by [`fold_exact`].
//!
//! At N = 1 the read is home's alone: its root and its one stream's suffix, today's exact read.

use crate::HeadPlacement as _;
use rtdb_format::log_record::shard::ShardId;
use rtdb_shard_proof::record::{PlacedRecord as Record, ShardRecord};

use rtdb_value::schema::Schema;
use rtdb_fold_persisted::history::{KeptFork, RestoreRecord};
use rtdb_tx::transact::{TransactState, TransactionRecord};
use std::sync::Arc;

use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{error::{Anomaly, Result}, coord::Version, timestamp::Timestamp};

use crate::{CommittedFrame, GlobalRecord};

use self::passive::fold_table_free_meta;

/// The code of the refusal of an exact read at a version below every root a shard has listed: an older root of roots
/// names the root it starts from.
pub const SHARD_EXACT_ROOT_MISSING: &str = "rtdb.shard/exact-root-missing";

/// Folds one shard's suffix into `state`, its state opened at the part's root: every transaction of its stream, and,
/// interleaved by version, the global records it applies before any later version (V6): a `Place`, and metadata
/// effects that address no table. Home's own frames fold whole.
///
/// A `Restored` at or below `v` caps the read as the single-stream read is capped (SHARD-v1 §8 "Restore"): every batch
/// of the stream in `(position, at)` reads as never written, so its rows are not folded, while its metadata that
/// names no row is, so that the restore takes the definitions and custody back to the cap and keeps every
/// revocation, as [`DbHead::restored`] keeps them. At the record itself the shard restores as its live writer does
/// ([`HeadState::restored_shard`]): a root holding rows above the restored batch is restored in place under the cap,
/// its live index still empty since every frame after the root was undone, and a shard whose head lies at or below the
/// restored batch restores only its global replica. Every shard reads one restore list: home's global records.
///
/// Every transaction and share folds through [`TransactState::apply_prefetched`] over `buffers`: its index reads are
/// prefetched at the head it applies to, so a typed write to a table with an ordered index derives its entries.
///
/// `own` is the shard whose part this is: a cross-shard share writes its transaction's receipt row only where `own` owns
/// the transaction's anchor ([`rtdb_tx::log_entry::share_for`]).
///
/// [`DbHead::restored`]: rtdb_fold_persisted::history::DbHead::restored
/// [`HeadState::restored_shard`]: rtdb_fold_persisted::head::HeadState::restored_shard
pub async fn fold_exact(
    state: &mut TransactState, buffers: &Arc<BufferPool>, frames: &[CommittedFrame], globals: &[GlobalRecord], v: Version,
    own: ShardId,
) -> Result<()> {
    // Home's part carries the restores in its own frames; every other part in home's global records.
    let undone: Vec<(Version, Version)> = frames.iter().map(|frame| (frame.version, &frame.sections))
        .chain(globals.iter().map(|global| (global.version, &global.sections)))
        .filter(|(version, _)| *version <= v)
        .filter_map(|(version, sections)| {
            let section = sections.section(<rtdb_history::lineage::Restored as Schema>::NAME)?;
            let restored: rtdb_history::lineage::Restored = section.decode().ok()?;
            Some((restored.position, version))
        })
        .collect();
    let reads_unwritten = |version: Version| undone.iter().any(|(position, at)| *position < version && version < *at);
    // Collected before the folds await: a filtering iterator held across an await keeps the future from being `Send`
    // for every lifetime (rustc's higher-ranked auto-trait check), which a spawned shard writer needs.
    let globals: Vec<&GlobalRecord> = globals.iter().filter(|global| global.version <= v).collect();
    let mut globals = globals.into_iter().peekable();
    // A share whose copy landed above the head is already in it where its slot is not above the head: a participant
    // takes no version above an open slot until the slot ends (SHARD-v1 §13 A2), so it folded the share at the slot.
    let folded = state.cut().basis.version();
    let frames: Vec<&CommittedFrame> = frames.iter().filter(|frame| frame.fold_version() <= v && frame.fold_version() > folded).collect();
    // A cross-shard share folds at its slot's version (SHARD-v1 §6), however late its copy landed.
    for frame in frames {
        while let Some(global) = globals.next_if(|global| global.version < frame.fold_version()) {
            fold_global(state, buffers, global, own).await?;
        }
        if reads_unwritten(frame.fold_version()) {
            if let Some(section) = frame.sections.section(<rtdb_fold_persisted::history::FencesEnrolled as Schema>::NAME) {
                state.fold_control(|meta| meta.fold_control(section, frame.version.0))?;
            }
            fold_table_free_meta(state, frame.version, &frame.sections)?;
            continue;
        }
        // A transaction is its entry's `TxBatch` section (Pass B); any other sections are a global record's.
        if let Some(transaction) = rtdb_tx::transact::TransactionRecord::from_entry(&frame.sections, &rtdb_shard_proof::PlacedRecordFacts)? {
            state.apply_prefetched(buffers, frame.version.0, transaction).await?;
            continue;
        }
        // A staging-root edit of the owner's own stream (SHARD-v2 R37), and an owner's named floor (R76), fold at their version, as
        // its writer folded them.
        if crate::multi::floors::named_floor::owner_control_sections(&frame.sections, own).next().is_some() {
            for section in crate::multi::floors::named_floor::owner_control_sections(&frame.sections, own) {
                state.fold_control(|meta| meta.fold_control(section, frame.version.0))?;
            }
            continue;
        }
        if !frame.sections.is_empty() {
            fold_global(state, buffers, &GlobalRecord { version: frame.version, record: frame.record.clone(), sections: frame.sections.clone() }, own).await?;
            continue;
        }
        match &frame.record {
            Record::Shard(record @ (ShardRecord::Xact { .. } | ShardRecord::Copy { .. })) => {
                if let Some((v, share)) = record.share_of() {
                    let record = rtdb_tx::log_entry::share_for(share, state.head(), own, &rtdb_shard_proof::PlacedRecordFacts)?;
                    state.apply_prefetched(buffers, v, record).await?;
                }
            }
            Record::Shard(ShardRecord::Place { .. }) => {
                fold_global(state, buffers, &GlobalRecord::record(frame.version, frame.record.clone()), own).await?;
            }
            Record::Shard(ShardRecord::Adopted { giver_edep, .. }) => {
                state.fold_control(|head| head.with_merge_custody_edep(frame.version, *giver_edep))?;
            }
            _ => {}
        }
    }
    for global in globals {
        fold_global(state, buffers, global, own).await?;
    }
    Ok(())
}

async fn fold_global(state: &mut TransactState, buffers: &Arc<BufferPool>, global: &GlobalRecord, own: ShardId) -> Result<()> {
    for section in global.sections.sections() {
        match section.family() {
            <rtdb_history::admission::SchemaAdmitted as Schema>::NAME => {
                let admission = section.decode()?;
                let inventory = crate::PlacedHead::schemas().unwrap();
                state.fold_control(|owner| owner.admit_schemas(admission, &inventory))?;
            }
            <rtdb_fold_persisted::history::custody_edep::EdepHeadRestore as Schema>::NAME
                if global.version > state.cut().basis.version() =>
            {
                if let Some((_, cover)) = rtdb_fold_persisted::history::custody_edep::EdepHeadRestore::read(&global.sections)? {
                    state.fold_control(|head| head.with_stamped_restore_head(global.version, cover, false))?;
                }
            }
            <rtdb_history::lineage::Restored as Schema>::NAME => {
                let rtdb_history::lineage::Restored { cap, position, at, root, kept, scope_change, previous_marker } = section.decode()?;
                let snapshot: rtdb_fold_persisted::sections::CensusSnapshot = global.sections
                    .section(<rtdb_fold_persisted::sections::CensusSnapshot as Schema>::NAME)
                    .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::MISSING_SNAPSHOT, "The restore entry carries no persisted census snapshot"))?
                    .decode()?;
                let restore = RestoreRecord {
                    position: position.0, cap: Timestamp(cap), at: global.version.0, through: at.0, root,
                    kept: kept.map(|kept| KeptFork { child: kept.child.0, name: kept.name }),
                    scope_change,
                    previous_marker: previous_marker.map(|marker| marker.0),
                };
                let restored = state.head().restored_shard(restore.clone())?;
                let meta = crate::head_extension::fold_restored(restored.meta.as_ref().clone(), rtdb_fold_persisted::HeadRestore {
                    marker: global.version, cap: position, cap_time: Timestamp(cap), home_position: None,
                });
                let restored = restored.with_meta(std::sync::Arc::new(meta)).with_restored_custody_edep(global.version, &global.sections)?;
                let census = restored.load_restore_census(&restore, &snapshot.entries, Some(own)).await?;
                state.rebase(restored.with_census(census))?;
            }
            <rtdb_fold_persisted::sections::CensusRegisterEdit as Schema>::NAME => {
                let edit: rtdb_fold_persisted::sections::CensusRegisterEdit = section.decode()?;
                let snapshot: rtdb_fold_persisted::sections::CensusSnapshot = global.sections
                    .section(<rtdb_fold_persisted::sections::CensusSnapshot as Schema>::NAME)
                    .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::MISSING_SNAPSHOT, "The census register edit carries no persisted census snapshot"))?
                    .decode()?;
                let head = state.head();
                let census = head.load_edited_census(edit.previous, &edit.declaration, &snapshot.entries, Some(own)).await?;
                state.rebase(head.clone().with_edited_census(global.version.0, census))?;
            }
            <rtdb_fold_persisted::sections::LineageMask as Schema>::NAME => {
                let mask: rtdb_fold_persisted::sections::LineageMask = section.decode()?;
                let snapshot: rtdb_fold_persisted::sections::CensusSnapshot = global.sections
                    .section(<rtdb_fold_persisted::sections::CensusSnapshot as Schema>::NAME)
                    .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::MISSING_SNAPSHOT, "The lineage mask carries no persisted census snapshot"))?
                    .decode()?;
                let head = state.head();
                let census = head.load_lineage_mask_census(&snapshot.entries, own).await?;
                let folded = crate::owner::reads::text_sum::fold_lineage_mask(head, own, global.version, &mask, census)?;
                state.rebase(crate::kept_owner::settle_masked_rows(folded, own, global.version, &mask.rows)?)?;
            }
            // SHARD-v2 A13: a history floor raise folds at home's version, as the live shard folds it.
            <rtdb_fold_persisted::sections::HistoryFloorRaised as Schema>::NAME => {
                state.fold_control(|meta| meta.fold_control_with(section, global.version.0, &crate::PlacedHead))?;
            }
            // R60 P1 carry settlement and R84 fence enrollment fold at home's version.
            <rtdb_fold_persisted::history::FencesEnrolled as Schema>::NAME
            | <rtdb_fold_persisted::history::CarriesFolded as Schema>::NAME => {
                state.fold_control(|owner| owner.fold_control(section, global.version.0))?;
            }
            _ => {}
        }
    }
    match &global.record {
        // A head folds home's global records as they land, above its own cut: the `Place` at `v` is already in a head
        // whose placement map's version is `v` or later, and folds there once (SHARD-v1 §9 step 3).
        Record::Shard(ShardRecord::Place { .. }) if global.version.0 <= state.head().meta.shard_placement().version() => Ok(()),
        Record::Shard(place @ ShardRecord::Place { .. }) => crate::placement::apply::fold_place(state, place, global.version.0, own),
        _ => {
            fold_table_free_meta(state, global.version, &global.sections)?;
            fold_bound_deletes(state, buffers, global.version, &global.sections, own).await
        }
    }
}

/// Folds what home's global record at `version` does to the escrowed-bound blocks lying at `own` (SHARD-v2 R59): a definition
/// that ends a bound deletes each block where its key names, as the live shard writer folds it
/// ([`crate::ShardWriter::fold_bound_deletes`]). Home's part folds its own frames whole.
async fn fold_bound_deletes(
    state: &mut TransactState, buffers: &Arc<BufferPool>, version: Version, sections: &rtdb_history::Entry, own: ShardId,
) -> Result<()> {
    let Some(TransactionRecord::Tx(tx)) = TransactionRecord::from_entry(sections, &rtdb_shard_proof::PlacedRecordFacts)? else { return Ok(()) };
    let folded = state.cut().basis.position();
    if own == ShardId::HOME || version.0 <= folded {
        return Ok(());
    }
    let Some(deletes) = tx.bound_deletes_at(state.head(), own) else { return Ok(()) };
    state.apply_prefetched(buffers, version.0, TransactionRecord::Tx(deletes)).await?;
    Ok(())
}

// Global-stamp and tenure-fence shells bind this fold and its replay caller together.
mod passive {
    use rtdb_tx::transact::{TransactState, TransactionRecord};
    use rtdb_value::{coord::Version, error::Result};

    /// Folds the metadata of the transaction an entry's `sections` carry (its metadata sections and `TxBatch`) that names no
    /// row (definitions, a released hold, generation floors and fence edits), stamped at home's cut, the global record's `version` and the time
    /// the transaction took, and the placement classes it declares into the table catalog. An entry without a transaction
    /// folds nothing here.
    pub(super) fn fold_table_free_meta(state: &mut TransactState, version: Version, sections: &rtdb_history::Entry) -> Result<()> {
        let Some(TransactionRecord::Tx(tx)) = rtdb_tx::transact::TransactionRecord::from_entry(sections, &rtdb_shard_proof::PlacedRecordFacts)? else {
            if let Some(edit) = rtdb_tx::transact::read_trust_only(sections)? {
                state.fold_control(|head| head.with_trust_revocations(&edit, version))?;
            }
            return Ok(());
        };
        state.fold_global(tx.metadata(), version.0, tx.receipt().system_time)?;
        state.fold_declared_placements(&tx)?;
        state.fold_erased_units(&tx, version.0)?;
        Ok(())
    }
}
