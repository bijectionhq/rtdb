//! Retained place pages and publication evidence over a captured typed table.

use rtdb_fold_persisted::{head::HeadState, index::visit_occupancy_runs, snapshot::Snapshot};
use rtdb_format::log_record::shard::ShardId;
use rtdb_index::read_token::{DerivedReadToken, TokenPayload};
use rtdb_shard::ShardReads;
use rtdb_typed::{model::TableName, place_census::{Census, Cursor, ObservedPage, named_hold}};
use rtdb_value::{coord::{TimedCut, Version}, error::{Anomaly, Result}, id::TableRef, labels::{ReaderScope, RowAccess}};
use sha2::{Digest, Sha256};
use std::{num::NonZeroUsize, sync::Arc};

use crate::{read_capture::CapturedHead, read_files::DatabaseFiles, read_tokens::ReadTokens};

/// Commits to `table`'s retained files as `snapshot` lists them, each with its data object and inherited fork cap.
fn stamp_files(stamp: &mut Sha256, snapshot: &Snapshot, table: &TableRef) {
    let tries = snapshot.trie_entries(table);
    stamp.update((tries.len() as u64).to_be_bytes());
    for trie in tries {
        let key = trie.key.to_string();
        stamp.update((key.len() as u64).to_be_bytes());
        stamp.update(key.as_bytes());
        if let Some(data) = trie.data_object() {
            stamp.update([1]);
            stamp.update(data.sha256);
        } else {
            stamp.update([0]);
        }
        if let Some(cap) = trie.fork_cap {
            stamp.update([1]);
            stamp.update(cap.position.to_be_bytes());
            stamp.update(cap.system_time.0.to_be_bytes());
        } else {
            stamp.update([0]);
        }
        // A masked file is read at its owned cells (SHARD-v2 R60 P1 §5): the stamp names them, and a file read whole, as
        // every file of a database never placed is, adds nothing, so its stamp is unchanged.
        if let Some(owned) = &trie.owned {
            stamp.update([2]);
            stamp.update((owned.runs().len() as u64).to_be_bytes());
            for run in owned.runs() {
                stamp.update(run.start.to_be_bytes());
                stamp.update(run.end.map_or(u128::from(u64::MAX) + 1, u128::from).to_be_bytes());
            }
        }
    }
}

/// The complete cell inventory of a placed census at its pinned cut (R77, SHARD-v2 R57 §4): every owner in shard order, the
/// cells it holds at the cut by the reader's map, and its retained files of the table.
fn placed_inventory(reads: &ShardReads, parts: &[(ShardId, HeadState)], table: &TableRef, at: u64) -> Result<[u8; 32]> {
    let mut stamp = Sha256::new_with_prefix(b"rtdb.read/place-census-owners/v1\0");
    stamp.update((parts.len() as u64).to_be_bytes());
    for (shard, head) in parts {
        stamp.update(shard.0.to_be_bytes());
        let cells = reads.placement.cells_of_at(*shard, at)?;
        stamp.update((cells.len() as u64).to_be_bytes());
        for range in cells {
            stamp.update(range.start.to_be_bytes());
            match range.end {
                Some(end) => {
                    stamp.update([1]);
                    stamp.update(end.to_be_bytes());
                }
                None => stamp.update([0]),
            }
        }
        stamp_files(&mut stamp, head.snapshot(), table);
    }
    Ok(stamp.finalize().into())
}

/// Reads one page of `table`'s retained places at `cut`. A placed database's page is read by `owners` across every owner of the
/// database under one pinned cut, whose complete cell inventory is certified and whose owners' postings are merged by cell
/// custody ([`rtdb_shard::merged_occupancy`]); its cut's time is the version line's there. `None` where no reader of every
/// owner runs here, which refuses a placed census retryably.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn page(
    head: &CapturedHead, storage: &DatabaseFiles, tokens: &ReadTokens, scope: &ReaderScope,
    table: TableName, cut: TimedCut, resume: Option<Cursor>, limit: NonZeroUsize, hold_name: Option<String>,
    owners: Option<&ShardReads>, report: &rtdb_typed::read::ReadReport,
) -> Result<ObservedPage> {
    let placed_from = head.shard_placement().mark_fold_state().placed_from();
    let placed = placed_from > 0 && cut.basis.position() >= placed_from;
    let evidence = head.owner_read_evidence();
    if placed {
        report.observe_placed_edep(evidence.mask_covers().max())?;
    } else {
        report.observe_cover(evidence.edep_at(cut.basis.version())?)?;
    }
    let name = table.table_ref();
    let definition = head.fold().meta.definition_at_version(&name, cut.basis.version())
        .filter(|definition| !definition.dropped).ok_or_else(|| rtdb_typed::read::unknown_table(&table))?;
    if scope.for_table(crate::visibility::visibility_at_cut(head, &name, cut.basis).is_some()) != RowAccess::All {
        return Err(Anomaly::from_code(crate::errors::DATABASE_NOT_GRANTED,
            "A complete place census needs authority over every row of the table"));
    }
    if head.fold().catalog().retirement(&name).is_some() {
        return Err(Anomaly::from_code(rtdb_writer::errors::CUT_RETIRED, "The selected table's retained inventory is retired"));
    }
    let files = storage.engine_files();
    let floor = head.history_floor().0.to_be_bytes();
    let census = Census {
        table: &table,
        generation: definition.generation,
        cut,
        incarnation: head.incarnation_at(head.cut().basis.position()),
        scope,
        erasure: head.erasure_fingerprint(),
    };
    // R81: the caller's live named hold as home's head records it; a placed database's owners must each keep the same one.
    let hold = hold_name.map(|name| {
        let pin = head.fold().meta.pin(&name).filter(|pin| pin.time >= head.history_floor());
        let floor = head.raised_floor().map_or(Version(0), |floor| Version(floor.position));
        named_hold(name, pin, floor)
    }).transpose()?;
    let page = if !placed {
        let open = rtdb_fold_persisted::read::open(head.fold(), cut, std::slice::from_ref(&name)).await?;
        let window = if let Some(hold) = &hold {
            census.held_window(resume.as_ref(), hold, limit)?
        } else {
            let mut inventory = Sha256::new_with_prefix(b"rtdb.read/place-census-files/v1\0");
            stamp_files(&mut inventory, open.snapshot(), &name);
            census.window(resume.as_ref(), floor, inventory.finalize().into(), limit)?
        };
        let mut frontier = window.frontier();
        visit_occupancy_runs(
            open.snapshot(), files, &name, window.range(), cut.basis.position(), files.read_memory(),
            |entries| frontier.offer_run(entries, definition.generation),
        ).await?;
        window.finish(frontier.extents())?
    } else {
        let reads = owners.ok_or_else(|| Anomaly::from_code(rtdb_writer::errors::INCOMPLETE,
            "No reader of every owner runs on this node for the census of a placed database"))?;
        // Each page of a census under a named hold is a fresh cut (R81) at which every owner keeps that hold.
        let pinned = match &hold {
            Some(hold) => reads.held_census_cut(cut.basis.version(), hold).await?,
            None => reads.census_cut(cut.basis.version()).await?,
        };
        crate::read_capture::observe_pinned_edep(report, &pinned)?;
        pinned.require_held()?;
        let source = rtdb_shard::SectionSource::new(Arc::clone(files), Arc::clone(files.read_memory()));
        let cut = TimedCut { system_time: pinned.time(&source).await?, ..cut };
        let parts: Vec<(ShardId, HeadState)> = pinned.parts().map(|part| (part.shard(), part.head().clone())).collect();
        let erasure = rtdb_shard::census_erasure(pinned.family(), &parts, pinned.version());
        let page = if let Some(hold) = &hold {
            // The owners' admitted runs, each filtered to the cells its owner holds at this cut, fill the one bounded frontier of
            // the held window, which binds no file inventory: a flush or a compaction of any owner leaves the traversal good.
            let window = Census { cut, erasure, ..census }.held_window(resume.as_ref(), hold, limit)?;
            let mut frontier = window.frontier();
            rtdb_shard::offer_owner_occupancy(
                &mut frontier, definition.generation, &parts, &reads.placement, files, files.read_memory(), &name, window.range(),
                pinned.version(),
            ).await?;
            window.finish(frontier.extents())?
        } else {
            let inventory = placed_inventory(reads, &parts, &name, pinned.version().0)?;
            let window = Census { cut, erasure, ..census }.window(resume.as_ref(), floor, inventory, limit)?;
            let merged = rtdb_shard::merged_occupancy(
                &parts, &reads.placement, files, files.read_memory(), &name, window.range(), pinned.version(),
            ).await?;
            window.page(&merged.read())?
        };
        // The lease that held the owners' retention must still hold once every posting was read.
        pinned.require_held()?;
        page
    };
    let page = page.seal(
        |cursor| async move { tokens.seal_place_census_cursor(&cursor).await },
        |evidence| async move { tokens.seal_witness(&evidence).await?.ok_or_else(DerivedReadToken::invalid) },
    ).await?;
    Ok(ObservedPage { page, custody_edep: report.evidence().cover, placed })
}
