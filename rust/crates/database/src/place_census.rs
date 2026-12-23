//! Retained place pages and publication evidence over a captured typed table.

use rtdb_fold_persisted::{head::HeadState, index::visit_occupancy_runs, snapshot::Snapshot};
use rtdb_index::read_token::{DerivedReadToken, TokenPayload};
use rtdb_typed::{model::TableName, place_census::{Census, Cursor, ObservedPage, named_hold}};
use rtdb_value::{coord::{TimedCut, Version}, error::{Anomaly, Result}, id::TableRef, labels::{ReaderScope, RowAccess}};
use sha2::{Digest, Sha256};
use std::{num::NonZeroUsize, sync::Arc};

use crate::{read_capture::CapturedHead, read_files::DatabaseFiles, read_tokens::ReadTokens};

fn stamp_cap(stamp: &mut Sha256, cap: Option<rtdb_catalog::ForkCap>) {
    if let Some(cap) = cap {
        stamp.update([if cap.valid_time.is_some() { 2 } else { 1 }]);
        stamp.update(cap.position.to_be_bytes());
        stamp.update(cap.system_time.0.to_be_bytes());
        if let Some(valid_time) = cap.valid_time {
            stamp.update(valid_time.0.to_be_bytes());
        }
    } else {
        stamp.update([0]);
    }
}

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
        stamp_cap(stamp, trie.fork_cap);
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


/// Reads one page of retained places at the captured cut.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn page(
    head: &CapturedHead, storage: &DatabaseFiles, tokens: &ReadTokens, scope: &ReaderScope,
    table: TableName, cut: TimedCut, resume: Option<Cursor>, limit: NonZeroUsize, hold_name: Option<String>,
    report: &rtdb_typed::read::ReadReport,
) -> Result<ObservedPage> {
    report.observe_cover(head.owner_read_evidence().edep_at(cut.basis.version())?)?;
    let name = table.table_ref();
    let definition = head.fold().meta.definition_at_version(&name, cut.basis.version())
        .filter(|definition| !definition.dropped).ok_or_else(|| rtdb_typed::read::unknown_table(&table))?;
    if scope.for_table(crate::visibility::visibility_at_cut(head, &name, cut.basis).is_some()) != RowAccess::All {
        return Err(Anomaly::from_code(crate::errors::DATABASE_NOT_GRANTED,
            "A complete place census needs authority over every row of the table"));
    }
    if head.fold().catalog().retirement(&name).is_some() {
        return Err(Anomaly::from_code(rtdb_fold_persisted::errors::CUT_RETIRED, "The selected table's retained inventory is retired"));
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
    let page = {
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
    };
    let page = page.seal(
        |cursor| async move { tokens.seal_place_census_cursor(&cursor).await },
        |evidence| async move { tokens.seal_witness(&evidence).await?.ok_or_else(DerivedReadToken::invalid) },
    ).await?;
    Ok(ObservedPage { page, order_time: head.order_time(cut), custody_edep: report.evidence().cover })
}

#[test]
fn census_stamp_distinguishes_valid_time_cuts() {
    use rtdb_value::timestamp::Timestamp;

    let digest = |valid_time| {
        let mut stamp = Sha256::new();
        stamp_cap(&mut stamp, Some(rtdb_catalog::ForkCap {
            at: 4, position: 3, system_time: Timestamp(30), valid_time,
        }));
        stamp.finalize()
    };
    assert_ne!(digest(Some(Timestamp(5))), digest(Some(Timestamp(6))));
    assert_ne!(digest(Some(Timestamp(0))), digest(None));
}
