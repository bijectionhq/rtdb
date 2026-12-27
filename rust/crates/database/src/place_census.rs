//! Retained place pages and publication evidence over a captured typed table.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod hosted;
#[path = "place_census_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod place_census_step;
use place_census_step as stamp_step;

use rtdb_fold_persisted::{head::HeadState, index::visit_occupancy_runs, snapshot::Snapshot};
use rtdb_index::read_token::{DerivedReadToken, TokenPayload};
use rtdb_typed_model::model::TableName;
use rtdb_typed_engine::place_census::{named_hold, Census, Cursor, ObservedPage};
use {rtdb_value::{coord::TimedCut, error::{Anomaly, Result}, id::TableRef}, rtdb_domain::scope::{ScopeFilter, RowAccess}};
use sha2::{Digest, Sha256};
use std::{num::NonZeroUsize, sync::Arc};

use rtdb_adapter_feeds::{read_capture::CapturedHead, read_files::DatabaseFiles, read_tokens::ReadTokens};

fn stamp_cap(stamp: &mut Sha256, cap: Option<rtdb_catalog::ForkCap>) {
    let (tag, fields) = stamp_step::cap_fields(cap.map(|cap| {
        (cap.position, cap.system_time.0, cap.valid_time.map(|time| time.0))
    }));
    stamp.update([tag]);
    if let Some((head, valid)) = fields {
        stamp.update(head.to_be_bytes());
        if let Some(time) = valid {
            stamp.update(time.to_be_bytes());
        }
    }
}

/// Commits to `table`'s retained files as `snapshot` lists them, each with its data object and inherited fork cap.
fn stamp_files(stamp: &mut Sha256, snapshot: &Snapshot, table: &TableRef) {
    let tries = snapshot.trie_catalog().current_tries(table);
    stamp.update(stamp_step::length_word(tries.len()).to_be_bytes());
    for trie in tries {
        let key = trie.key.to_string();
        stamp.update(stamp_step::length_word(key.len()).to_be_bytes());
        stamp.update(key.as_bytes());
        let object = trie.data_object();
        stamp.update([stamp_step::data_tag(object.is_some())]);
        if let Some(data) = object {
            stamp.update(data.sha256);
        }
        stamp_cap(stamp, trie.fork_cap);
    }
}


fn census_table(head: &CapturedHead, table: &TableName, cut: TimedCut, scope: &ScopeFilter) -> Result<(TableRef, u64)> {
    let name = table.table_ref();
    let found = head.state().meta.definition_at_version(&name, cut.basis.version());
    let access = scope.for_table(rtdb_adapter_feeds::scope_filter::scope_column_at_cut(head, &name, cut.basis).is_some());
    match hosted::select_table(found.map(|entry| (entry.generation, entry.dropped)), access == RowAccess::All) {
        hosted::Selection::Unknown => Err(rtdb_typed_engine::read::unknown_table(table)),
        hosted::Selection::Restricted => Err(Anomaly::from_code(crate::errors::DATABASE_NOT_GRANTED,
            "A complete place census needs authority over every row of the table")),
        hosted::Selection::Read(generation) => Ok((name, generation)),
    }
}

/// Reads one page of retained places at the captured cut.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn page(
    head: &CapturedHead, storage: &DatabaseFiles, tokens: &ReadTokens, scope: &ScopeFilter,
    table: TableName, cut: TimedCut, resume: Option<Cursor>, limit: NonZeroUsize, hold_name: Option<String>,
    report: &rtdb_typed_engine::read::ReadReport,
) -> Result<ObservedPage> {
    report.observe_cover(head.owner_read_evidence().edep_at(cut.basis.version())?)?;
    let (name, generation) = census_table(head, &table, cut, scope)?;
    let files = storage.engine_files();
    let floor = head.history_floor().0.to_be_bytes();
    let census = Census {
        table: &table,
        generation,
        cut,
        incarnation: head.incarnation_at(head.cut().basis.position()),
        scope,
        erasure: head.erasure_fingerprint(),
    };
    // R81: the caller's live named hold as home's head records it; a placed database's owners must each keep the same one.
    let hold = hold_name.map(|name| {
        let held = head.state().meta.pin(&name).map(|pin| (pin.time.0, pin));
        let pin = hosted::retained_pin(held, head.history_floor().0);
        let floor = head.floor_version();
        named_hold(name, pin, floor)
    }).transpose()?;
    let page = {
        let open = rtdb_fold_persisted::read::open(head.state(), cut, std::slice::from_ref(&name)).await?;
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
            |entries| frontier.offer_run(entries, generation),
        ).await?;
        window.finish(frontier.extents())?
    };
    let page = page.seal(
        |cursor| async move { tokens.seal_place_census_cursor(&cursor).await },
        |evidence| async move { tokens.seal_witness(&evidence).await?.map(|token| token.encode()).ok_or_else(DerivedReadToken::invalid) },
    ).await?;
    Ok(ObservedPage { page, order_time: head.order_time(cut), custody_edep: report.evidence().cover })
}

#[test]
fn a_census_needs_a_live_table_whole_access_and_a_retained_enrollment() {
    use hosted::{Selection, retained_pin, select_table};

    assert!(matches!(select_table::<u64>(None, false), Selection::Unknown));
    assert!(matches!(select_table(Some((9, true)), false), Selection::Unknown));
    assert!(matches!(select_table(Some((9, true)), true), Selection::Unknown));
    assert!(matches!(select_table(Some((9, false)), false), Selection::Restricted));
    assert!(matches!(select_table(Some((9, false)), true), Selection::Read(9)));
    assert_eq!(retained_pin(Some((-3, 42)), -3), Some(42));
    assert_eq!(retained_pin(Some((-3, 42)), -2), None);
    assert_eq!(retained_pin::<u64>(None, -3), None);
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
    let mut absent = Sha256::new();
    stamp_cap(&mut absent, None);
    assert_ne!(absent.finalize(), digest(None));
    assert_ne!(digest(Some(Timestamp(5))), digest(Some(Timestamp(6))));
    assert_ne!(digest(Some(Timestamp(0))), digest(None));
}
