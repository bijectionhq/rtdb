//! Staged publication in a database of shards (SHARD-v2 R37, R57 §7, R56 K9/K10): which owner a part lives at, and what each
//! owner's settlement is judged by when the one `Xact` of a Publish installs it.
//!
//! - **Placement.** A part is keyed by its cell span ([`PartCell`]). It is staged at the owner of the span's first cell
//!   ([`part_custodian`]), as a receipt lies at its anchor's first cell, and its rows land, at Publish, at the owners of their
//!   own cells ([`part_owners`] names every owner the span reaches). A `Place` moves a part with its cells (a part across
//!   the boundary is held whole by both sides, `rtdb_writer::publication::Reach`), so a Publish reads every owner's root.
//! - **Settlement.** Each owner that holds parts releases them by an edit of its own staging root, prepared over the root it
//!   held ([`rtdb_writer::publication::Directory::prepare_publish_across`]). The coordinator judges each edit at its owner's
//!   state at the granted predecessor `v − 1` ([`judge_owner_settlement`]) and installs it in that owner's share of the `Xact`.

use std::collections::BTreeSet;

use rtdb_fold_persisted::{head::HeadState, history::{PlacedRange, ShardPlacement, StagingRootEdit}};
use rtdb_format::log_record::shard::ShardId;
use rtdb_tx::{publication::PartCell, transact::OwnerSettlement};
use rtdb_value::{cell::Cell, error::{Anomaly, Result}, labels::ReaderScopeToken, schema::Schema};

/// The shard a part staged at `cell` is staged at (SHARD-v2 R37, R57 §7): the owner of its span's first cell, home for a part
/// at the home cell. A Stage, a replacement and an Abandon of the part are ordered there.
pub fn part_custodian(placement: &ShardPlacement, cell: PartCell) -> ShardId {
    placement.owner(part_anchor_cell(cell)).shard
}

/// The cell a part staged at `cell` is held at: its span's first cell, the home cell for a part at the home cell. Its custodian
/// owns it, and a protected part's units register its place there (SHARD-v2 R37, §5.1 K3).
pub fn part_anchor_cell(cell: PartCell) -> Cell {
    match cell.cells() {
        None => Cell::Home,
        Some(span) => Cell::At(span.start),
    }
}

/// Every shard that owns a cell of a part staged at `cell` (SHARD-v2 R57 §2): the owners its rows land at when it is published,
/// and the owners a `Place` of any of its cells may hand it to. Home alone for a part at the home cell.
pub fn part_owners(placement: &ShardPlacement, cell: PartCell) -> BTreeSet<ShardId> {
    match cell.cells() {
        None => BTreeSet::from([placement.owner(Cell::Home).shard]),
        Some(span) => placement.range_owners(&PlacedRange::of_cells(span.start, span.end_wide())),
    }
}

/// The K6 removal of a plain scoped erase (SHARD-v2 §5.1 K6, R56): for each owner whose `heads` hold a staged part that carries
/// a unit of `closed`, the edit of its own staging root that discards every such part, prepared on `ground` over the root the
/// owner holds. The owner's copy of the erase folded the closure at `v`; this is the removal beside it. An owner that holds none
/// has no edit, so run again over the heads the edits produced it finds none: idempotent on a replayed copy.
pub async fn discard_closed_edits(
    ground: &rtdb_writer::publication::StagingGround, heads: &std::collections::BTreeMap<ShardId, HeadState>,
    closed: &BTreeSet<rtdb_value::unit_digest::UnitDigest>,
) -> Result<Vec<(ShardId, StagingRootEdit)>> {
    let directory = ground.directory();
    let mut edits = Vec::new();
    for (shard, head) in heads {
        if closed.is_empty() || head.meta.staging_root() == &rtdb_fold_persisted::history::StagingRoot::EMPTY {
            continue;
        }
        if let Some(removal) = directory.discard_closed_units(head.meta.staging_root(), closed).await? {
            edits.push((*shard, removal.edit));
        }
    }
    Ok(edits)
}

/// The removal of the parts whose stage lease lapsed (SHARD-v2 R37, R71): for each owner whose `heads` hold a leased part whose
/// deadline the keepers' witnessed lower bound `witnessed_lo` has reached, the edit of its own staging root that discards every
/// such part, prepared on `ground` over the root the owner holds. An owner that holds none has no edit, so run again over the heads
/// the edits produced it finds none: idempotent. The instant is the keepers' witness read at home, never a clock of the caller's.
pub async fn discard_lapsed_edits(
    ground: &rtdb_writer::publication::StagingGround, heads: &std::collections::BTreeMap<ShardId, HeadState>, witnessed_lo: rtdb_value::timestamp::Timestamp,
) -> Result<Vec<(ShardId, StagingRootEdit)>> {
    let directory = ground.directory();
    let mut edits = Vec::new();
    for (shard, head) in heads {
        if head.meta.staging_root() == &rtdb_fold_persisted::history::StagingRoot::EMPTY {
            continue;
        }
        if let Some((edit, _)) = directory.discard_lapsed(head.meta.staging_root(), witnessed_lo).await? {
            edits.push((*shard, edit));
        }
    }
    Ok(edits)
}

/// Judges one owner's settlement of a publication at `head`, that owner's state at the granted predecessor (SHARD-v2 R37, R56
/// K9, K10): its staging root is still the one the edit was prepared over, so the edit installs exactly the release it was built
/// as; and no unit its parts carry was closed by an erase folded since they were staged.
///
/// The check runs against each part's persisted decision fold set ([`rtdb_fold_persisted::history::StagedFoldSet`], captured at
/// its Stage's attach grant): a closing copy of one of its units that the fold set does not cover was folded after the part
/// was decided ([`closed_since_stage`]). A part from before fold sets were persisted carries none, and its Stage's refusal of a
/// unit closed then is the evidence: any closure present at `v − 1` came after it. Either way the install is refused as the
/// unit's erasure: a staged part is never decided again, so a retry could only meet the same closure.
///
/// The clearance is judged at each owner's grant (SHARD-v2 R64): a request admitted under a reader-scope token installs only
/// parts staged under that same token. A token no held part carries is forged or unadmitted at this owner and is refused; the
/// absence of a token is the least clearance and needs no part's. At N = 1 the request's token is the parts' own.
pub(crate) fn judge_owner_settlement(head: &HeadState, settlement: &OwnerSettlement, clearance: Option<ReaderScopeToken>) -> Result<()> {
    require_clearance(&settlement.staged_tokens, clearance)?;
    if head.meta.staging_root() != &settlement.edit.predecessor {
        return Err(Anomaly::from_code(rtdb_writer::errors::STAGING_ROOT_MOVED,
            "An owner's staged-publication directory moved between the Publish's preparation and its grant"));
    }
    let closed = head.snapshot().lineage_erasures();
    match closed_since_stage(head.meta.shard_placement(), &closed, settlement) {
        Some(unit) => Err(Anomaly::erased(unit.to_vec())),
        None => Ok(()),
    }
}

/// The first unit a part of `settlement` carries that is closed at the judged state (SHARD-v2 R56 K9, K10): first by a closing
/// copy `placement` folded that the part's persisted decision fold set does not cover, then by any closure the committed
/// family mask `closed` or a folded copy holds. A covered copy is one the part's Stage was decided under and refused then; it
/// still closes the unit, so it refuses too: nothing a fold set covers lets a row of an erased unit land.
pub(crate) fn closed_since_stage(
    placement: &ShardPlacement, closed: &rtdb_fold_core::erasure::LineageErasures, settlement: &OwnerSettlement,
) -> Option<[u8; 32]> {
    let uncovered = settlement.staged_units.iter().find_map(|staged| {
        let fold_set = staged.decision_fold_set.as_ref()?;
        staged.units.iter().map(|unit| unit.0)
            .find(|unit| placement.unit_closed_at(unit).is_some_and(|at| !fold_set.covers_copy(at)))
    });
    uncovered.or_else(|| settlement.units.iter().map(|unit| unit.0).find(|unit| closed.closes(unit) || placement.is_unit_erased(unit)))
}

/// Refuses a request admitted under `clearance` where a part its owner holds was staged under another token or none (SHARD-v2 R64).
fn require_clearance(staged: &BTreeSet<Option<ReaderScopeToken>>, clearance: Option<ReaderScopeToken>) -> Result<()> {
    match clearance {
        Some(token) if staged.iter().any(|held| *held != Some(token)) => Err(Anomaly::from_code(crate::errors::READER_SCOPE_NOT_ADMITTED,
            "A Publish's reader scope was not admitted for a part this owner holds")),
        _ => Ok(()),
    }
}

/// The units a Publish's decision would close by an erase by unit, by digest, in either arm (SHARD-v2 R56 §5.1): what its
/// `Xact` carries as `Xact.scoped` under its scoped grant (the coordinator's `transact_scoped`). Staged parts never carry an
/// erase (a Stage refuses one), so only the Publish's terminal part can.
pub(crate) fn scoped_erase_units(request: &rtdb_tx::transact::GuardedWrite) -> Vec<[u8; 32]> {
    let Some((_, submit)) = request.adapter_submit() else { return Vec::new() };
    let arms = submit.ops.iter().chain(submit.alternative.iter().flat_map(|alternative| alternative.on_false.iter()));
    let units: BTreeSet<[u8; 32]> = arms.filter_map(|op| match op {
        rtdb_typed::submit::Mutation::Erase(erase) => Some(erase.units.iter().map(|unit| rtdb_value::unit_digest::UnitDigest::of(unit).0)),
        _ => None,
    }).flatten().collect();
    units.into_iter().collect()
}

/// Whether `section` is a staging-root edit (SHARD-v2 R37).
pub(crate) fn is_staging_section(section: &rtdb_history::Section) -> bool { section.family() == <StagingRootEdit as Schema>::NAME }

#[cfg(test)]
mod tests {
    use rtdb_format::log_record::shard::{PlaceRange, ShardRecord};

    use super::*;

    /// SHARD-v2 R64: at an owner's grant a token is accepted only where every held part was staged under it; no token is the least
    /// clearance and is never refused. Written unrun.
    #[test]
    fn an_owners_grant_accepts_only_the_token_its_parts_were_staged_under() {
        let (token, other) = (ReaderScopeToken([1; 32]), ReaderScopeToken([2; 32]));
        let held = |tokens: &[Option<ReaderScopeToken>]| tokens.iter().copied().collect::<BTreeSet<_>>();
        assert!(require_clearance(&held(&[Some(token)]), Some(token)).is_ok());
        assert!(require_clearance(&held(&[]), Some(token)).is_ok(), "an owner that holds no part has nothing to refuse");
        for staged in [held(&[Some(other)]), held(&[None]), held(&[Some(token), None]), held(&[Some(token), Some(other)])] {
            assert_eq!(require_clearance(&staged, Some(token)).unwrap_err().code, crate::errors::READER_SCOPE_NOT_ADMITTED);
        }
        for staged in [held(&[Some(token)]), held(&[None]), held(&[Some(token), Some(other)])] {
            assert!(require_clearance(&staged, None).is_ok(), "the absence of a token is the least clearance");
        }
    }

    /// A map giving cells `[100, 200)` to shard 1 and `[200, 300)` to shard 2, home keeping the rest. Guessed fixture (unrun).
    fn placement() -> ShardPlacement {
        let place = |start: u64, end: u64, shard: u32| ShardRecord::Place {
            places: vec![PlaceRange::Cells { start: start.to_be_bytes(), end: Some(end.to_be_bytes()) }],
            shard: ShardId(shard), epoch: 1, seat: None,
        };
        ShardPlacement::default().fold_record(&place(100, 200, 1), 10).unwrap().fold_record(&place(200, 300, 2), 20).unwrap()
    }

    fn span(start: u64, last: u64) -> PartCell {
        PartCell::range(rtdb_value::cell::CellRange::new(start, Some(last + 1)).unwrap()).unwrap()
    }

    #[test]
    fn a_publish_names_the_units_its_terminal_erase_closes_and_nothing_else() {
        use rtdb_typed::submit::{EraseUnits, Mutation, Submit};
        let submit = |ops: Vec<Mutation>| rtdb_tx::transact::GuardedWrite::adapter([1; 32], Submit {
            database_id: [2; 32], retry_key: vec![3; 16], guards: Vec::new(), ops, alternative: None, within: None,
        });
        assert!(scoped_erase_units(&submit(Vec::new())).is_empty());
        let erase = Mutation::Erase(EraseUnits { units: [b"u".to_vec(), b"v".to_vec()].into(), permit: [7; 32], hold: None });
        let units = scoped_erase_units(&submit(vec![erase]));
        assert_eq!(units.len(), 2);
        assert!(units.contains(&rtdb_value::unit_digest::UnitDigest::of(b"u").0));
    }

    #[test]
    fn a_part_is_staged_at_the_owner_of_its_first_cell_and_reaches_every_owner_of_its_span() {
        let placement = placement();
        assert_eq!(part_custodian(&placement, PartCell::HOME), ShardId::HOME);
        assert_eq!(part_custodian(&placement, PartCell::at(Cell::At(150))), ShardId(1));
        assert_eq!(part_custodian(&placement, span(150, 250)), ShardId(1));
        assert_eq!(part_custodian(&placement, span(50, 150)), ShardId::HOME);
        assert_eq!(part_owners(&placement, span(150, 250)), BTreeSet::from([ShardId(1), ShardId(2)]));
        assert_eq!(part_owners(&placement, span(50, 120)), BTreeSet::from([ShardId::HOME, ShardId(1)]));
        assert_eq!(part_owners(&placement, PartCell::HOME), BTreeSet::from([ShardId::HOME]));
    }

    /// SHARD-v2 R56 K9, K10: an install is judged against each part's persisted decision fold set. Guessed fixture: an empty
    /// staging edit stands for the owner's release, which `closed_since_stage` does not read.
    #[test]
    fn k9_a_staged_part_is_refused_for_a_closure_its_fold_set_misses_and_for_any_closure_of_its_units() {
        use rtdb_fold_core::erasure::{LedgerMark, LineageErasures};
        use rtdb_fold_persisted::history::{StagedFoldSet, StagingRoot};
        use rtdb_tx::transact::StagedUnitFoldSet;
        use rtdb_value::unit_digest::UnitDigest;

        let at_stage = ShardPlacement::default().close_units(&[[1; 32]], 7);
        let fold_set = StagedFoldSet::capture(&at_stage, None, LedgerMark::empty()).unwrap();
        let at_install = at_stage.close_units(&[[2; 32]], 11);
        let settlement = |unit: u8, decision_fold_set: Option<StagedFoldSet>| {
            let units = BTreeSet::from([UnitDigest([unit; 32])]);
            OwnerSettlement {
                edit: StagingRootEdit { predecessor: StagingRoot::EMPTY, next: StagingRoot::EMPTY },
                units: units.clone(), staged_units: vec![StagedUnitFoldSet { units, decision_fold_set }],
                staged_tokens: BTreeSet::new(),
            }
        };
        let none = LineageErasures::none();
        assert_eq!(closed_since_stage(&at_install, &none, &settlement(2, Some(fold_set.clone()))), Some([2; 32]),
            "a closing copy folded after the part's decision refuses it");
        assert_eq!(closed_since_stage(&at_install, &none, &settlement(1, Some(fold_set.clone()))), Some([1; 32]),
            "a closure the fold set covers still closes the unit");
        assert_eq!(closed_since_stage(&at_install, &none, &settlement(2, None)), Some([2; 32]),
            "a part from before fold sets is judged by every closure present");
        assert_eq!(closed_since_stage(&at_install, &none, &settlement(3, Some(fold_set))), None, "an open unit installs");
    }
}
