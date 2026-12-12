//! CUT-C and CUT-L restrict a placed loss to the prefix before unsettled Xacts.

use std::collections::BTreeSet;

use rtdb_fold_persisted::history::RaisedFloor;
use rtdb_format::log_record::shard::ShardId;
use rtdb_value::{coord::Version, error::{Anomaly, Result}, timestamp::Timestamp};

use crate::multi::xacts::{HolderDebt, held::UnsettledHold};

/// The caller takes unresolved Helds from lost and surviving data streams and joins the
/// open ledger, owed Marks and decisions with unsettled holders under X9-E.
pub(crate) fn restrict_xact_loss(
    lost: &BTreeSet<ShardId>,
    recovery_bound: Version,
    history_floor: Version,
    held: impl IntoIterator<Item = (ShardId, UnsettledHold)>,
    unsettled: impl IntoIterator<Item = HolderDebt>,
    snap: impl FnOnce(Version) -> Result<Version>,
) -> Result<Version> {
    let unsettled_cut = cut_before_unsettled(lost, held, unsettled)?;
    let bound = unsettled_cut.map_or(recovery_bound, |cut| recovery_bound.min(cut));
    let cut = snap(bound)?;
    if cut > bound {
        return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "Snapping a loss cut cannot raise it"));
    }
    if unsettled_cut.is_some() && cut < history_floor {
        return Err(Anomaly::from_code(crate::errors::LOSS_CUT_BELOW_FLOOR,
            "The cut below unsettled Xacts is below the retained history floor")
            .with_context("cut", cut.0.to_string().into())
            .with_context("floor", history_floor.0.to_string().into()));
    }
    Ok(cut)
}

/// Calculate the placed loss bound before sealing any lost Keeper head.
/// The preceding FenceIntents freeze the set of Xacts that could change the bound.
/// The floor must have been established by the Z8 cutover or a later Z3 raise.
/// A fixed floor survives any later downward normalisation of a bound at or above it.
pub(crate) fn preflight_owner_loss(
    lost: &BTreeSet<ShardId>,
    recovery_bound: Version,
    joined_time: Option<Timestamp>,
    history_floor: Option<RaisedFloor>,
    held: impl IntoIterator<Item = (ShardId, UnsettledHold)>,
    unsettled: impl IntoIterator<Item = HolderDebt>,
) -> Result<Version> {
    let candidate = cut_before_unsettled(lost, held, unsettled)?
        .map_or(recovery_bound, |cut| recovery_bound.min(cut));
    if let Some(floor) = history_floor {
        check_fixed_loss_floor(floor, candidate, joined_time)?;
    }
    Ok(candidate)
}

/// A fixed point at or below the candidate survives every later downward normalisation.
pub(in crate::multi) fn check_fixed_loss_floor(floor: RaisedFloor, candidate: Version, joined_time: Option<Timestamp>) -> Result<()> {
    if candidate < Version(floor.position) || joined_time.is_some_and(|time| time < floor.time) {
        return Err(Anomaly::from_code(crate::errors::LOSS_CUT_BELOW_FLOOR,
            "The cut required by the owner loss or joined restore precedes the retained history floor")
            .with_context("bound", candidate.0.to_string().into())
            .with_context("floor", floor.position.to_string().into()));
    }
    Ok(())
}

fn cut_before_unsettled(
    lost: &BTreeSet<ShardId>,
    held: impl IntoIterator<Item = (ShardId, UnsettledHold)>,
    unsettled: impl IntoIterator<Item = HolderDebt>,
) -> Result<Option<Version>> {
    let held = held.into_iter().filter_map(|(holder, hold)| {
        (lost.contains(&holder) || lost.contains(&hold.coordinator)).then_some(hold.v)
    });
    let unfinished = unsettled.into_iter().filter_map(|debt| {
        (lost.contains(&debt.holder) || lost.contains(&debt.coordinator)).then_some(debt.v)
    });
    held.chain(unfinished).min().map(|version| {
        version.0.checked_sub(1).map(Version).ok_or_else(|| Anomaly::from_code(
            rtdb_log::errors::LOG_CORRUPTED, "An unsettled Xact must follow version zero"))
    }).transpose()
}

#[cfg(test)]
mod tests {
    use crate::multi::xacts::take::HolderSlots;

    use super::*;

    const LOST: ShardId = ShardId(1);
    const SURVIVOR: ShardId = ShardId(2);
    const OTHER: ShardId = ShardId(3);

    fn debt(v: u64, coordinator: ShardId, holder: ShardId) -> HolderDebt {
        HolderDebt { v: Version(v), coordinator, holder }
    }

    fn held(v: u64, coordinator: ShardId) -> UnsettledHold {
        UnsettledHold {
            v: Version(v), coordinator, coordinator_epoch: 7, transaction: [4; 32],
            slots: HolderSlots { held_at: Version(v - 1), terminal_at: Version(v + 2) },
            terminal_time: rtdb_value::timestamp::Timestamp(207),
        }
    }

    #[test]
    fn loss_preflight_after_home_failover_accepts_the_exact_fixed_floor_without_a_candidate_time() {
        let lost = BTreeSet::from([LOST]);
        let holds = [(SURVIVOR, held(12, LOST))];
        let ledger_or_marks = [debt(13, LOST, SURVIVOR)];
        let floor = RaisedFloor { position: 11, time: Timestamp(100) };
        let plan = |bound, joined| preflight_owner_loss(&lost, bound, joined, Some(floor), holds, ledger_or_marks);
        assert_eq!(plan(Version(20), None).unwrap(), Version(11));
        assert_eq!(plan(Version(20), Some(Timestamp(100))).unwrap(), Version(11));
        assert_eq!(plan(Version(10), None).unwrap_err().code, crate::errors::LOSS_CUT_BELOW_FLOOR);
        assert_eq!(plan(Version(20), Some(Timestamp(99))).unwrap_err().code, crate::errors::LOSS_CUT_BELOW_FLOOR);
    }

    #[test]
    fn owner_loss_preflight_limits_the_cut_by_mark_debt_even_without_a_reported_held() {
        let lost = BTreeSet::from([LOST]);
        let floor = RaisedFloor { position: 11, time: Timestamp(100) };
        let refused = preflight_owner_loss(&lost, Version(20), None, Some(floor), [],
            [debt(11, LOST, SURVIVOR)]).unwrap_err();
        assert_eq!(refused.code, crate::errors::LOSS_CUT_BELOW_FLOOR);
    }

    #[test]
    fn xact_loss_cut_keeps_both_lost_holder_and_lost_coordinator_below_their_open_xacts() {
        let lost = BTreeSet::from([LOST]);
        for (holds, owed, cut) in [
            (vec![(LOST, held(10, SURVIVOR))], vec![], 9),
            (vec![(SURVIVOR, held(12, LOST))], vec![], 11),
            (vec![], vec![debt(8, LOST, SURVIVOR)], 7),
            (vec![(SURVIVOR, held(12, LOST)), (LOST, held(10, OTHER))], vec![debt(13, LOST, SURVIVOR)], 9),
            (vec![(SURVIVOR, held(8, OTHER))], vec![debt(9, OTHER, SURVIVOR)], 30),
        ] {
            let restricted = restrict_xact_loss(&lost, Version(30), Version(0), holds, owed, Ok).unwrap();
            assert_eq!(restricted, Version(cut));
        }
    }

    #[test]
    fn xact_loss_cut_refuses_below_floor_after_snapping_tied_versions() {
        let lost = BTreeSet::from([LOST]);
        let owed = [debt(10, LOST, SURVIVOR)];
        let refused = restrict_xact_loss(&lost, Version(25), Version(9), [], owed, |cut| {
            assert_eq!(cut, Version(9));
            Ok(Version(8))
        }).unwrap_err();
        assert_eq!(refused.code, crate::errors::LOSS_CUT_BELOW_FLOOR);

        let cut = restrict_xact_loss(&lost, Version(25), Version(9), [], owed, Ok).unwrap();
        assert_eq!(cut, Version(9));
    }

    #[test]
    fn owner_loss_preflight_keeps_the_lost_holder_named_by_a_resumed_mark() {
        use std::collections::BTreeMap;
        use crate::multi::xacts::{Predicted, XactLedger};

        let v = Version(12);
        let predicted = BTreeMap::from([(v, Predicted { coordinator: SURVIVOR, participants: BTreeSet::from([LOST]) })]);
        let ledger = XactLedger::resumed(&[], &predicted, []);
        let cut = |shard| preflight_owner_loss(
            &BTreeSet::from([shard]), Version(20), None, None, [], ledger.unsettled_holders(),
        );
        assert_eq!(cut(LOST).unwrap(), Version(11));
        assert_eq!(cut(SURVIVOR).unwrap(), Version(11));
        assert_eq!(cut(OTHER).unwrap(), Version(20));
    }
}
