//! CUT-C and CUT-L restrict a placed loss to the prefix before unsettled Xacts.

use std::{collections::BTreeSet, future::Future};

use rtdb_fold_persisted::history::RaisedFloor;
use rtdb_format::log_record::shard::ShardId;
use rtdb_value::{coord::Version, error::{Anomaly, Result}, timestamp::Timestamp};

use crate::multi::xacts::held::UnsettledHold;

/// The caller takes unresolved Helds from lost and surviving data streams and joins the
/// open ledger, owed Marks and decisions with unsettled holders under X9-E.
pub(crate) fn restrict_xact_loss(
    lost: &BTreeSet<ShardId>,
    recovery_bound: Version,
    history_floor: Version,
    held: impl IntoIterator<Item = (ShardId, UnsettledHold)>,
    unsettled: impl IntoIterator<Item = (ShardId, Version)>,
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
/// An exact time lookup may fall back to retained data if Home's grant cache has a gap.
pub(crate) async fn preflight_owner_loss<ReadTime>(
    lost: &BTreeSet<ShardId>,
    recovery_bound: Version,
    joined_at: Option<Version>,
    history_floor: Option<RaisedFloor>,
    held: impl IntoIterator<Item = (ShardId, UnsettledHold)>,
    unsettled: impl IntoIterator<Item = (ShardId, Version)>,
    time_at: impl FnOnce(Version) -> ReadTime,
) -> Result<Version>
where
    ReadTime: Future<Output = Result<Option<Timestamp>>>,
{
    let candidate = cut_before_unsettled(lost, held, unsettled)?.into_iter()
        .chain(joined_at)
        .fold(recovery_bound, Version::min);
    let Some(floor) = history_floor else { return Ok(candidate) };
    let below_floor = || Anomaly::from_code(crate::errors::LOSS_CUT_BELOW_FLOOR,
        "The worst-case tie snap crosses the retained history floor")
        .with_context("bound", candidate.0.to_string().into())
        .with_context("floor", floor.position.to_string().into());
    if candidate <= Version(floor.position) {
        return Err(below_floor());
    }
    // V11 and RC5: the first version of the candidate's time is above the floor
    // precisely when that time is strictly later than the floor's committed time.
    let time = time_at(candidate).await?.ok_or_else(|| Anomaly::from_code(rtdb_log::errors::LOG_UNAVAILABLE,
        "The loss preflight could not prove the cut's time on the version line"))?;
    if time <= floor.time {
        return Err(below_floor());
    }
    Ok(candidate)
}

fn cut_before_unsettled(
    lost: &BTreeSet<ShardId>,
    held: impl IntoIterator<Item = (ShardId, UnsettledHold)>,
    unsettled: impl IntoIterator<Item = (ShardId, Version)>,
) -> Result<Option<Version>> {
    let held = held.into_iter().filter_map(|(holder, hold)| {
        (lost.contains(&holder) || lost.contains(&hold.coordinator)).then_some(hold.v)
    });
    let unfinished = unsettled.into_iter().filter_map(|(coordinator, v)| lost.contains(&coordinator).then_some(v));
    held.chain(unfinished).min().map(|version| {
        version.0.checked_sub(1).map(Version).ok_or_else(|| Anomaly::from_code(
            rtdb_log::errors::LOG_CORRUPTED, "An unsettled Xact must follow version zero"))
    }).transpose()
}

#[cfg(test)]
mod tests {
    use std::future::ready;

    use crate::multi::xacts::take::HolderSlots;

    use super::*;

    const LOST: ShardId = ShardId(1);
    const SURVIVOR: ShardId = ShardId(2);
    const OTHER: ShardId = ShardId(3);

    fn held(v: u64, coordinator: ShardId) -> UnsettledHold {
        UnsettledHold {
            v: Version(v), coordinator, coordinator_epoch: 7, transaction: [4; 32],
            slots: HolderSlots { held_at: Version(v - 1), terminal_at: Version(v + 2) },
            terminal_time: rtdb_value::timestamp::Timestamp(207),
        }
    }

    #[tokio::test]
    async fn owner_loss_preflight_checks_the_joined_and_cut_c_bounds_at_the_worst_case_tie() {
        let lost = BTreeSet::from([LOST]);
        let holds = [(SURVIVOR, held(12, LOST))];
        let ledger_or_marks = [(LOST, Version(13))];
        let floor = RaisedFloor { position: 8, time: Timestamp(100) };
        let plan = |joined, at| preflight_owner_loss(
            &lost, Version(20), joined, Some(floor), holds, ledger_or_marks, move |candidate| {
                assert_eq!(candidate, joined.unwrap_or(Version(11)));
                ready(Ok(at))
            },
        );

        assert_eq!(plan(None, Some(Timestamp(101))).await.unwrap(), Version(11));
        assert_eq!(plan(Some(Version(9)), Some(Timestamp(101))).await.unwrap(), Version(9));
        assert_eq!(plan(Some(Version(9)), Some(Timestamp(100))).await.unwrap_err().code, crate::errors::LOSS_CUT_BELOW_FLOOR);
        assert_eq!(plan(Some(Version(8)), Some(Timestamp(101))).await.unwrap_err().code, crate::errors::LOSS_CUT_BELOW_FLOOR);
        assert_eq!(plan(None, None).await.unwrap_err().code, rtdb_log::errors::LOG_UNAVAILABLE);
    }

    #[tokio::test]
    async fn owner_loss_preflight_limits_the_cut_by_mark_debt_even_without_a_reported_held() {
        let lost = BTreeSet::from([LOST]);
        let floor = RaisedFloor { position: 11, time: Timestamp(100) };
        let refused = preflight_owner_loss(&lost, Version(20), None, Some(floor), [],
            [(LOST, Version(11))], |_| async { panic!("The bound is already below the floor") }).await.unwrap_err();
        assert_eq!(refused.code, crate::errors::LOSS_CUT_BELOW_FLOOR);
    }

    #[test]
    fn xact_loss_cut_keeps_both_lost_holder_and_lost_coordinator_below_their_open_xacts() {
        let lost = BTreeSet::from([LOST]);
        for (holds, owed, cut) in [
            (vec![(LOST, held(10, SURVIVOR))], vec![], 9),
            (vec![(SURVIVOR, held(12, LOST))], vec![], 11),
            (vec![], vec![(LOST, Version(8))], 7),
            (vec![(SURVIVOR, held(12, LOST)), (LOST, held(10, OTHER))], vec![(LOST, Version(13))], 9),
            (vec![(SURVIVOR, held(8, OTHER))], vec![(OTHER, Version(9))], 30),
        ] {
            let restricted = restrict_xact_loss(&lost, Version(30), Version(0), holds, owed, Ok).unwrap();
            assert_eq!(restricted, Version(cut));
        }
    }

    #[test]
    fn xact_loss_cut_refuses_below_floor_after_snapping_tied_versions() {
        let lost = BTreeSet::from([LOST]);
        let owed = [(LOST, Version(10))];
        let refused = restrict_xact_loss(&lost, Version(25), Version(9), [], owed, |cut| {
            assert_eq!(cut, Version(9));
            Ok(Version(8))
        }).unwrap_err();
        assert_eq!(refused.code, crate::errors::LOSS_CUT_BELOW_FLOOR);

        let cut = restrict_xact_loss(&lost, Version(25), Version(9), [], owed, Ok).unwrap();
        assert_eq!(cut, Version(9));
    }
}
