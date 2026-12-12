//! CUT-C and CUT-L restrict a placed loss to the prefix before unsettled Xacts.

use std::collections::BTreeSet;

use rtdb_format::log_record::shard::ShardId;
use rtdb_value::{coord::Version, error::{Anomaly, Result}};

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
    let held = held.into_iter().filter_map(|(holder, hold)| {
        (lost.contains(&holder) || lost.contains(&hold.coordinator)).then_some(hold.v)
    });
    let unfinished = unsettled.into_iter().filter_map(|(coordinator, v)| lost.contains(&coordinator).then_some(v));
    let earliest = held.chain(unfinished).min();
    let bound = match earliest {
        Some(version) => recovery_bound.min(Version(version.0.checked_sub(1).ok_or_else(|| {
            Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, "An unsettled Xact must follow version zero")
        })?)),
        None => recovery_bound,
    };
    let cut = snap(bound)?;
    if cut > bound {
        return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "Snapping a loss cut cannot raise it"));
    }
    if earliest.is_some() && cut < history_floor {
        return Err(Anomaly::from_code(crate::errors::LOSS_CUT_BELOW_FLOOR,
            "The cut below unsettled Xacts is below the retained history floor")
            .with_context("cut", cut.0.to_string().into())
            .with_context("floor", history_floor.0.to_string().into()));
    }
    Ok(cut)
}

#[cfg(test)]
mod tests {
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
