//! Holder settlement evidence shared by X9-E, the disposal gate and the loss cut.

use std::{collections::BTreeSet, future::Future};

use rtdb_format::log_record::shard::ShardId;
use rtdb_value::{coord::Version, error::Result};

use crate::multi::xacts::{held::UnsettledHold, take::HolderSlots};

#[derive(Default)]
pub(crate) struct HolderRetention {
    pub(crate) durable_frontier: Option<Version>,
    pub(crate) trimmed_root: Option<Version>,
    pub(crate) merged_at: Option<Version>,
}

pub(crate) enum RetainedSlot {
    Vacant,
    Framed,
    Unreadable,
}

/// One complete view of Home's Xact debts folded through a durable report boundary.
/// The pending set includes both owed Mark entries and unfinished ledger work.
pub(crate) struct DurableHomeDebt {
    through: Version,
    pending: BTreeSet<Version>,
}

impl DurableHomeDebt {
    pub(crate) fn at_report_boundary(through: Version, pending: BTreeSet<Version>) -> Self {
        Self { through, pending }
    }

    fn records_settlement(&self, v: Version) -> bool {
        self.through > v && !self.pending.contains(&v)
    }
}

/// X9-E, shared by trim and disposal. X.22 also needs the terminal reports in durable Home state.
pub(crate) async fn decision_reclaimable<Check>(
    v: Version, home: Option<&DurableHomeDebt>, holders: impl IntoIterator<Item = (ShardId, HolderSlots)>,
    mut holder_is_settled: impl FnMut(ShardId, HolderSlots) -> Check,
) -> Result<bool>
where
    Check: Future<Output = Result<bool>>,
{
    if !home.is_some_and(|durable| durable.records_settlement(v)) {
        return Ok(false);
    }
    for (holder, slots) in holders {
        if !holder_is_settled(holder, slots).await? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Negative evidence comes from the holder's stream as of a completed-through observation.
/// The witness identifies the minimum snapshot the Held-slot read must use.
pub(crate) async fn holder_settled<Witness, Complete, Read>(
    slots: HolderSlots,
    retention: HolderRetention,
    undone: bool,
    completed_through: impl FnOnce(Version) -> Complete,
    read_held_slot: impl FnOnce(Witness, Version) -> Read,
) -> Result<bool>
where
    Complete: Future<Output = Result<Option<Witness>>>,
    Read: Future<Output = Result<RetainedSlot>>,
{
    if undone
        || retention.durable_frontier.is_some_and(|head| head >= slots.terminal_at)
        || retention.trimmed_root.is_some_and(|root| root >= slots.held_at)
        || retention.merged_at.is_some_and(|at| at > slots.terminal_at)
    {
        return Ok(true);
    }

    let Some(witness) = completed_through(slots.terminal_at).await? else { return Ok(false) };
    Ok(matches!(read_held_slot(witness, slots.held_at).await?, RetainedSlot::Vacant))
}

/// P-TRIM. A root at the Held version would discard the durable obligation.
pub(crate) fn holder_allows_trim(root: Version, recovered: Option<UnsettledHold>) -> bool {
    recovered.is_none_or(|held| root < held.slots.held_at)
}

#[cfg(test)]
mod tests {
    use std::{cell::RefCell, future::{Ready, ready}};

    use super::*;

    const SLOTS: HolderSlots = HolderSlots { held_at: Version(9), terminal_at: Version(14) };

    fn no_complete(_: Version) -> Ready<Result<Option<u64>>> {
        ready(Ok(None))
    }

    fn no_slot(_: u64, _: Version) -> Ready<Result<RetainedSlot>> {
        panic!("An unsettled stream has no authoritative vacancy")
    }

    #[tokio::test]
    async fn holder_trim_requires_the_reserved_terminal_and_strictly_later_merge() {
        for (retention, expected) in [
            (HolderRetention { durable_frontier: Some(Version(12)), ..HolderRetention::default() }, false),
            (HolderRetention { durable_frontier: Some(SLOTS.terminal_at), ..HolderRetention::default() }, true),
            (HolderRetention { trimmed_root: Some(SLOTS.held_at), ..HolderRetention::default() }, true),
            (HolderRetention { merged_at: Some(SLOTS.terminal_at), ..HolderRetention::default() }, false),
            (HolderRetention { merged_at: Some(Version(15)), ..HolderRetention::default() }, true),
        ] {
            assert_eq!(holder_settled(SLOTS, retention, false, no_complete, no_slot).await.unwrap(), expected);
        }
        assert!(holder_settled(SLOTS, HolderRetention::default(), true, no_complete, no_slot).await.unwrap());
    }

    #[tokio::test]
    async fn holder_trim_opens_the_held_slot_at_or_after_completeness() {
        for (slot, expected) in [(RetainedSlot::Vacant, true), (RetainedSlot::Framed, false), (RetainedSlot::Unreadable, false)] {
            let reads = RefCell::new(Vec::new());
            let notes = &reads;
            let settled = holder_settled(SLOTS, HolderRetention::default(), false,
                |target| async move {
                    notes.borrow_mut().push(("complete", target));
                    Ok(Some(16))
                },
                |witness, held| async move {
                    assert_eq!(witness, 16);
                    notes.borrow_mut().push(("Held slot", held));
                    Ok(slot)
                },
            ).await.unwrap();
            assert_eq!(settled, expected);
            assert_eq!(reads.into_inner(), [("complete", SLOTS.terminal_at), ("Held slot", SLOTS.held_at)]);
        }
    }

    #[test]
    fn holder_trim_keeps_the_held_slot_even_at_root_equality() {
        let hold = UnsettledHold {
            v: Version(10), coordinator: ShardId(1), coordinator_epoch: 2, transaction: [4; 32], slots: SLOTS,
            terminal_time: rtdb_value::timestamp::Timestamp(207),
        };
        assert!(holder_allows_trim(Version(8), Some(hold)));
        assert!(!holder_allows_trim(SLOTS.held_at, Some(hold)));
        assert!(!holder_allows_trim(SLOTS.terminal_at, Some(hold)));
        assert!(holder_allows_trim(SLOTS.terminal_at, None));
    }

    #[tokio::test]
    async fn holder_trim_keeps_a_decision_until_home_durably_records_its_reports() {
        let v = Version(10);
        let holder = (ShardId(1), SLOTS);
        let before = DurableHomeDebt::at_report_boundary(v, BTreeSet::new());
        let owed = DurableHomeDebt::at_report_boundary(Version(17), BTreeSet::from([v]));
        let settled = DurableHomeDebt::at_report_boundary(Version(17), BTreeSet::from([Version(14)]));
        for home in [None, Some(&before), Some(&owed)] {
            assert!(!decision_reclaimable(v, home, [holder], |_, _| ready(Ok(true))).await.unwrap());
        }
        assert!(decision_reclaimable(v, Some(&settled), [holder], |_, _| ready(Ok(true))).await.unwrap());
    }

    #[tokio::test]
    async fn holder_trim_checks_every_holder_even_with_no_home_debt() {
        let v = Version(10);
        let settled = DurableHomeDebt::at_report_boundary(Version(17), BTreeSet::new());
        let holders = [(ShardId(1), SLOTS), (ShardId(2), SLOTS)];
        assert!(!decision_reclaimable(v, Some(&settled), holders, |shard, _| {
            ready(Ok(shard != ShardId(2)))
        }).await.unwrap());
        let error = decision_reclaimable(v, Some(&settled), holders, |_, _| {
            ready(Err(rtdb_value::error::Anomaly::from_code(rtdb_log::errors::LOG_UNAVAILABLE, "Holder read failed")))
        }).await.unwrap_err();
        assert_eq!(error.code, rtdb_log::errors::LOG_UNAVAILABLE);
    }
}
