//! Recovery of a holder's open obligation from its committed data stream.

use rtdb_format::log_record::shard::ShardId;
use rtdb_shard_proof::record::{PlacedRecord as Record, CopyKind, HoldSpec, ShardRecord};
use rtdb_history::mark_fold::UndoneLeaf;
use rtdb_value::{coord::{Version, WriterEpoch}, error::{Anomaly, Result}, timestamp::Timestamp};

use crate::CommittedFrame;
use super::take::{HolderSlots, TimedHolderSlots};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct UnsettledHold {
    pub(crate) v: Version,
    pub(crate) coordinator: ShardId,
    pub(crate) coordinator_epoch: u64,
    pub(crate) transaction: [u8; 32],
    pub(crate) slots: HolderSlots,
    pub(crate) terminal_time: Timestamp,
}

impl UnsettledHold {
    /// Fold the retained committed data frames of one holder in stream order.
    /// Only a terminal of the same transaction or a durable restore interval resolves its Held.
    /// A later frontier by itself leaves the original slots outstanding.
    pub(crate) fn recover(holder: ShardId, frames: &[CommittedFrame], undone: &[UndoneLeaf]) -> Result<Option<Self>> {
        Self::recover_with_spec(holder, frames, undone).map(|hold| hold.map(|(hold, _)| hold))
    }

    /// The installed owner can recover the pin from its own stream while the coordinator has no decision.
    pub(crate) fn recover_with_spec<'a>(
        holder: ShardId, frames: &'a [CommittedFrame], undone: &[UndoneLeaf],
    ) -> Result<Option<(Self, Option<&'a HoldSpec>)>> {
        let mut open: Option<(Self, Option<&HoldSpec>)> = None;
        for frame in frames {
            match &frame.record {
                Record::Shard(ShardRecord::Held { v, coordinator, coordinator_epoch, transaction, terminal_at, terminal_time, hold }) => {
                    if undone.iter().any(|interval| interval.holds(*v)) {
                        continue;
                    }
                    if open.is_some() {
                        return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                            "An owner data stream has two unresolved Held records"));
                    }
                    if holder == *coordinator || frame.version.0 >= *v
                        || v.checked_add(1).is_none_or(|decision| *terminal_at <= decision)
                    {
                        return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                            "A Held on the holder data stream must bracket the coordinator's decision"));
                    }
                    open = Some((Self {
                        v: Version(*v), coordinator: *coordinator, coordinator_epoch: *coordinator_epoch,
                        transaction: *transaction,
                        slots: HolderSlots { held_at: frame.version, terminal_at: Version(*terminal_at) },
                        terminal_time: *terminal_time,
                    }, hold.as_ref()));
                }
                Record::Shard(ShardRecord::Copy { v, .. }) => {
                    let Some((hold, _)) = open.filter(|(hold, _)| hold.v.0 == *v) else { continue };
                    if frame.version < hold.slots.terminal_at {
                        return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                            "A holder's terminal precedes its reserved terminal version"));
                    }
                    open = None;
                }
                _ => {}
            }
        }
        Ok(open)
    }

    /// The root has folded through its own physical position.
    /// A later Held or a terminal beyond that prefix cannot justify a higher frontier.
    pub(crate) fn for_root(
        holder: ShardId, frames: &[CommittedFrame], undone: &[UndoneLeaf], through: Option<logkeeper_contract::Lsn>,
    ) -> Result<Option<Self>> {
        let split = through.map_or(frames.len(), |through| frames.partition_point(|frame| frame.lsn <= through));
        let open = Self::recover(holder, &frames[..split], undone)?;
        if let Some(hold) = open {
            return Ok(Some(hold));
        }
        let first_held = frames[split..].iter().find(|frame| {
            matches!(&frame.record, Record::Shard(ShardRecord::Held { v: version, .. })
                if !undone.iter().any(|interval| interval.holds(*version)))
        });
        match first_held {
            Some(frame) => Self::recover(holder, std::slice::from_ref(frame), undone),
            None => Ok(None),
        }
    }

    /// Use the original slot when the reopened seat retains the Held frame's placement epoch.
    /// The caller supplies the Held epoch from the authenticated owner frame.
    pub(crate) fn terminal_after_reopen(
        self, held_epoch: u64, current_epoch: u64, kind: CopyKind,
    ) -> Result<Option<HolderFrame>> {
        match current_epoch.cmp(&held_epoch) {
            std::cmp::Ordering::Equal => Ok(Some(self.original_terminal(kind))),
            std::cmp::Ordering::Greater => Ok(None),
            std::cmp::Ordering::Less => Err(crate::stale("A holder cannot reopen before its Held epoch")),
        }
    }

    fn original_terminal(self, kind: CopyKind) -> HolderFrame {
        HolderFrame {
            at: self.slots.terminal_at,
            time: self.terminal_time,
            record: ShardRecord::Copy { v: self.v.0, kind },
        }
    }
}

/// A holder's reserved, timed data-frame append.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct HolderFrame {
    pub(crate) at: Version,
    pub(crate) time: Timestamp,
    pub(crate) record: ShardRecord,
}

#[derive(Clone, Copy)]
pub(crate) enum HoldProgress {
    Unstarted,
    Appending(UnsettledHold),
    Durable(UnsettledHold),
}

#[derive(Clone, Copy)]
pub(crate) enum HoldDisposition {
    Open,
    Refuse,
    Void,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum HoldAdmission {
    Append(HolderFrame),
    AwaitAppend,
    Acknowledge { v: Version, held_at: Version },
    Release(HolderSlots),
}

/// Slot settlement after a durable declaration condemns one of this owner's holds.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum CondemnedSlots {
    ReleaseUnstarted(HolderSlots),
    AwaitKeeperSettlement,
    ReleaseTerminalAwaitUndo { terminal_at: Version },
}

pub(crate) struct HoldOffer {
    pub(crate) hold: UnsettledHold,
    pub(crate) grant: TimedHolderSlots,
    pub(crate) home_epoch: WriterEpoch,
    pub(crate) disposition: HoldDisposition,
}

impl HoldOffer {
    /// The caller supplies the coordinator and bound from a durable ShardLossDeclared.
    /// A matching append in flight must settle before the owner reports any release.
    pub(crate) fn condemn(
        &self, coordinator: ShardId, c0: Version, progress: HoldProgress,
    ) -> Result<Option<CondemnedSlots>> {
        if self.hold.coordinator != coordinator || self.hold.v <= c0 {
            return Ok(None);
        }
        let slots = self.hold.slots;
        Ok(Some(match progress {
            HoldProgress::Appending(held) if held == self.hold => CondemnedSlots::AwaitKeeperSettlement,
            HoldProgress::Durable(held) if held == self.hold => CondemnedSlots::ReleaseTerminalAwaitUndo {
                terminal_at: slots.terminal_at,
            },
            HoldProgress::Appending(held) | HoldProgress::Durable(held)
                if held.v == self.hold.v || held.slots.held_at == slots.held_at =>
            {
                return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                    "The loss declaration's offer conflicts with the holder's own append"));
            }
            HoldProgress::Unstarted | HoldProgress::Appending(_) | HoldProgress::Durable(_) =>
                CondemnedSlots::ReleaseUnstarted(slots),
        }))
    }

    /// Decide how to handle a delivery using the append owner's settled local state.
    /// The append owner calls this again with Durable after landing a Held.
    pub(crate) fn admit(
        &self, holder: ShardId, home_epoch: WriterEpoch, holder_epoch: u64, progress: HoldProgress,
    ) -> Result<HoldAdmission> {
        if self.home_epoch != home_epoch || self.hold.coordinator == holder {
            return Err(crate::stale("A hold must name a different coordinator and the current Home epoch"));
        }
        let slots = self.grant.versions;
        if self.hold.slots != slots || self.hold.terminal_time != self.grant.terminal_time || slots.held_at.0 == 0 || slots.held_at >= self.hold.v
            || self.hold.v.0.checked_add(1).is_none_or(|decision| slots.terminal_at.0 <= decision)
            || self.grant.held_time > self.grant.terminal_time
        {
            return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID,
                "The hold needs its original timed slots around the decision"));
        }
        if matches!(progress, HoldProgress::Durable(held) if held == self.hold) {
            return Ok(HoldAdmission::Acknowledge { v: self.hold.v, held_at: slots.held_at });
        }
        if self.grant.seat_epoch != holder_epoch {
            return Err(crate::stale("An older holder epoch needs a matching durable Held"));
        }

        let underway = match progress {
            HoldProgress::Unstarted => None,
            HoldProgress::Appending(held) | HoldProgress::Durable(held) => Some(held),
        };
        if let Some(held) = underway
            && held != self.hold
            && (held.v == self.hold.v || held.slots.held_at == slots.held_at)
        {
            return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                "The hold conflicts with a Held already on this stream"));
        }
        Ok(match underway {
            Some(held) if held == self.hold => HoldAdmission::AwaitAppend,
            _ if matches!(self.disposition, HoldDisposition::Refuse | HoldDisposition::Void) =>
                HoldAdmission::Release(slots),
            Some(_) => HoldAdmission::AwaitAppend,
            None => HoldAdmission::Append(HolderFrame {
                at: slots.held_at,
                time: self.grant.held_time,
                record: ShardRecord::Held { hold: None,
                    v: self.hold.v.0, coordinator: self.hold.coordinator, coordinator_epoch: self.hold.coordinator_epoch,
                    transaction: self.hold.transaction, terminal_at: slots.terminal_at.0,
                    terminal_time: self.grant.terminal_time,
                },
            }),
        })
    }

    /// The current holder uses its original terminal grant even when the share is empty.
    pub(crate) fn original_terminal(
        &self, holder_epoch: u64, durable: UnsettledHold, kind: CopyKind,
    ) -> Result<HolderFrame> {
        if self.grant.seat_epoch != holder_epoch || durable != self.hold || durable.slots != self.grant.versions {
            return Err(crate::stale("A terminal in the original slot needs that holder epoch and grant"));
        }
        if durable.terminal_time != self.grant.terminal_time {
            return Err(crate::stale("A terminal in the original slot needs its granted time"));
        }
        Ok(durable.original_terminal(kind))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use logkeeper_contract::Lsn;

    fn held(at: u64, v: u64, terminal_at: u64) -> CommittedFrame {
        CommittedFrame::record(Version(at), Lsn(at - 2), Record::Shard(ShardRecord::Held { hold: None,
            v, terminal_at, coordinator: ShardId(1), coordinator_epoch: 7, transaction: [4; 32], terminal_time: Timestamp(207),
        }))
    }

    fn terminal(at: u64, v: u64, kind: CopyKind) -> CommittedFrame {
        CommittedFrame::record(Version(at), Lsn(at - 2), Record::Shard(ShardRecord::Copy { v, kind }))
    }

    fn offer(disposition: HoldDisposition) -> HoldOffer {
        let slots = HolderSlots { held_at: Version(8), terminal_at: Version(15) };
        HoldOffer {
            hold: UnsettledHold {
                v: Version(10), coordinator: ShardId(1), coordinator_epoch: 7, transaction: [4; 32], slots, terminal_time: Timestamp(207),
            },
            grant: TimedHolderSlots {
                seat_epoch: 3, versions: slots, held_time: Timestamp(200), terminal_time: Timestamp(207),
            },
            home_epoch: WriterEpoch(5),
            disposition,
        }
    }

    #[test]
    fn r90_successor_recovers_the_original_selection_from_its_own_open_held() -> Result<()> {
        let mut frame = held(8, 10, 15);
        let spec = HoldSpec { name: "history".into(), cut: Version(2), time: Timestamp(19), selection: vec![3] };
        let Record::Shard(ShardRecord::Held { hold, .. }) = &mut frame.record else { unreachable!() };
        *hold = Some(spec.clone());
        let frames = [frame, terminal(15, 10, CopyKind::Void)];
        let holder = ShardId(2);
        let (open, recovered) = UnsettledHold::recover_with_spec(holder, &frames[..1], &[])?.unwrap();
        assert_eq!(open.v, Version(10));
        assert_eq!(recovered, Some(&spec));
        assert!(UnsettledHold::recover_with_spec(holder, &frames, &[])?.is_none());
        Ok(())
    }

    #[test]
    fn an_unmarked_held_clamps_the_root_until_its_own_terminal_is_in_the_prefix() -> Result<()> {
        let owner = ShardId(2);
        let held = held(8, 10, 15);
        let terminal = terminal(15, 10, CopyKind::Void);
        let frames = [held, terminal];
        for through in [Lsn(5), Lsn(6), Lsn(12)] {
            let open = UnsettledHold::for_root(owner, &frames, &[], Some(through))?.unwrap();
            assert_eq!(open.v, Version(10));
            assert_eq!(crate::catalog_flush::clamp_root_frontier(Version(35), Some(open.v)), Version(9));
        }
        assert_eq!(UnsettledHold::for_root(owner, &frames, &[], Some(Lsn(13)))?, None);
        Ok(())
    }

    #[test]
    fn condemned_hold_releases_only_the_slots_proven_unlanded() {
        let offer = offer(HoldDisposition::Open);
        let coordinator = offer.hold.coordinator;
        let c0 = Version(offer.hold.v.0 - 1);
        assert_eq!(offer.condemn(coordinator, c0, HoldProgress::Unstarted).unwrap(),
            Some(CondemnedSlots::ReleaseUnstarted(offer.hold.slots)));
        assert_eq!(offer.condemn(coordinator, c0, HoldProgress::Appending(offer.hold)).unwrap(),
            Some(CondemnedSlots::AwaitKeeperSettlement));
        assert_eq!(offer.condemn(coordinator, c0, HoldProgress::Durable(offer.hold)).unwrap(),
            Some(CondemnedSlots::ReleaseTerminalAwaitUndo { terminal_at: offer.hold.slots.terminal_at }));
        let other = UnsettledHold { transaction: [9; 32], ..offer.hold };
        assert_eq!(offer.condemn(coordinator, c0, HoldProgress::Durable(other)).unwrap_err().code,
            rtdb_log::errors::LOG_CORRUPTED);
    }

    #[test]
    fn condemned_hold_excludes_the_kept_cut_and_other_coordinators() {
        let offer = offer(HoldDisposition::Open);
        let durable = HoldProgress::Durable(offer.hold);
        assert!(offer.condemn(offer.hold.coordinator, offer.hold.v, durable).unwrap().is_none());
        assert!(offer.condemn(ShardId(7), Version(0), durable).unwrap().is_none());
    }

    #[test]
    fn held_offer_acknowledges_only_a_matching_durable_held_even_after_reseat() {
        let offer = offer(HoldDisposition::Open);
        let holder = ShardId(2);
        let pending = HoldProgress::Appending(offer.hold);
        let durable = HoldProgress::Durable(offer.hold);
        assert_eq!(offer.admit(holder, WriterEpoch(5), 3, pending).unwrap(), HoldAdmission::AwaitAppend);
        assert!(offer.admit(holder, WriterEpoch(5), 6, pending).is_err());
        assert_eq!(offer.admit(holder, WriterEpoch(5), 6, durable).unwrap(),
            HoldAdmission::Acknowledge { v: Version(10), held_at: Version(8) });
        assert!(offer.admit(holder, WriterEpoch(6), 6, durable).is_err());
        let other = HoldProgress::Durable(UnsettledHold { transaction: [8; 32], ..offer.hold });
        assert!(offer.admit(holder, WriterEpoch(5), 6, other).is_err());
        assert!(offer.admit(ShardId(1), WriterEpoch(5), 3, durable).is_err());
    }

    #[test]
    fn held_offer_only_releases_untouched_slots_after_refuse_or_void() {
        let holder = ShardId(2);
        for disposition in [HoldDisposition::Refuse, HoldDisposition::Void] {
            let offer = offer(disposition);
            assert_eq!(offer.admit(holder, WriterEpoch(5), 3, HoldProgress::Unstarted).unwrap(),
                HoldAdmission::Release(offer.grant.versions));
            let pending = HoldProgress::Appending(offer.hold);
            assert_eq!(offer.admit(holder, WriterEpoch(5), 3, pending).unwrap(), HoldAdmission::AwaitAppend);
            let durable = HoldProgress::Durable(offer.hold);
            assert_eq!(offer.admit(holder, WriterEpoch(5), 3, durable).unwrap(),
                HoldAdmission::Acknowledge { v: Version(10), held_at: Version(8) });
            let conflict = HoldProgress::Appending(UnsettledHold { transaction: [8; 32], ..offer.hold });
            assert_eq!(offer.admit(holder, WriterEpoch(5), 3, conflict).unwrap_err().code,
                rtdb_log::errors::LOG_CORRUPTED);
            let earlier = HoldProgress::Durable(UnsettledHold {
                v: Version(4), slots: HolderSlots { held_at: Version(3), terminal_at: Version(6) }, ..offer.hold
            });
            assert_eq!(offer.admit(holder, WriterEpoch(5), 3, earlier).unwrap(),
                HoldAdmission::Release(offer.grant.versions));
        }
    }

    #[test]
    fn held_offer_and_empty_terminal_use_both_original_timed_slots() {
        let offer = offer(HoldDisposition::Open);
        let admission = offer.admit(ShardId(2), WriterEpoch(5), 3, HoldProgress::Unstarted).unwrap();
        let HoldAdmission::Append(frame) = admission else { panic!("An open hold needs an append") };
        assert_eq!((frame.at, frame.time), (Version(8), Timestamp(200)));
        assert!(matches!(frame.record, ShardRecord::Held { v: 10, terminal_at: 15, .. }));

        let empty = CopyKind::Xact { share: vec![], sections: vec![] };
        let terminal = offer.original_terminal(3, offer.hold, empty.clone()).unwrap();
        assert_eq!((terminal.at, terminal.time), (Version(15), Timestamp(207)));
        assert_eq!(terminal.record, ShardRecord::Copy { v: 10, kind: empty });
        assert!(offer.original_terminal(6, offer.hold, CopyKind::Void).is_err());
    }

    #[test]
    fn recover_held_keeps_original_slots_past_other_frames() {
        let frames = [
            held(8, 10, 15),
            terminal(14, 6, CopyKind::Refuse),
            CommittedFrame::record(Version(16), Lsn(14), Record::Beacon),
        ];
        let hold = UnsettledHold::recover(ShardId(2), &frames, &[]).unwrap().unwrap();
        assert_eq!((hold.v, hold.coordinator, hold.coordinator_epoch, hold.transaction), (Version(10), ShardId(1), 7, [4; 32]));
        assert_eq!(hold.slots, HolderSlots { held_at: Version(8), terminal_at: Version(15) });
        assert_eq!(hold.terminal_time, Timestamp(207));
        assert_eq!(UnsettledHold::recover(ShardId(1), &frames, &[]).unwrap_err().code, rtdb_log::errors::LOG_CORRUPTED);
    }

    #[test]
    fn recover_held_reuses_the_original_terminal_after_same_epoch_takeover() {
        let frames = [held(8, 10, 15)];
        let hold = UnsettledHold::recover(ShardId(2), &frames, &[]).unwrap().unwrap();
        let kind = CopyKind::Xact { share: vec![], sections: vec![] };
        for holder_epoch in [3, 5] {
            assert_eq!(hold.terminal_after_reopen(holder_epoch, holder_epoch, kind.clone()).unwrap(), Some(HolderFrame {
                at: Version(15), time: Timestamp(207), record: ShardRecord::Copy { v: 10, kind: kind.clone() },
            }));
        }
        assert_eq!(hold.terminal_after_reopen(3, 4, kind.clone()).unwrap(), None);
        assert!(hold.terminal_after_reopen(3, 2, kind).is_err());
    }

    #[test]
    fn held_offer_refuses_a_mismatched_terminal_time() {
        let mut offer = offer(HoldDisposition::Open);
        offer.grant.terminal_time = Timestamp(208);
        assert!(offer.admit(ShardId(2), WriterEpoch(5), 3, HoldProgress::Unstarted).is_err());
        assert!(offer.original_terminal(3, offer.hold, CopyKind::Void).is_err());
    }

    #[test]
    fn recover_held_resolves_each_terminal_kind_and_accepts_a_later_successor_slot() {
        for kind in [CopyKind::Xact { share: vec![], sections: vec![] }, CopyKind::Refuse, CopyKind::Void] {
            let frames = [held(8, 10, 15), terminal(15, 10, kind), held(16, 20, 25)];
            assert_eq!(UnsettledHold::recover(ShardId(2), &frames, &[]).unwrap().unwrap().v, Version(20));
        }
        let successor = [held(8, 10, 15), terminal(40, 10, CopyKind::Void)];
        assert_eq!(UnsettledHold::recover(ShardId(2), &successor, &[]).unwrap(), None);
        let premature = [held(8, 10, 15), terminal(14, 10, CopyKind::Refuse)];
        assert_eq!(UnsettledHold::recover(ShardId(2), &premature, &[]).unwrap_err().code, rtdb_log::errors::LOG_CORRUPTED);
    }

    #[test]
    fn recover_held_uses_the_fold_version_of_a_durable_undo() {
        let frames = [held(8, 10, 15), held(26, 30, 35)];
        assert_eq!(UnsettledHold::recover(ShardId(2), &frames, &[]).unwrap_err().code, rtdb_log::errors::LOG_CORRUPTED);
        let undone = [UndoneLeaf { cap_version: 9, marker_version: 25 }];
        assert_eq!(UnsettledHold::recover(ShardId(2), &frames, &undone).unwrap().unwrap().v, Version(30));
    }
}
