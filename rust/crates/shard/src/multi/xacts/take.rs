//! Version layout of a single placed Xact take (R87 §2.4-X X1-S).

use std::collections::BTreeMap;

use rtdb_format::log_record::shard::ShardId;
use rtdb_history::frame_header::FrameCoordinates;
use rtdb_value::{coord::{Version, WriterEpoch}, error::{Anomaly, Result}, timestamp::Timestamp};
use rtdb_writer::sequencer::{GlobalGate, Grant, GrantRequest, Predecessor, Seat, Sequencer, Slots};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct HolderSlots {
    pub(crate) held_at: Version,
    pub(crate) terminal_at: Version,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct TimedHolderSlots {
    pub(crate) seat_epoch: u64,
    pub(crate) versions: HolderSlots,
    pub(crate) held_time: Timestamp,
    pub(crate) terminal_time: Timestamp,
}

/// One proposal under the sequencer lock. Home may check the lease and issued bounds before taking it.
#[derive(Debug)]
pub(crate) struct PreparedXactTake {
    pub(crate) coordinator: Vec<Grant>,
    pub(crate) holders: BTreeMap<ShardId, TimedHolderSlots>,
    pub(crate) home_epoch: WriterEpoch,
    pub(crate) last: Version,
    pub(crate) last_time: Option<Timestamp>,
}

impl PreparedXactTake {
    pub(crate) fn plan(
        sequencer: &Sequencer, stream: FrameCoordinates, after: Predecessor, gate: GlobalGate, coordinator: Seat,
        joined: &[GrantRequest], decision: GrantRequest, holders: &BTreeMap<ShardId, u64>,
    ) -> Result<Self> {
        if holders.contains_key(&coordinator.shard) {
            return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "The coordinator cannot hold its own Xact"));
        }
        if joined.iter().any(|ask| ask.slots != Slots::One) || decision.slots != Slots::Framed {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER,
                "Only the decision has two adjacent slots in an Xact take"));
        }

        let count = holders.len();
        let slot = GrantRequest::observed(decision.floor, false);
        let requests: Vec<_> = std::iter::repeat_n(slot, count)
            .chain(joined.iter().copied())
            .chain([decision])
            .chain(std::iter::repeat_n(slot, count))
            .collect();
        let grants = sequencer.grant_to(coordinator, stream, after, gate, &requests)?;
        let (held_grants, tail) = grants.split_at(count);
        let (coordinator_grants, terminal_grants) = tail.split_at(joined.len() + 1);
        let timed = |grant: &Grant| grant.time.map_err(|_| Anomaly::from_code(
            rtdb_fold_persisted::errors::TRANSACTION_ORDER, "An Xact holder slot needs a time on the version line",
        ));
        let holders = holders.iter().zip(held_grants.iter().zip(terminal_grants)).map(|((&shard, &seat_epoch), (held, terminal))| {
            Ok((shard, TimedHolderSlots {
                seat_epoch,
                versions: HolderSlots { held_at: held.version, terminal_at: terminal.version },
                held_time: timed(held)?,
                terminal_time: timed(terminal)?,
            }))
        }).collect::<Result<_>>()?;
        let last = grants.last().expect("a proposed take has a framed decision").last();
        let last_time = grants.iter().rev().find_map(|grant| grant.time.ok());
        Ok(Self {
            coordinator: coordinator_grants.to_vec(), holders, home_epoch: sequencer.home_epoch(), last, last_time,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use logkeeper_contract::Lsn;

    #[test]
    fn xact_take_without_holders_starts_with_the_xact_when_nothing_joins() {
        let sequencer = Sequencer::home(WriterEpoch(2), Version(u64::MAX - 2));
        let after = Predecessor { next_lsn: Lsn(1), time: None };
        let coordinator = Seat { shard: ShardId::HOME, epoch: 2 };
        let take = PreparedXactTake::plan(&sequencer, FrameCoordinates::default(), after, GlobalGate::Owner, coordinator,
            &[], GrantRequest::observed(Timestamp(200), true), &BTreeMap::new(),
        ).unwrap();
        let [decision] = take.coordinator.as_slice() else { panic!("One decision grant") };
        assert_eq!((decision.version, decision.terminal), (Version(u64::MAX - 1), Some(Version(u64::MAX))));
        assert!(take.holders.is_empty());
    }

    #[test]
    fn xact_take_refuses_a_coordinator_slot_or_version_overflow() {
        let sequencer = Sequencer::home(WriterEpoch(2), Version(u64::MAX - 3));
        let after = Predecessor { next_lsn: Lsn(1), time: None };
        let holders = BTreeMap::from([(ShardId(1), 4)]);
        let propose = |shard, epoch| {
            PreparedXactTake::plan(&sequencer, FrameCoordinates::default(), after, GlobalGate::Owner, Seat { shard, epoch },
                &[], GrantRequest::observed(Timestamp(200), true), &holders,
            )
        };
        let bad_coordinator = propose(ShardId(1), 4).unwrap_err();
        assert_eq!(bad_coordinator.code, crate::errors::TOPOLOGY_INVALID);
        let overflowing_terminal = propose(ShardId::HOME, 2).unwrap_err();
        assert_eq!(overflowing_terminal.code, rtdb_fold_persisted::errors::TRANSACTION_ORDER);
    }

    #[test]
    fn xact_take_times_both_holder_slots_and_binds_the_original_seats_before_taking() {
        let coordinator = Seat { shard: ShardId(4), epoch: 5 };
        let holders = BTreeMap::from([(ShardId::HOME, 9), (ShardId(7), 12)]);
        let sequencer = Sequencer::home(WriterEpoch(9), Version(9));
        let after = Predecessor { next_lsn: Lsn(10), time: Some(Timestamp(200)) };
        let take = PreparedXactTake::plan(&sequencer, FrameCoordinates::default(), after, GlobalGate::Owner, coordinator,
            &[GrantRequest::observed(Timestamp(200), false); 2], GrantRequest::observed(Timestamp(200), true), &holders,
        ).unwrap();

        assert_eq!(sequencer.last(), Version(9));
        assert_eq!((take.home_epoch, take.last, take.last_time), (WriterEpoch(9), Version(17), Some(Timestamp(207))));
        assert_eq!(take.coordinator.iter().map(|grant| grant.version).collect::<Vec<_>>(), [Version(12), Version(13), Version(14)]);
        assert_eq!(take.coordinator[2].terminal, Some(Version(15)));
        assert_eq!(take.holders, BTreeMap::from([
            (ShardId::HOME, TimedHolderSlots {
                seat_epoch: 9, versions: HolderSlots { held_at: Version(10), terminal_at: Version(16) },
                held_time: Timestamp(201), terminal_time: Timestamp(206),
            }),
            (ShardId(7), TimedHolderSlots {
                seat_epoch: 12, versions: HolderSlots { held_at: Version(11), terminal_at: Version(17) },
                held_time: Timestamp(202), terminal_time: Timestamp(207),
            }),
        ]));
    }

    #[test]
    fn xact_take_rejects_the_whole_proposal_when_only_a_holder_terminal_crosses_the_gate() {
        let sequencer = Sequencer::home(WriterEpoch(2), Version(9));
        let coordinator = Seat { shard: ShardId(4), epoch: 5 };
        let holders = BTreeMap::from([(ShardId(7), 12)]);
        let after = Predecessor { next_lsn: Lsn(10), time: Some(Timestamp(200)) };
        let error = PreparedXactTake::plan(&sequencer, FrameCoordinates::default(), after,
            GlobalGate::Shard { uncommitted: Some(Version(13)) }, coordinator,
            &[], GrantRequest::observed(Timestamp(200), true), &holders,
        ).unwrap_err();
        assert_eq!(error.code, rtdb_fold_persisted::errors::TRANSACTION_ORDER);
        assert_eq!(sequencer.last(), Version(9));
    }
}
