//! Recovery of a holder's open obligation from its committed data stream.

use rtdb_format::log_record::{Record, shard::{ShardId, ShardRecord}};
use rtdb_history::mark_fold::UndoneLeaf;
use rtdb_value::{coord::Version, error::{Anomaly, Result}};

use crate::CommittedFrame;
use super::take::HolderSlots;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct UnsettledHold {
    pub(crate) v: Version,
    pub(crate) coordinator: ShardId,
    pub(crate) coordinator_epoch: u64,
    pub(crate) transaction: [u8; 32],
    pub(crate) slots: HolderSlots,
}

impl UnsettledHold {
    /// Fold the retained committed data frames of one holder in stream order.
    /// Only a terminal of the same transaction or a durable restore interval resolves its Held.
    /// A later frontier by itself leaves the original slots outstanding.
    pub(crate) fn recover(holder: ShardId, frames: &[CommittedFrame], undone: &[UndoneLeaf]) -> Result<Option<Self>> {
        let mut open: Option<Self> = None;
        for frame in frames {
            match &frame.record {
                Record::Shard(ShardRecord::Held { v, coordinator, coordinator_epoch, transaction, terminal_at }) => {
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
                    open = Some(Self {
                        v: Version(*v), coordinator: *coordinator, coordinator_epoch: *coordinator_epoch,
                        transaction: *transaction,
                        slots: HolderSlots { held_at: frame.version, terminal_at: Version(*terminal_at) },
                    });
                }
                Record::Shard(ShardRecord::Copy { v, .. }) => {
                    let Some(hold) = open.filter(|hold| hold.v.0 == *v) else { continue };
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use logkeeper_contract::Lsn;
    use rtdb_format::log_record::shard::CopyKind;

    fn held(at: u64, v: u64, terminal_at: u64) -> CommittedFrame {
        CommittedFrame::record(Version(at), Lsn(at - 2), Record::Shard(ShardRecord::Held {
            v, terminal_at, coordinator: ShardId(1), coordinator_epoch: 7, transaction: [4; 32],
        }))
    }

    fn terminal(at: u64, v: u64, kind: CopyKind) -> CommittedFrame {
        CommittedFrame::record(Version(at), Lsn(at - 2), Record::Shard(ShardRecord::Copy { v, kind }))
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
        assert_eq!(UnsettledHold::recover(ShardId(1), &frames, &[]).unwrap_err().code, rtdb_log::errors::LOG_CORRUPTED);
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
