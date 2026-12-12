//! R90's seat-local pin from prepared hold through durable terminal.

use std::{collections::BTreeSet, sync::Arc};

use logkeeper_contract::Lsn;
use rtdb_format::log_record::{Record, shard::{CopyKind, ShardId, ShardRecord}};
use rtdb_fold_persisted::{history::RaisedFloor, sections::HistoryPin};
use rtdb_history::history_pin::HistoryPinState;
use rtdb_value::{coord::Version, error::{Anomaly, Result}, timestamp::Timestamp};
use rtdb_writer::read_pins::{ReadPin, ReadPins};

use crate::{CommittedFrame, owner::reads::fresh::{require_retained, retired_below}};

use super::held::UnsettledHold;

/// Retention admission and the corresponding seat's pin table must be read under the same trim gate.
pub(crate) struct HoldRetention<'a> {
    pub(crate) retained: Version,
    pub(crate) raised: Option<RaisedFloor>,
    pub(crate) pins: &'a Arc<ReadPins>,
}

/// The seat keeps one token in its Held state until it folds the terminal.
#[must_use]
pub(crate) struct PendingHistoryHold {
    hold: UnsettledHold,
    pin: ReadPin,
    requested: HistoryPin,
}

impl PendingHistoryHold {
    /// Called before X1 acknowledges, including redelivery when a successor recovers an open Held.
    pub(crate) fn prepare(
        owner: ShardId, covered: &BTreeSet<ShardId>, hold: UnsettledHold, cut: Version, requested: HistoryPin, local: HoldRetention<'_>,
    ) -> Result<Option<Self>> {
        if owner == hold.coordinator || !covered.contains(&owner) {
            return Ok(None);
        }
        if requested.after.is_some_and(|after| after != cut) {
            return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID,
                "A provisional history hold must pin its requested cursor"));
        }
        require_retained(cut, local.retained)?;
        retired_below(local.raised, cut)?;
        let time = Timestamp(requested.time);
        if local.raised.is_some_and(|floor| time < floor.time) {
            return Err(Anomaly::from_code(rtdb_writer::errors::CUT_RETIRED, "The owner retired the time named by the history hold"));
        }
        Ok(Some(Self { hold, pin: local.pins.pin(cut, time), requested }))
    }

    /// The caller supplies the terminal on this owner's authenticated data stream and its folded prefix.
    /// For a commit, it looks up the requested name in the folded owner head.
    pub(crate) fn finish_after_fold(
        self, terminal: &CommittedFrame, folded_through: Lsn, installed: impl FnOnce(&str) -> Option<HistoryPinState>,
    ) -> std::result::Result<(), (Self, Anomaly)> {
        let terminal_kind = match &terminal.record {
            Record::Shard(ShardRecord::Copy { v, kind })
                if *v == self.hold.v.0 && terminal.version >= self.hold.slots.terminal_at => Some(kind),
            _ => None,
        };
        let Some(kind) = terminal_kind else {
            return Err((self, Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                "The terminal does not settle this owner's pending history hold")));
        };
        if terminal.lsn > folded_through {
            return Err((self, Anomaly::from_code(rtdb_writer::errors::INCOMPLETE,
                "The owner must fold the history-hold terminal before releasing its provisional pin")));
        }
        if matches!(kind, CopyKind::Xact { .. }) && !installed(&self.requested.name).is_some_and(|pin| {
            pin.time == Timestamp(self.requested.time)
                && pin.expires.0 >= self.requested.expires
                && pin.at == Some(self.requested.original_at.unwrap_or(self.hold.v).0)
                && pin.after == self.requested.after.map(|at| at.0)
                && pin.cursor_started == self.requested.cursor_started.map(Timestamp)
        }) {
            return Err((self, Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                "The committed history-hold terminal must install its retention pin")));
        }
        drop(self.pin);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::multi::xacts::take::HolderSlots;

    const OWNER: ShardId = ShardId(2);
    const CUT: Version = Version(4);
    const TIME: Timestamp = Timestamp(40);

    fn hold() -> UnsettledHold {
        UnsettledHold {
            v: Version(9), coordinator: ShardId(1), coordinator_epoch: 3, transaction: [5; 32],
            slots: HolderSlots { held_at: Version(8), terminal_at: Version(11) }, terminal_time: Timestamp(110),
        }
    }

    fn requested() -> HistoryPin {
        HistoryPin { name: "test-hold".to_owned(), time: TIME.0, expires: 200, after: Some(CUT), original_at: None, cursor_started: None }
    }

    fn terminal(v: u64, at: u64, kind: CopyKind) -> CommittedFrame {
        CommittedFrame::record(Version(at), Lsn(3), Record::Shard(ShardRecord::Copy { v, kind }))
    }

    #[test]
    fn r90_history_hold_checks_coverage_and_both_floors_before_pinning() -> Result<()> {
        let pins = Arc::new(ReadPins::default());
        let covered = BTreeSet::from([ShardId(1), OWNER]);
        let local = |retained, raised| HoldRetention { retained, raised, pins: &pins };
        for owner in [ShardId(1), ShardId(3)] {
            assert!(PendingHistoryHold::prepare(owner, &covered, hold(), CUT, requested(), local(Version(0), None))?.is_none());
        }
        let mismatch = PendingHistoryHold::prepare(OWNER, &covered, hold(), Version(CUT.0 + 1), requested(),
            local(Version(0), None)).err().unwrap();
        assert_eq!(mismatch.code, crate::errors::TOPOLOGY_INVALID);
        assert_eq!(pins.floor(), None);
        let cases = [
            (Version(5), None),
            (Version(0), Some(RaisedFloor { position: 5, time: TIME })),
            (Version(0), Some(RaisedFloor { position: 3, time: Timestamp(41) })),
        ];
        for (retained, raised) in cases {
            assert_eq!(PendingHistoryHold::prepare(OWNER, &covered, hold(), CUT, requested(), local(retained, raised))
                .err().unwrap().code, rtdb_writer::errors::CUT_RETIRED);
        }
        assert_eq!(pins.floor(), None);
        let pending = PendingHistoryHold::prepare(OWNER, &covered, hold(), CUT, requested(), local(CUT, None))?.unwrap();
        assert_eq!((pins.floor(), pins.floor_time()), (Some(CUT), Some(TIME)));
        assert!(pending.finish_after_fold(&terminal(9, 11, CopyKind::Refuse), Lsn(3), |_| None).is_ok());
        assert_eq!(pins.floor(), None);
        Ok(())
    }

    #[test]
    fn r90_history_hold_redelivery_repins_until_the_owners_own_terminal_folds() -> Result<()> {
        let covered = BTreeSet::from([OWNER]);
        let pins = Arc::new(ReadPins::default());
        let prepare = || PendingHistoryHold::prepare(OWNER, &covered, hold(), CUT, requested(),
            HoldRetention { retained: CUT, raised: None, pins: &pins });
        let old_seat = prepare()?.unwrap();
        drop(old_seat);
        let next_seat = prepare()?.unwrap();
        let other = terminal(7, 11, CopyKind::Void);
        let (next_seat, error) = next_seat.finish_after_fold(&other, Lsn(3), |_| None).unwrap_err();
        assert_eq!(error.code, rtdb_log::errors::LOG_CORRUPTED);
        let early = terminal(9, 10, CopyKind::Void);
        let (next_seat, error) = next_seat.finish_after_fold(&early, Lsn(3), |_| None).unwrap_err();
        assert_eq!(error.code, rtdb_log::errors::LOG_CORRUPTED);
        let successor = terminal(9, 14, CopyKind::Xact { share: Vec::new(), sections: Vec::new() });
        let (next_seat, error) = next_seat.finish_after_fold(&successor, Lsn(2), |_| None).unwrap_err();
        assert_eq!(error.code, rtdb_writer::errors::INCOMPLETE);
        assert_eq!((pins.floor(), pins.floor_time()), (Some(CUT), Some(TIME)));
        let (next_seat, error) = next_seat.finish_after_fold(&successor, Lsn(3), |_| None).unwrap_err();
        assert_eq!(error.code, rtdb_log::errors::LOG_CORRUPTED);
        assert_eq!(pins.floor(), Some(CUT));
        let pin = rtdb_value::schema::Framed::encode(&requested())?.into_untyped();
        let folded = rtdb_fold_persisted::history::DbHead::genesis([1; 16]).fold_control(&pin, hold().v.0)?;
        let installed = folded.pin("test-hold").expect("the terminal folded a first pin");
        assert_eq!(installed.at, Some(hold().v.0));
        let other = HistoryPinState { at: Some(successor.version.0), ..installed };
        let (next_seat, error) = next_seat.finish_after_fold(&successor, Lsn(3), |_| Some(other)).unwrap_err();
        assert_eq!(error.code, rtdb_log::errors::LOG_CORRUPTED);
        assert!(next_seat.finish_after_fold(&successor, Lsn(3), |name| folded.pin(name)).is_ok());
        assert_eq!(pins.floor(), None);
        Ok(())
    }
}
