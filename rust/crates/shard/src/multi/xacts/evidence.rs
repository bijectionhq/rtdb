//! Adjudicate a holder's read from the selected coordinator lineage (R87 §2.4-X X7′).

use rtdb_format::log_record::{Record, shard::{CopyKind, ShardId, ShardRecord, XactOutcome}};
use rtdb_history::{frame_header::FrameStream, mark_fold::UndoneLeaf};
use rtdb_value::{coord::Version, error::{Anomaly, Result}};

use super::held::UnsettledHold;

/// Opened data or Control at its sealed version and seat epoch.
pub(crate) struct EvidenceFrame<'a> {
    pub(crate) stream: FrameStream,
    pub(crate) version: Version,
    pub(crate) epoch: u64,
    pub(crate) record: &'a Record,
}

pub(crate) enum DecisionSlot<'a> {
    /// An Xact opened at the ordinary decision slot.
    Present(EvidenceFrame<'a>),
    /// The untruncated read found no Xact at the decision slot.
    Absent,
    Trimmed,
}

/// Evidence that the coordinator can no longer fill an empty decision slot in its own log.
pub(crate) enum CoordinatorEnd<'a> {
    Open,
    Fenced,
    LaterFrame(EvidenceFrame<'a>),
}

/// Reads from the database segment owning v+1 or the retained sources of its adopted lineage.
pub(crate) enum CoordinatorRead<'a> {
    OwnLog { slot: DecisionSlot<'a>, end: CoordinatorEnd<'a>, successor_void: Option<EvidenceFrame<'a>> },
    Adopted { slot: DecisionSlot<'a>, successor_void: Option<EvidenceFrame<'a>> },
    Succeeded { cut: Version },
    Unknown,
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum CoordinatorEvidence {
    Pending,
    Undone,
    Terminal(CopyKind),
}

fn data_of(frame: &EvidenceFrame<'_>, coordinator: ShardId) -> bool {
    match frame.stream {
        FrameStream::Home => coordinator == ShardId::HOME,
        FrameStream::Shard { shard, .. } => coordinator.0 == shard.get(),
        FrameStream::Control => false,
    }
}

/// The caller binds the read to the first hop of the coordinator's durable lineage.
/// A failed read propagates its typed error and an unreadable trail stays pending.
pub(crate) fn coordinator_evidence(
    holder: ShardId, hold: UnsettledHold, undone: &[UndoneLeaf], read: Result<CoordinatorRead<'_>>,
) -> Result<CoordinatorEvidence> {
    if undone.iter().any(|interval| interval.holds(hold.v.0)) {
        return Ok(CoordinatorEvidence::Undone);
    }

    let bad_decision = || Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
        "The opened Xact does not belong to the holder's coordinator decision");
    let decision_at = Version(hold.v.0.checked_add(1).ok_or_else(bad_decision)?);
    let (slot, end, successor_void) = match read? {
        CoordinatorRead::OwnLog { slot, end, successor_void } => (slot, end, successor_void),
        CoordinatorRead::Adopted { slot, successor_void } => (slot, CoordinatorEnd::Open, successor_void),
        CoordinatorRead::Succeeded { cut } if hold.v <= cut => return Err(Anomaly::from_code(
            crate::errors::XACT_EVIDENCE_LINEAGE, "The coordinator loss kept a transaction with an unresolved hold")),
        CoordinatorRead::Succeeded { .. } | CoordinatorRead::Unknown => return Ok(CoordinatorEvidence::Pending),
    };

    if let Some(frame) = successor_void {
        if matches!(slot, DecisionSlot::Present(_)) || !data_of(&frame, hold.coordinator)
            || frame.version <= decision_at || frame.epoch <= hold.coordinator_epoch
            || !matches!(frame.record, Record::Shard(ShardRecord::Xact {
                v, coordinator, outcome: XactOutcome::Void, ..
            }) if *v == hold.v.0 && *coordinator == hold.coordinator)
        {
            return Err(bad_decision());
        }
        return Ok(CoordinatorEvidence::Terminal(CopyKind::Void));
    }

    let frame = match slot {
        DecisionSlot::Present(frame) => frame,
        DecisionSlot::Trimmed => return Err(Anomaly::from_code(
            crate::errors::XACT_EVIDENCE_TRIMMED, "The coordinator's decision slot is below the retained prefix")),
        DecisionSlot::Absent => return Ok(match end {
            CoordinatorEnd::Fenced => CoordinatorEvidence::Terminal(CopyKind::Void),
            CoordinatorEnd::LaterFrame(frame) if data_of(&frame, hold.coordinator) && frame.version > decision_at =>
                CoordinatorEvidence::Terminal(CopyKind::Void),
            CoordinatorEnd::Open | CoordinatorEnd::LaterFrame(_) => CoordinatorEvidence::Pending,
        }),
    };
    if frame.version != decision_at || frame.epoch != hold.coordinator_epoch || !data_of(&frame, hold.coordinator) {
        return Err(bad_decision());
    }
    let Record::Shard(ShardRecord::Xact { v, transaction, coordinator, outcome, writes, .. }) = frame.record else {
        return Err(bad_decision());
    };
    if (*v, *transaction, *coordinator) != (hold.v.0, hold.transaction, hold.coordinator) {
        return Err(bad_decision());
    }
    let terminal = match outcome {
        XactOutcome::Commit => {
            let share = writes.iter().find(|share| share.shard == holder).ok_or_else(bad_decision)?;
            CopyKind::Xact { share: share.payload.clone(), sections: share.sections.clone() }
        }
        XactOutcome::Refuse => CopyKind::Refuse,
        XactOutcome::Void => return Err(bad_decision()),
    };
    Ok(CoordinatorEvidence::Terminal(terminal))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::multi::xacts::take::HolderSlots;
    use rtdb_format::log_record::shard::Share;

    fn hold(coordinator: ShardId) -> UnsettledHold {
        UnsettledHold {
            v: Version(10), coordinator, coordinator_epoch: 2, transaction: [4; 32],
            slots: HolderSlots { held_at: Version(8), terminal_at: Version(15) },
        }
    }

    #[test]
    fn coordinator_evidence_never_voids_from_trim_error_or_succession() {
        let holder = ShardId(1);
        let held = hold(ShardId::HOME);
        for read in [
            CoordinatorRead::OwnLog { slot: DecisionSlot::Trimmed, end: CoordinatorEnd::Fenced, successor_void: None },
            CoordinatorRead::Adopted { slot: DecisionSlot::Trimmed, successor_void: None },
        ] {
            assert_eq!(coordinator_evidence(holder, held, &[], Ok(read)).unwrap_err().code, crate::errors::XACT_EVIDENCE_TRIMMED);
        }
        assert_eq!(coordinator_evidence(holder, held, &[], Ok(CoordinatorRead::Succeeded { cut: Version(10) }))
            .unwrap_err().code, crate::errors::XACT_EVIDENCE_LINEAGE);
        let above_cut = CoordinatorRead::Succeeded { cut: Version(9) };
        assert_eq!(coordinator_evidence(holder, held, &[], Ok(above_cut)).unwrap(), CoordinatorEvidence::Pending);
        let read_error = || Err(Anomaly::from_code(rtdb_log::errors::LOG_UNAVAILABLE, "read did not settle"));
        assert_eq!(coordinator_evidence(holder, held, &[], read_error()).unwrap_err().code, rtdb_log::errors::LOG_UNAVAILABLE);
        assert_eq!(coordinator_evidence(holder, held, &[UndoneLeaf { cap_version: 9, marker_version: 20 }], read_error())
            .unwrap(), CoordinatorEvidence::Undone);
    }

    #[test]
    fn coordinator_evidence_home_uses_only_the_home_data_stream_for_settled_absence() {
        let holder = ShardId(1);
        let held = hold(ShardId::HOME);
        for (stream, expected) in [(FrameStream::Control, CoordinatorEvidence::Pending),
            (FrameStream::Home, CoordinatorEvidence::Terminal(CopyKind::Void))]
        {
            let read = CoordinatorRead::OwnLog { slot: DecisionSlot::Absent, successor_void: None,
                end: CoordinatorEnd::LaterFrame(EvidenceFrame {
                    stream, version: Version(14), epoch: 2, record: &Record::Beacon,
                }),
            };
            assert_eq!(coordinator_evidence(holder, held, &[], Ok(read)).unwrap(), expected);
        }
        let adopted = CoordinatorRead::Adopted { slot: DecisionSlot::Absent, successor_void: None };
        assert_eq!(coordinator_evidence(holder, held, &[], Ok(adopted)).unwrap(), CoordinatorEvidence::Pending);
    }

    #[test]
    fn coordinator_evidence_keeps_an_empty_commit_and_reads_explicit_void_above_a_trim() {
        let holder = ShardId(1);
        let held = hold(ShardId::HOME);
        let decision = |outcome| Record::Shard(ShardRecord::Xact {
            v: held.v.0, transaction: held.transaction, coordinator: held.coordinator, outcome, scoped: None,
            writes: vec![Share { shard: holder, payload: vec![], sections: vec![] }],
        });
        let commit = decision(XactOutcome::Commit);
        let opened = CoordinatorRead::OwnLog { successor_void: None, end: CoordinatorEnd::Open, slot: DecisionSlot::Present(EvidenceFrame {
            stream: FrameStream::Home, version: Version(11), epoch: 2, record: &commit,
        }) };
        assert_eq!(coordinator_evidence(holder, held, &[], Ok(opened)).unwrap(),
            CoordinatorEvidence::Terminal(CopyKind::Xact { share: vec![], sections: vec![] }));

        let void = decision(XactOutcome::Void);
        let read_void = |epoch| CoordinatorRead::OwnLog {
            slot: DecisionSlot::Trimmed, end: CoordinatorEnd::Fenced, successor_void: Some(EvidenceFrame {
                stream: FrameStream::Home, version: Version(23), epoch, record: &void,
            }),
        };
        assert_eq!(coordinator_evidence(holder, held, &[], Ok(read_void(3))).unwrap(), CoordinatorEvidence::Terminal(CopyKind::Void));
        assert_eq!(coordinator_evidence(holder, held, &[], Ok(read_void(2))).unwrap_err().code, rtdb_log::errors::LOG_CORRUPTED);
    }
}
