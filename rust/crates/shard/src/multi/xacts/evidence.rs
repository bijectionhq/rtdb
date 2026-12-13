//! Adjudicate a holder's read from the selected coordinator lineage (R87 §2.4-X X7′).

use rtdb_format::log_record::shard::ShardId;
use rtdb_shard_proof::record::{PlacedRecord as Record, CopyKind, ShardRecord, XactOutcome};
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

impl<'a> EvidenceFrame<'a> {
    /// Open coordinates from the authenticated data frame returned by the log reader.
    pub(crate) fn from_entry(at: logkeeper_contract::Lsn, entry: &'a rtdb_log::segment_log::Entry<Record>) -> Result<Self> {
        let stream = entry.coordinates.stream;
        let epoch = match stream {
            FrameStream::Shard { epoch, .. } => epoch,
            FrameStream::Home | FrameStream::Control => entry.epoch.0,
        };
        Ok(Self {
            stream, epoch, version: entry.coordinates.version(at)?, record: &entry.record,
        })
    }
}

pub(crate) enum DecisionSlot<'a> {
    /// An Xact opened at the ordinary decision slot.
    Present(EvidenceFrame<'a>),
    /// The untruncated read found no Xact at the decision slot.
    Absent,
    Trimmed,
}

/// Classify the exact slot in a retained prefix of the already selected physical coordinator database.
/// The caller obtains the trim boundary and frames from the same observation.
/// Absence here still needs the end evidence checked by `coordinator_evidence`.
pub(crate) fn read_decision_slot<'a>(
    hold: UnsettledHold, trimmed_through: Version, frames: impl IntoIterator<Item = Result<EvidenceFrame<'a>>>,
) -> Result<DecisionSlot<'a>> {
    let at = Version(hold.v.0.checked_add(1).ok_or_else(bad_decision)?);
    if trimmed_through >= at {
        return Ok(DecisionSlot::Trimmed);
    }
    for opened in frames {
        let frame = opened?;
        if !data_of(&frame, hold.coordinator) || frame.version != at {
            continue;
        }
        if frame.epoch != hold.coordinator_epoch || !matches!(frame.record, Record::Shard(ShardRecord::Xact { .. })) {
            return Err(bad_decision());
        }
        return Ok(DecisionSlot::Present(frame));
    }
    Ok(DecisionSlot::Absent)
}

/// Evidence that the coordinator can no longer fill an empty decision slot in its own log.
pub(crate) enum CoordinatorEnd<'a> {
    Open,
    Fenced(SuccessorRun),
    LaterFrame(EvidenceFrame<'a>),
}

/// Reads from the database segment owning v+1 or the retained sources of its adopted lineage.
pub(crate) enum CoordinatorRead<'a> {
    OwnLog { slot: DecisionSlot<'a>, end: CoordinatorEnd<'a> },
    Adopted { slot: DecisionSlot<'a>, giver_run: SuccessorRun },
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

/// The prefix of a fenced coordinator's later data frames in the same database.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SuccessorRun {
    Unfinished,
    Ended,
    Found,
}

fn bad_decision() -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
        "The opened Xact does not belong to the holder's coordinator decision")
}

/// Examine data frames strictly after the original epoch's installed end.
/// The caller supplies only the physical database that owned the fenced epoch, including after a merge.
/// The iterator can cross any number of seat epochs and is consumed only through the sought Void or the first other frame.
pub(crate) fn scan_successor_void_run<'a>(
    hold: UnsettledHold, frames: impl IntoIterator<Item = Result<EvidenceFrame<'a>>>,
) -> Result<SuccessorRun> {
    let decision_at = Version(hold.v.0.checked_add(1).ok_or_else(bad_decision)?);
    for opened in frames {
        let frame = opened?;
        if frame.stream == FrameStream::Control {
            continue;
        }
        if !data_of(&frame, hold.coordinator) || frame.version <= decision_at || frame.epoch <= hold.coordinator_epoch {
            return Err(bad_decision());
        }
        let Record::Shard(ShardRecord::Xact {
            v, transaction, coordinator, outcome: XactOutcome::Void, ..
        }) = frame.record else {
            return Ok(SuccessorRun::Ended);
        };
        if *coordinator != hold.coordinator {
            return Err(bad_decision());
        }
        if *v == hold.v.0 {
            if *transaction != hold.transaction {
                return Err(Anomaly::from_code(crate::errors::XACT_DIGEST_MISMATCH,
                    "The successor Void and the durable Held carry different transaction digests"));
            }
            return Ok(SuccessorRun::Found);
        }
    }
    Ok(SuccessorRun::Unfinished)
}

/// The caller binds the read to the first hop of the coordinator's durable lineage.
/// A failed read propagates its typed error and an unreadable trail stays pending.
pub(crate) fn coordinator_evidence(
    holder: ShardId, hold: UnsettledHold, undone: &[UndoneLeaf], read: Result<CoordinatorRead<'_>>,
) -> Result<CoordinatorEvidence> {
    if undone.iter().any(|interval| interval.holds(hold.v.0)) {
        return Ok(CoordinatorEvidence::Undone);
    }

    let decision_at = Version(hold.v.0.checked_add(1).ok_or_else(bad_decision)?);
    let (slot, end, run) = match read? {
        CoordinatorRead::OwnLog { slot, end: CoordinatorEnd::Fenced(run) } =>
            (slot, CoordinatorEnd::Fenced(run), run),
        CoordinatorRead::OwnLog { slot, end } => (slot, end, SuccessorRun::Unfinished),
        CoordinatorRead::Adopted { slot, giver_run } => (slot, CoordinatorEnd::Open, giver_run),
        CoordinatorRead::Succeeded { cut } if hold.v <= cut => return Err(Anomaly::from_code(
            crate::errors::XACT_EVIDENCE_LINEAGE, "The coordinator loss kept a transaction with an unresolved hold")),
        CoordinatorRead::Succeeded { .. } | CoordinatorRead::Unknown => return Ok(CoordinatorEvidence::Pending),
    };

    if run == SuccessorRun::Found {
        if matches!(slot, DecisionSlot::Present(_)) {
            return Err(bad_decision());
        }
        return Ok(CoordinatorEvidence::Terminal(CopyKind::Void));
    }

    let frame = match slot {
        DecisionSlot::Present(frame) => frame,
        DecisionSlot::Trimmed => return Err(Anomaly::from_code(
            crate::errors::XACT_EVIDENCE_TRIMMED, "The coordinator's decision slot is below the retained prefix")),
        DecisionSlot::Absent => return Ok(match end {
            CoordinatorEnd::Fenced(SuccessorRun::Ended) => CoordinatorEvidence::Terminal(CopyKind::Void),
            CoordinatorEnd::LaterFrame(frame) if data_of(&frame, hold.coordinator)
                && frame.epoch == hold.coordinator_epoch && frame.version > decision_at =>
                CoordinatorEvidence::Terminal(CopyKind::Void),
            CoordinatorEnd::Open | CoordinatorEnd::Fenced(_) | CoordinatorEnd::LaterFrame(_) => CoordinatorEvidence::Pending,
        }),
    };
    if frame.version != decision_at || frame.epoch != hold.coordinator_epoch || !data_of(&frame, hold.coordinator) {
        return Err(bad_decision());
    }
    let Record::Shard(ShardRecord::Xact { v, transaction, coordinator, outcome, writes, .. }) = frame.record else {
        return Err(bad_decision());
    };
    if (*v, *coordinator) != (hold.v.0, hold.coordinator) {
        return Err(bad_decision());
    }
    if *transaction != hold.transaction {
        return Err(Anomaly::from_code(crate::errors::XACT_DIGEST_MISMATCH,
            "The coordinator decision and the durable Held carry different transaction digests"));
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
    use rtdb_shard_proof::record::{Share, ShareKind};

    /// The coordinator's own share of its `Xact` (R87 X.37.1), empty.
    fn coordinator_share(coordinator: ShardId) -> Share {
        Share { kind: ShareKind::Coordinator, hold: None, shard: coordinator, payload: vec![], sections: vec![] }
    }

    fn hold(coordinator: ShardId) -> UnsettledHold {
        UnsettledHold {
            v: Version(10), coordinator, coordinator_epoch: 2, transaction: [4; 32],
            slots: HolderSlots { held_at: Version(8), terminal_at: Version(15) },
            terminal_time: rtdb_value::timestamp::Timestamp(207),
        }
    }

    #[test]
    fn coordinator_decision_slot_uses_the_authenticated_placement_epoch_and_data_stream() {
        use logkeeper_contract::Lsn;
        use rtdb_history::frame_header::FrameCoordinates;
        use rtdb_value::coord::WriterEpoch;

        let holder = ShardId(2);
        let c = ShardId(1);
        let held = hold(c);
        let entry = |stream, offset, record| rtdb_log::segment_log::Entry {
            epoch: WriterEpoch(7), record, fork: None, sections: Default::default(), witnessed: Vec::new(),
            coordinates: FrameCoordinates { stream, offset, ordinal: 0 },
        };
        let xact = Record::Shard(ShardRecord::Xact {
            v: 10, transaction: [4; 32], coordinator: c, outcome: XactOutcome::Refuse, writes: vec![coordinator_share(c)], scoped: None,
        });
        let owner = |epoch| FrameStream::Shard { shard: c.0.try_into().unwrap(), epoch, home_epoch: 7 };
        let control = entry(FrameStream::Control, 6, Record::Beacon);
        let wrong_epoch = entry(owner(7), 5, xact.clone());
        let exact = entry(owner(2), 5, xact);
        let frames = || [EvidenceFrame::from_entry(Lsn(5), &control), EvidenceFrame::from_entry(Lsn(6), &exact)];
        let slot = read_decision_slot(held, Version(8), frames()).unwrap();
        assert_eq!(coordinator_evidence(holder, held, &[], Ok(CoordinatorRead::OwnLog {
            slot, end: CoordinatorEnd::Open,
        })).unwrap(), CoordinatorEvidence::Terminal(CopyKind::Refuse));
        assert!(read_decision_slot(held, Version(8), [EvidenceFrame::from_entry(Lsn(6), &wrong_epoch)]).is_err());
        assert!(matches!(read_decision_slot(held, Version(11), frames()).unwrap(), DecisionSlot::Trimmed));
        assert!(matches!(read_decision_slot(hold(ShardId::HOME), Version(8), frames()).unwrap(), DecisionSlot::Absent));
        let home_xact = entry(FrameStream::Home, 5, Record::Shard(ShardRecord::Xact {
            v: 10, transaction: [4; 32], coordinator: ShardId::HOME, outcome: XactOutcome::Refuse,
            writes: vec![coordinator_share(ShardId::HOME)], scoped: None,
        }));
        let home_hold = UnsettledHold { coordinator_epoch: 7, ..hold(ShardId::HOME) };
        let observed = [EvidenceFrame::from_entry(Lsn(5), &control), EvidenceFrame::from_entry(Lsn(6), &home_xact)];
        assert!(matches!(read_decision_slot(home_hold, Version(8), observed).unwrap(),
            DecisionSlot::Present(EvidenceFrame { stream: FrameStream::Home, epoch: 7, version: Version(11), .. })));
    }

    #[test]
    fn coordinator_evidence_never_voids_from_trim_error_or_succession() {
        let holder = ShardId(1);
        let held = hold(ShardId::HOME);
        for read in [
            CoordinatorRead::OwnLog { slot: DecisionSlot::Trimmed, end: CoordinatorEnd::Fenced(SuccessorRun::Ended) },
            CoordinatorRead::Adopted { slot: DecisionSlot::Trimmed, giver_run: SuccessorRun::Ended },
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
            let read = CoordinatorRead::OwnLog { slot: DecisionSlot::Absent,
                end: CoordinatorEnd::LaterFrame(EvidenceFrame {
                    stream, version: Version(14), epoch: 2, record: &Record::Beacon,
                }),
            };
            assert_eq!(coordinator_evidence(holder, held, &[], Ok(read)).unwrap(), expected);
        }
        let adopted = CoordinatorRead::Adopted { slot: DecisionSlot::Absent, giver_run: SuccessorRun::Ended };
        assert_eq!(coordinator_evidence(holder, held, &[], Ok(adopted)).unwrap(), CoordinatorEvidence::Pending);
    }

    #[test]
    fn coordinator_evidence_keeps_an_empty_commit_and_reads_explicit_void_above_a_trim() {
        let holder = ShardId(1);
        let held = hold(ShardId::HOME);
        let decision = |outcome| Record::Shard(ShardRecord::Xact {
            v: held.v.0, transaction: held.transaction, coordinator: held.coordinator, outcome, scoped: None,
            writes: vec![
                coordinator_share(held.coordinator),
                Share { kind: ShareKind::Holder(held.slots), hold: None, shard: holder, payload: vec![], sections: vec![] },
            ],
        });
        let commit = decision(XactOutcome::Commit);
        let opened = CoordinatorRead::OwnLog { end: CoordinatorEnd::Open, slot: DecisionSlot::Present(EvidenceFrame {
            stream: FrameStream::Home, version: Version(11), epoch: 2, record: &commit,
        }) };
        assert_eq!(coordinator_evidence(holder, held, &[], Ok(opened)).unwrap(),
            CoordinatorEvidence::Terminal(CopyKind::Xact { share: vec![], sections: vec![] }));

        let void = decision(XactOutcome::Void);
        let read_void = |epoch| scan_successor_void_run(held, [Ok(EvidenceFrame {
            stream: FrameStream::Home, version: Version(23), epoch, record: &void,
        })]);
        let run = read_void(3).unwrap();
        let read = CoordinatorRead::OwnLog { slot: DecisionSlot::Trimmed, end: CoordinatorEnd::Fenced(run) };
        assert_eq!(coordinator_evidence(holder, held, &[], Ok(read)).unwrap(), CoordinatorEvidence::Terminal(CopyKind::Void));
        assert_eq!(read_void(2).unwrap_err().code, rtdb_log::errors::LOG_CORRUPTED);
    }

    fn void_frame(v: u64, transaction: [u8; 32]) -> Record {
        Record::Shard(ShardRecord::Xact {
            v, transaction, coordinator: ShardId::HOME, outcome: XactOutcome::Void, scoped: None,
            writes: vec![coordinator_share(ShardId::HOME)],
        })
    }

    #[test]
    fn coordinator_evidence_follows_the_void_run_across_successors_until_the_first_other_frame() {
        let held = hold(ShardId::HOME);
        let first = void_frame(9, [3; 32]);
        let second = void_frame(10, held.transaction);
        let frame = |epoch, at, record| Ok(EvidenceFrame {
            stream: FrameStream::Home, version: Version(at), epoch, record,
        });

        let run = scan_successor_void_run(held, [frame(3, 21, &first), frame(4, 25, &second)]).unwrap();
        assert_eq!(run, SuccessorRun::Found);
        let earlier = UnsettledHold { v: Version(9), transaction: [3; 32], ..held };
        assert_eq!(scan_successor_void_run(earlier, [frame(3, 21, &first)]).unwrap(), SuccessorRun::Found);

        let unfinished = scan_successor_void_run(held, [frame(3, 21, &first)]).unwrap();
        let read = |run| CoordinatorRead::OwnLog { slot: DecisionSlot::Absent, end: CoordinatorEnd::Fenced(run) };
        assert_eq!(coordinator_evidence(ShardId(1), held, &[], Ok(read(unfinished))).unwrap(), CoordinatorEvidence::Pending);

        let ended = scan_successor_void_run(held, [
            frame(3, 21, &first),
            Ok(EvidenceFrame { stream: FrameStream::Control, version: Version(22), epoch: 3, record: &Record::Beacon }),
            frame(4, 24, &Record::Beacon),
            frame(5, 25, &second),
        ]).unwrap();
        assert_eq!(ended, SuccessorRun::Ended);
        assert_eq!(coordinator_evidence(ShardId(1), held, &[], Ok(read(ended))).unwrap(), CoordinatorEvidence::Terminal(CopyKind::Void));
    }

    #[test]
    fn coordinator_evidence_refuses_a_void_with_another_transaction_digest() {
        let held = hold(ShardId::HOME);
        let wrong = void_frame(10, [5; 32]);
        let read = scan_successor_void_run(held, [Ok(EvidenceFrame {
            stream: FrameStream::Home, version: Version(21), epoch: 3, record: &wrong,
        })]);
        assert_eq!(read.unwrap_err().code, crate::errors::XACT_DIGEST_MISMATCH);
    }
}
