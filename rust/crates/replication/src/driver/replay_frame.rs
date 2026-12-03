use rtdb_fold::{
    cursor::{ClaimDecision, Cursor, Decision, FrameIdentity},
    history::Delivery,
    kafka::{TermFence, TermRecord, Verdict},
};
use rtdb_format::envelope::{
    barrier::Barrier,
    chained::{ChainedBody, ChainedReplicaFrame},
    intake::ExternalResume,
    seal_header::SealCoordinate,
};
use rtdb_storage::log::{LogMetadata, StoredLogRecord};
use rtdb_types::{
    Anomaly, Result, Term, TermSequence,
    kernel::{Claim, Digest, Entry, Epoch, Framed, Op, Pos, Src, StoredEntry, TenureKind},
};

use super::source_cursor::source_intake;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum WriteStamp {
    Claim { term: Term, nonce: [u8; 16] },
    Sequenced { term: Term, sequence: TermSequence },
}

pub(super) enum KafkaFrame {
    Entry(ChainedReplicaFrame),
    Barrier(Barrier),
}

pub(super) struct KafkaReplayFrame {
    pub at: Pos,
    pub metadata: LogMetadata,
    pub stored: Digest,
    pub frame: KafkaFrame,
}

pub(super) enum KafkaReplay<V> {
    Duplicate,
    Advance {
        delivery: Delivery<V>,
        fence: TermFence,
        resume: Option<ExternalResume>,
    },
}

impl KafkaReplayFrame {
    pub(super) fn decode(record: &StoredLogRecord) -> Result<Self> {
        let metadata = record.record.metadata;
        let at = Pos::from_zero_based_offset(metadata.offset.0).ok_or_else(|| {
            Anomaly::fault(
                "rtdb/journal-regressed",
                "The Kafka replica record has no position",
            )
        })?;
        let frame = match Barrier::decode(&record.record.payload)? {
            Some(barrier) => KafkaFrame::Barrier(barrier),
            None => KafkaFrame::Entry(ChainedReplicaFrame::decode(record.record.payload.clone())?),
        };
        if let Some(authenticated) = record.authenticated
            && !frame.matches_selector(authenticated.header.coordinate)
        {
            return Err(Anomaly::fault(
                "rtdb/journal-regressed",
                "Replica record disagrees with its authenticated selector",
            ));
        }
        Ok(Self {
            at,
            metadata,
            stored: record.digest,
            frame,
        })
    }

    pub(super) fn write_stamp(&self) -> Option<WriteStamp> {
        let KafkaFrame::Entry(frame) = &self.frame else {
            return None;
        };
        Some(match frame.body {
            ChainedBody::Claim(nonce) => WriteStamp::Claim {
                term: frame.term,
                nonce,
            },
            _ => WriteStamp::Sequenced {
                term: frame.term,
                sequence: frame.sequence,
            },
        })
    }

    pub(super) fn stage<V>(
        self,
        cursor: &Cursor,
        fence: &TermFence,
        project: impl FnOnce(ChainedReplicaFrame) -> Result<Entry<V>>,
    ) -> Result<KafkaReplay<V>> {
        let term_record = self.term_record();
        let entry = match self.frame {
            KafkaFrame::Entry(frame) => Some(frame),
            KafkaFrame::Barrier(_) => None,
        };
        let identity = entry.as_ref().map(|frame| FrameIdentity {
            at: self.at.0,
            prev: frame.header.prev,
            replay_from: frame.header.replay_from.map(|at| at.0),
            stored: self.stored,
        });
        let inert = Delivery::Inert {
            at: self.at,
            stored: self.stored,
        };
        if let (TermRecord::Claim { .. }, Some(identity)) = (term_record, identity) {
            match cursor.decide_claim(identity) {
                ClaimDecision::Eligible => {}
                ClaimDecision::Inert => {
                    return Ok(KafkaReplay::Advance {
                        delivery: inert,
                        fence: fence.clone(),
                        resume: None,
                    });
                }
                ClaimDecision::Duplicate => return Ok(KafkaReplay::Duplicate),
                ClaimDecision::Gap => return Err(gap(cursor, self.at)),
                ClaimDecision::Regressed => return Err(regressed()),
            }
        } else {
            match cursor.decide_raw_position(
                self.at.0,
                self.stored,
                identity.map(|frame| frame.prev),
            ) {
                Decision::Apply => {}
                Decision::Skip => return Ok(KafkaReplay::Duplicate),
                Decision::Gap => return Err(gap(cursor, self.at)),
                Decision::Regressed => return Err(regressed()),
            }
        }

        let mut next_fence = fence.clone();
        let admission = next_fence.admit(term_record)?;
        let (delivery, resume) = match (admission.verdict, entry, identity) {
            (Verdict::Apply, Some(frame), Some(identity))
                if cursor.decide(identity) == Decision::Apply =>
            {
                let outcome_position = match &frame.body {
                    ChainedBody::External(batch) => batch.outcome_position(),
                    ChainedBody::Control(batch) => batch.outcome_position(),
                    _ => self.at,
                };
                if outcome_position != self.at {
                    return Err(regressed());
                }
                let header = frame.header;
                let (entry, resume) = project_entry(frame, project)?;
                (
                    Delivery::Admitted(Framed {
                        at: self.at,
                        header,
                        stored: StoredEntry {
                            entry,
                            digest: self.stored,
                        },
                    }),
                    resume,
                )
            }
            (Verdict::Apply, _, _) => return Err(regressed()),
            _ => (inert, None),
        };
        Ok(KafkaReplay::Advance {
            delivery,
            fence: next_fence,
            resume,
        })
    }

    pub(super) fn term_record(&self) -> TermRecord {
        match &self.frame {
            KafkaFrame::Barrier(barrier) => TermRecord::Barrier {
                term: barrier.term(),
            },
            KafkaFrame::Entry(frame) if matches!(frame.body, ChainedBody::Claim(_)) => {
                TermRecord::Claim { term: frame.term }
            }
            KafkaFrame::Entry(frame) => TermRecord::Sequenced {
                term: frame.term,
                sequence: frame.sequence,
            },
        }
    }
}

impl KafkaFrame {
    fn matches_selector(&self, selector: SealCoordinate) -> bool {
        match self {
            Self::Entry(frame) => frame.matches_replica_selector(selector),
            Self::Barrier(barrier) => barrier.matches_selector(selector),
        }
    }
}

fn project_entry<V>(
    frame: ChainedReplicaFrame,
    project: impl FnOnce(ChainedReplicaFrame) -> Result<Entry<V>>,
) -> Result<(Entry<V>, Option<ExternalResume>)> {
    if let ChainedBody::FormatFloor { version } = frame.body {
        rtdb_format::require_format(version)?;
    }
    match frame.body {
        ChainedBody::Claim(_) => Ok((
            Entry::Claim(Claim {
                epoch: Epoch(u64::try_from(frame.term.0).map_err(|_| regressed())?),
                tenure: TenureKind::Writer,
            }),
            None,
        )),
        ChainedBody::Announce(announce) => Ok((Entry::Announce(announce), None)),
        ChainedBody::Control(ref control) => {
            let time = control.system_time();
            let source = control.source_position();
            let intake = source_intake(source.epoch(), source)?;
            let expected = control.history_op::<()>();
            let Entry::Batch(mut batch) = project(frame)? else {
                return Err(regressed());
            };
            let mut effects = batch.ops.iter().filter(|op| !matches!(op, Op::Receipt(_)));
            let matches_control = match (effects.next(), expected) {
                (
                    Some(Op::Attach {
                        name,
                        incarnation,
                        log,
                    }),
                    Op::Attach {
                        name: expected_name,
                        incarnation: expected_incarnation,
                        log: expected_log,
                    },
                ) => {
                    name == &expected_name
                        && *incarnation == expected_incarnation
                        && log == &expected_log
                }
                (Some(Op::Detach { name }), Op::Detach { name: expected }) => name == &expected,
                _ => false,
            };
            if !matches_control
                || effects.next().is_some()
                || batch.t != time
                || batch
                    .intake
                    .as_ref()
                    .is_some_and(|observed| observed != &intake)
            {
                return Err(regressed());
            }
            batch.intake = Some(intake);
            Ok((Entry::Batch(batch), None))
        }
        ChainedBody::DropTables(ref drop) => {
            let expected = drop.tables().to_vec();
            let time = drop.as_of();
            let Entry::Batch(batch) = project(frame)? else {
                return Err(regressed());
            };
            let tables = batch.ops.iter().map(|op| match op {
                Op::DropTable { table } => Some(table),
                _ => None,
            });
            if batch.t != time
                || batch.key.is_some()
                || batch.intake.is_some()
                || !tables.eq(expected.iter().map(Some))
            {
                return Err(regressed());
            }
            Ok((Entry::Batch(batch), None))
        }
        ChainedBody::External(ref batch) => {
            let intake = batch.intake();
            let resume = batch.resume();
            let system_time = batch.system_time();
            let Entry::Batch(mut projected) = project(frame)? else {
                return Err(regressed());
            };
            if projected.t != system_time
                || projected
                    .intake
                    .as_ref()
                    .is_some_and(|offered| offered != &intake)
                || projected.ops.iter().any(is_database_control)
            {
                return Err(regressed());
            }
            projected.intake = Some(intake);
            Ok((Entry::Batch(projected), Some(resume)))
        }
        ChainedBody::Publication(ref record) => {
            let expected = record.publication().clone();
            match project(frame)? {
                Entry::Publish(publication) if publication == expected => {
                    Ok((Entry::Publish(publication), None))
                }
                _ => Err(regressed()),
            }
        }
        ChainedBody::Removed(ref removed) => {
            let expected = removed.clone();
            match project(frame)? {
                Entry::Removed(removed) if removed == expected => {
                    Ok((Entry::Removed(removed), None))
                }
                _ => Err(regressed()),
            }
        }
        _ => match project(frame)? {
            Entry::Claim(_) | Entry::Announce(_) | Entry::Publish(_) | Entry::Removed(_) => {
                Err(regressed())
            }
            Entry::Batch(batch)
                if batch
                    .intake
                    .as_ref()
                    .is_some_and(|intake| matches!(intake.src, Src::External(_)))
                    || batch.ops.iter().any(is_database_control) =>
            {
                Err(regressed())
            }
            entry => Ok((entry, None)),
        },
    }
}

fn is_database_control<V>(operation: &Op<V>) -> bool {
    matches!(
        operation,
        Op::Attach { .. } | Op::Detach { .. } | Op::DropTable { .. }
    )
}

fn gap(cursor: &Cursor, at: Pos) -> Anomaly {
    Anomaly::fault(
        "rtdb/journal-gap",
        format!(
            "Expected a replica record after {}, received {}",
            cursor.cut(),
            at.0
        ),
    )
}

fn regressed() -> Anomaly {
    Anomaly::fault(
        "rtdb/journal-regressed",
        "Replica record disagrees with the verified journal prefix",
    )
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use rtdb_fold::{
        digest::stored_frame_digest,
        history::{Folded, Machine, step},
    };
    use rtdb_format::envelope::{ReplicaBody, seal_header::SealHeader};
    use rtdb_storage::log::{AuthenticatedFrame, LogOffset, LogRecord};
    use rtdb_types::{
        Term, TermSequence, Timestamp,
        kernel::{Batch, Header, Incarnation},
    };

    use super::*;

    fn record(offset: i64, envelope: Bytes) -> StoredLogRecord {
        StoredLogRecord {
            record: LogRecord::new(
                LogMetadata {
                    offset: LogOffset(offset),
                    timestamp: Timestamp(11),
                },
                envelope,
            ),
            digest: [0x12; 32],
            authenticated: None,
        }
    }

    #[test]
    fn fold_kafka_replay_keeps_barriers_and_claims_distinct() {
        let term = Term(5);
        let header = Header {
            prev: [0x34; 32],
            replay_from: Some(Pos(2)),
        };
        let claim = ChainedReplicaFrame {
            header,
            term,
            sequence: TermSequence(0),
            body: ChainedBody::Claim([0x56; 16]),
        }
        .encode()
        .unwrap();
        let data = ChainedReplicaFrame {
            header,
            term,
            sequence: TermSequence(1),
            body: ChainedBody::Replica(ReplicaBody::NoOp(Default::default())),
        }
        .encode()
        .unwrap();
        let barrier = Barrier::new(term, [2; 16]).unwrap().encode();
        for (offset, payload, term_record) in [
            (5, Bytes::from(claim), TermRecord::Claim { term }),
            (
                6,
                Bytes::copy_from_slice(&barrier),
                TermRecord::Barrier { term },
            ),
            (
                7,
                Bytes::from(data),
                TermRecord::Sequenced {
                    term,
                    sequence: TermSequence(1),
                },
            ),
        ] {
            let frame = KafkaReplayFrame::decode(&record(offset, payload)).unwrap();
            assert_eq!(frame.at, Pos(offset as u64 + 1));
            assert_eq!(frame.metadata.offset, LogOffset(offset));
            assert_eq!(frame.metadata.timestamp, Timestamp(11));
            assert_eq!(frame.stored, [0x12; 32]);
            assert_eq!(frame.term_record(), term_record);
        }
        let sentinel = KafkaReplayFrame::decode(&record(-1, Bytes::copy_from_slice(&barrier)));
        assert_eq!(sentinel.err().unwrap().code, "rtdb/journal-regressed");
    }

    struct ReplayState;

    impl Machine for ReplayState {
        type Value = ();
        type Prepared = ();
        type Retry = ();
        type Invalid = ();

        fn prepare(&self, _: &Batch<()>) -> std::result::Result<(), ()> {
            Ok(())
        }

        fn apply(self, _: Pos, _: ()) -> std::result::Result<Self, ()> {
            Ok(self)
        }
    }

    fn entry_record(at: u64, header: Header, term: i64, sequence: i64) -> StoredLogRecord {
        let body = if sequence == 0 {
            ChainedBody::Claim([0x56; 16])
        } else {
            ChainedBody::Replica(ReplicaBody::NoOp(Default::default()))
        };
        let payload = ChainedReplicaFrame {
            header,
            term: Term(term),
            sequence: TermSequence(sequence),
            body,
        }
        .encode()
        .unwrap();
        let digest = stored_frame_digest(&payload);
        StoredLogRecord {
            digest,
            ..record(at as i64 - 1, Bytes::from(payload))
        }
    }

    fn header(cursor: &Cursor) -> Header {
        Header {
            prev: cursor.chain(),
            replay_from: cursor.replay_from().map(Pos),
        }
    }

    fn project(_: ChainedReplicaFrame) -> Result<Entry<()>> {
        Ok(Entry::Batch(Batch {
            t: Timestamp(42),
            ops: vec![],
            key: None,
            intake: None,
        }))
    }

    fn install(
        state: Folded<ReplayState>,
        fence: &TermFence,
        record: StoredLogRecord,
    ) -> (Folded<ReplayState>, TermFence) {
        let replay = KafkaReplayFrame::decode(&record).unwrap();
        let KafkaReplay::Advance {
            delivery, fence, ..
        } = replay.stage(state.cursor(), fence, project).unwrap()
        else {
            panic!("expected a new slot");
        };
        let (state, _) = step(state, &delivery).ok().unwrap();
        (state, fence)
    }

    #[test]
    fn admission_only_projects_catalog_publications_from_publication_frames() {
        use rtdb_format::PublishRecord;
        use rtdb_types::{TableRef, kernel::Publication};

        let state = Folded::start(Incarnation([1; 32]), ReplayState);
        let published = Publication {
            table: TableRef::new("public", "inventory"),
            base: Pos(0),
            inputs: vec![],
            tail: None,
            outputs: vec![],
            drop_markers_below: None,
            absorbs_erase: None, horizon: None,
        };
        let frame = ChainedReplicaFrame {
            header: header(state.cursor()),
            term: Term(1),
            sequence: TermSequence(1),
            body: ChainedBody::Publication(PublishRecord::new(&published, Vec::new()).unwrap()),
        };
        assert!(project_entry(frame.clone(), project).is_err());
        let (entry, resume) = project_entry(frame.clone(), |_| {
            Ok(Entry::<()>::Publish(published.clone()))
        })
        .unwrap();
        assert_eq!(entry, Entry::Publish(published.clone()));
        assert!(resume.is_none());
        assert!(
            project_entry(frame.clone(), |_| Ok(Entry::<()>::Publish(Publication {
                base: Pos(1),
                ..published.clone()
            })))
            .is_err()
        );

        let ordinary = ChainedReplicaFrame {
            body: ChainedBody::Replica(ReplicaBody::NoOp(Default::default())),
            ..frame
        };
        assert!(project_entry(ordinary, |_| Ok(Entry::<()>::Publish(published))).is_err());
    }

    #[test]
    fn admission_binds_a_database_control_to_its_stored_identity_and_source() {
        use rtdb_format::{
            envelope::chained::{ControlBatch, ControlOp},
            log::proto,
        };
        use rtdb_types::kernel::Coord;

        let state = Folded::start(Incarnation([1; 32]), ReplayState);
        let operation = ControlOp::Attach {
            database: proto::AttachDatabase {
                db_name: Some("inventory".into()),
                config: Some(Default::default()),
            },
            incarnation: Incarnation([8; 32]),
            log: "inventory-original".into(),
        };
        let outcome = proto::ResolvedTx {
            committed: Some(true),
            tx_id: Some(11),
            src_msg_id: Some(5),
            system_time_micros: Some(42),
            ..Default::default()
        };
        let control = ControlBatch::new(outcome, operation).unwrap();
        let original = control.history_op::<()>();
        let frame = ChainedReplicaFrame {
            header: header(state.cursor()),
            term: Term(2),
            sequence: TermSequence(1),
            body: ChainedBody::Control(control),
        };
        let projected = |time, operation| {
            Entry::Batch(Batch {
                t: time,
                ops: vec![operation],
                key: None,
                intake: None,
            })
        };
        let (entry, _) = project_entry(frame.clone(), |_| {
            Ok(projected(Timestamp(42), original.clone()))
        })
        .unwrap();
        let Entry::Batch(batch) = entry else {
            panic!("expected a batch");
        };
        assert_eq!(batch.ops, vec![original.clone()]);
        assert_eq!(
            batch.intake.unwrap().coord,
            Coord {
                t: Timestamp(0),
                ord: 5
            }
        );

        let substitute = Op::Attach {
            name: "inventory".into(),
            incarnation: Incarnation([9; 32]),
            log: "inventory-original".into(),
        };
        assert!(
            project_entry(frame.clone(), |_| Ok(projected(Timestamp(42), substitute))).is_err()
        );
        assert!(
            project_entry(frame.clone(), |_| Ok(projected(
                Timestamp(43),
                original.clone()
            )))
            .is_err()
        );
        let ordinary = ChainedReplicaFrame {
            body: ChainedBody::Replica(ReplicaBody::NoOp(Default::default())),
            ..frame
        };
        assert!(project_entry(ordinary, |_| Ok(projected(Timestamp(42), original))).is_err());
    }

    #[test]
    fn db_op_admission_requires_the_admitted_replica_position() {
        use rtdb_format::{
            envelope::chained::{ControlBatch, ControlOp},
            log::proto,
        };

        let state = Folded::start(Incarnation([1; 32]), ReplayState);
        let claim = entry_record(1, header(state.cursor()), 1, 0);
        let (state, fence) = install(state, &TermFence::default(), claim);
        let database = "inventory".to_owned();
        let replay = |outcome_position| {
            let control = ControlBatch::new(
                proto::ResolvedTx {
                    committed: Some(true),
                    tx_id: Some(outcome_position),
                    src_msg_id: Some(5),
                    system_time_micros: Some(42),
                    ..Default::default()
                },
                ControlOp::Detach(proto::DetachDatabase {
                    db_name: Some(database.clone()),
                }),
            )
            .unwrap();
            let frame = ChainedReplicaFrame {
                header: header(state.cursor()),
                term: Term(1),
                sequence: TermSequence(1),
                body: ChainedBody::Control(control),
            };
            let stored = record(1, Bytes::from(frame.encode().unwrap()));
            KafkaReplayFrame::decode(&stored).unwrap()
        };
        assert_eq!(
            replay(3)
                .stage::<()>(state.cursor(), &fence, |_| panic!(
                    "moved outcome was projected"
                ))
                .err()
                .unwrap()
                .code,
            "rtdb/journal-regressed",
        );
        assert!(matches!(
            replay(2).stage(state.cursor(), &fence, |_| Ok(Entry::Batch(Batch {
                t: Timestamp(42),
                ops: vec![Op::<()>::Detach { name: database }],
                key: None,
                intake: None,
            }))),
            Ok(KafkaReplay::Advance {
                delivery: Delivery::Admitted(_),
                ..
            }),
        ));
    }

    #[test]
    fn admission_refuses_a_projected_table_drop_with_different_tables_or_time() {
        use rtdb_format::envelope::chained::DropTableBatch;
        use rtdb_types::TableRef;

        let state = Folded::start(Incarnation([1; 32]), ReplayState);
        let drop = DropTableBatch::new(vec![TableRef::new("public", "x")], Timestamp(42)).unwrap();
        let frame = ChainedReplicaFrame {
            header: header(state.cursor()),
            term: Term(2),
            sequence: TermSequence(1),
            body: ChainedBody::DropTables(drop.clone()),
        };
        let operations = drop.history_ops::<()>();
        let project = |time, ops| {
            Entry::Batch(Batch {
                t: time,
                ops,
                key: None,
                intake: None,
            })
        };
        let (entry, _) = project_entry(frame.clone(), |_| {
            Ok(project(Timestamp(42), operations.clone()))
        })
        .unwrap();
        assert_eq!(entry, project(Timestamp(42), operations.clone()));
        assert!(project_entry(frame.clone(), |_| Ok(project(Timestamp(43), operations))).is_err());
        assert!(
            project_entry(frame, |_| Ok(project(
                Timestamp(42),
                vec![Op::DropTable {
                    table: TableRef::new("sales", "x")
                }]
            )))
            .is_err()
        );
    }

    #[test]
    fn admission_requires_the_removal_names_from_the_stored_frame() {
        use rtdb_types::kernel::{ObjectName, Removed};

        let state = Folded::start(Incarnation([1; 32]), ReplayState);
        let removed = Removed {
            names: vec![ObjectName {
                incarnation: Incarnation([1; 32]),
                seq: 4,
            }],
        };
        let frame = ChainedReplicaFrame {
            header: header(state.cursor()),
            term: Term(1),
            sequence: TermSequence(1),
            body: ChainedBody::Removed(removed.clone()),
        };
        let (entry, _) =
            project_entry(frame.clone(), |_| Ok(Entry::<()>::Removed(removed.clone()))).unwrap();
        assert_eq!(entry, Entry::Removed(removed.clone()));
        assert!(
            project_entry(frame.clone(), |_| Ok(Entry::<()>::Removed(Removed {
                names: vec![]
            })))
            .is_err()
        );
        assert!(project_entry(frame.clone(), project).is_err());
        let ordinary = ChainedReplicaFrame {
            body: ChainedBody::Replica(ReplicaBody::NoOp(Default::default())),
            ..frame
        };
        assert!(project_entry(ordinary, |_| Ok(Entry::<()>::Removed(removed))).is_err());
    }

    #[test]
    fn admission_stale_claim_and_barrier_keep_the_incumbent() {
        let mut state = Folded::start(Incarnation([1; 32]), ReplayState);
        let mut fence = TermFence::default();
        let first = entry_record(1, header(state.cursor()), 1, 0);
        (state, fence) = install(state, &fence, first);
        let tentative_basis = header(state.cursor());
        let incumbent_write = entry_record(2, tentative_basis, 1, 1);
        (state, fence) = install(state, &fence, incumbent_write);
        let chain = state.cursor().chain();
        let stale_claim = entry_record(3, tentative_basis, 2, 0);
        (state, fence) = install(state, &fence, stale_claim);
        let barrier = Barrier::new(Term(7), [2; 16]).unwrap().encode();
        (state, fence) = install(state, &fence, record(3, Bytes::copy_from_slice(&barrier)));
        assert_eq!(state.cursor().cut(), 4);
        assert_eq!(state.cursor().chain(), chain);
        assert_eq!(fence.highest_term(), Term(1));

        let new_claim = entry_record(5, header(state.cursor()), 2, 0);
        (state, fence) = install(state, &fence, new_claim);
        assert_eq!(fence.highest_term(), Term(2));
        let old_delivery = || entry_record(2, tentative_basis, 1, 1);
        assert!(matches!(
            KafkaReplayFrame::decode(&old_delivery()).unwrap().stage(
                state.cursor(),
                &fence,
                project
            ),
            Ok(KafkaReplay::Duplicate),
        ));
        let different_bytes = StoredLogRecord {
            digest: [0x34; 32],
            ..old_delivery()
        };
        let verdict = KafkaReplayFrame::decode(&different_bytes).unwrap().stage(
            state.cursor(),
            &fence,
            project,
        );
        assert_eq!(verdict.err().unwrap().code, "rtdb/journal-regressed");
    }

    #[test]
    fn admission_voids_a_higher_term_without_projecting_its_write() {
        let state = Folded::start(Incarnation([1; 32]), ReplayState);
        let fence = TermFence::default();
        let record = entry_record(1, header(state.cursor()), 4, 1);
        let replay = KafkaReplayFrame::decode(&record).unwrap();
        let KafkaReplay::Advance {
            delivery,
            fence: next_fence,
            ..
        } = replay
            .stage::<()>(state.cursor(), &fence, |_| {
                panic!("voided writes are never projected")
            })
            .unwrap()
        else {
            panic!("expected a new slot");
        };
        assert!(matches!(delivery, Delivery::Inert { at: Pos(1), .. }));
        assert_eq!(fence.highest_term(), Term(0));
        assert_eq!(next_fence.highest_term(), Term(4));
    }

    #[test]
    fn admission_requires_kafka_payload_to_match_its_generation_selector() {
        let cursor = Cursor::new(Incarnation([1; 32]));
        let mut delivery = entry_record(1, header(&cursor), 4, 0);
        let authenticated = |coordinate| {
            Some(AuthenticatedFrame {
                header: SealHeader {
                    stream: [2; 32],
                    coordinate,
                },
                generation: 1,
            })
        };
        delivery.authenticated = authenticated(SealCoordinate::Replica {
            term: 4,
            sequence: 0,
        });
        assert!(KafkaReplayFrame::decode(&delivery).is_ok());
        for coordinate in [
            SealCoordinate::Replica {
                term: 4,
                sequence: 1,
            },
            SealCoordinate::Replica {
                term: 5,
                sequence: 0,
            },
            SealCoordinate::Barrier {
                term: 4,
                nonce: [0x56; 16],
            },
            SealCoordinate::Source { admission: [0; 16] },
            SealCoordinate::Lineage,
        ] {
            delivery.authenticated = authenticated(coordinate);
            assert_eq!(
                KafkaReplayFrame::decode(&delivery).err().unwrap().code,
                "rtdb/journal-regressed",
            );
        }

        let nonce = [4; 16];
        let barrier = Barrier::new(Term(4), nonce).unwrap().encode();
        let mut delivery = record(1, Bytes::copy_from_slice(&barrier));
        delivery.authenticated = authenticated(SealCoordinate::Barrier { term: 4, nonce });
        assert!(KafkaReplayFrame::decode(&delivery).is_ok());
        delivery.authenticated = authenticated(SealCoordinate::Barrier {
            term: 4,
            nonce: [5; 16],
        });
        assert_eq!(
            KafkaReplayFrame::decode(&delivery).err().unwrap().code,
            "rtdb/journal-regressed",
        );
    }
}
