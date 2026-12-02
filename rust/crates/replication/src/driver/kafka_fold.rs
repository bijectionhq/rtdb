use rtdb_fold::{
    ack::may_acknowledge,
    history::{self, Folded, Machine, StepError, Stepped},
    kafka::{TermFence, TermPosition},
};
use rtdb_format::envelope::chained::ChainedReplicaFrame;
use rtdb_storage::log::{LogMetadata, StoredLogRecord};
use rtdb_types::{
    Anomaly, Result, Term,
    kernel::{Digest, Entry, Incarnation, Pos, Time},
};

use super::replay_frame::{KafkaReplay, KafkaReplayFrame, WriteStamp};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct KafkaReplayAnchor {
    pub raw: Pos,
    pub effective: Pos,
    pub term: Term,
    pub sequence: TermPosition,
}

pub(super) struct KafkaFold<M> {
    history: Folded<M>,
    fence: TermFence,
    effective: Pos,
}

pub(super) enum KafkaStepError<M: Machine> {
    Fault(Anomaly),
    Retry {
        state: KafkaFold<M>,
        cause: M::Retry,
    },
    Invalid(M::Invalid),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct DurableWrite {
    pub raw: Pos,
    pub stamp: WriteStamp,
    pub stored: Digest,
}

pub(super) struct AppliedDelivery {
    pub at: KafkaReplayAnchor,
    pub metadata: LogMetadata,
    pub stamp: Option<Time>,
    identity: Option<DurableWrite>,
}

impl AppliedDelivery {
    pub(super) fn confirm(&self, durable: DurableWrite) -> Option<Pos> {
        may_acknowledge(
            durable.raw.0,
            durable.raw.0,
            self.at.raw.0,
            self.identity == Some(durable),
        )
        .then_some(self.at.effective)
    }
}

impl<M: Machine> KafkaFold<M> {
    pub(super) fn start(incarnation: Incarnation, machine: M) -> Self {
        Self {
            history: Folded::start(incarnation, machine),
            fence: TermFence::default(),
            effective: Pos(0),
        }
    }

    pub(super) fn restore(history: Folded<M>, anchor: KafkaReplayAnchor) -> Result<Self> {
        if anchor.raw.0 != history.cursor().cut()
            || anchor.effective > anchor.raw
            || (anchor.raw.0 == 0 && anchor.term != Term(0))
            || (anchor.effective.0 > 0 && anchor.term == Term(0))
        {
            return Err(Anomaly::fault(
                "rtdb.replication/invalid-kafka-checkpoint",
                "Kafka replay state does not belong to the installed cut",
            ));
        }
        Ok(Self {
            history,
            fence: TermFence::from_boundary(anchor.term, anchor.sequence)?,
            effective: anchor.effective,
        })
    }

    pub(super) fn anchor(&self) -> KafkaReplayAnchor {
        KafkaReplayAnchor {
            raw: Pos(self.history.cursor().cut()),
            effective: self.effective,
            term: self.fence.highest_term(),
            sequence: self.fence.position(),
        }
    }

    pub(super) fn history(&self) -> &Folded<M> {
        &self.history
    }

    pub(super) fn apply(
        self,
        delivery: &StoredLogRecord,
        project: impl FnOnce(ChainedReplicaFrame) -> Result<Entry<M::Value>>,
    ) -> std::result::Result<(Self, Option<AppliedDelivery>), KafkaStepError<M>> {
        let frame = KafkaReplayFrame::decode(delivery).map_err(KafkaStepError::Fault)?;
        let metadata = frame.metadata;
        let identity = frame.write_stamp().map(|stamp| DurableWrite {
            raw: frame.at,
            stamp,
            stored: frame.stored,
        });
        let staged = frame
            .stage(self.history.cursor(), &self.fence, project)
            .map_err(KafkaStepError::Fault)?;
        let KafkaReplay::Advance { delivery, fence } = staged else {
            return Ok((self, None));
        };
        let stamp = match delivery.entry() {
            Some(Entry::Batch(batch)) => Some(batch.t_c()),
            _ => None,
        };
        let identity = identity.filter(|_| delivery.entry().is_some());
        let effective = if identity.is_some() {
            Pos(self.effective.0.checked_add(1).ok_or_else(|| {
                KafkaStepError::Fault(Anomaly::fault(
                    "rtdb.replication/effective-position-overflow",
                    "Kafka effective position exhausted",
                ))
            })?)
        } else {
            self.effective
        };
        match history::step(self.history, &delivery) {
            Ok((history, stepped)) => {
                let folded = Self {
                    history,
                    fence,
                    effective,
                };
                let applied = AppliedDelivery {
                    at: folded.anchor(),
                    metadata,
                    stamp: stamp.filter(|_| stepped == Stepped::AppliedBatch),
                    identity,
                };
                Ok((folded, Some(applied)))
            }
            Err(StepError::Retry { state, cause }) => Err(KafkaStepError::Retry {
                state: Self {
                    history: state,
                    ..self
                },
                cause,
            }),
            Err(StepError::Invalid(error)) => Err(KafkaStepError::Invalid(error)),
            Err(StepError::Gap { .. } | StepError::Regressed) => {
                Err(KafkaStepError::Fault(Anomaly::fault(
                    "rtdb/journal-regressed",
                    "Kafka delivery disagrees with the verified prefix",
                )))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{cell::Cell, rc::Rc};

    use bytes::Bytes;
    use rtdb_format::envelope::{ReplicaBody, barrier::Barrier, chained::ChainedBody};
    use rtdb_storage::log::{LogOffset, LogRecord, stored_frame_digest};
    use rtdb_types::{
        TermSequence, Timestamp,
        kernel::{Batch, Header},
    };

    use super::*;

    struct AppliedCounter {
        count: usize,
        available: Rc<Cell<bool>>,
    }

    impl Machine for AppliedCounter {
        type Value = ();
        type Prepared = ();
        type Retry = ();
        type Invalid = ();

        fn prepare(&self, _: &Batch<()>) -> std::result::Result<(), ()> {
            self.available.get().then_some(()).ok_or(())
        }

        fn apply(mut self, _: Pos, _: ()) -> std::result::Result<Self, ()> {
            self.count += 1;
            Ok(self)
        }
    }

    fn stored(offset: i64, payload: impl Into<Bytes>) -> StoredLogRecord {
        let payload = payload.into();
        let digest = stored_frame_digest(&payload);
        let metadata = LogMetadata {
            offset: LogOffset(offset),
            timestamp: Timestamp(55),
        };
        StoredLogRecord {
            record: LogRecord::new(metadata, payload),
            digest,
        }
    }

    fn record(
        fold: &KafkaFold<AppliedCounter>,
        offset: i64,
        sequence: i64,
        body: ChainedBody,
    ) -> StoredLogRecord {
        let cursor = fold.history().cursor();
        let payload = ChainedReplicaFrame {
            header: Header {
                prev: cursor.chain(),
                replay_from: cursor.replay_from().map(Pos),
            },
            term: Term(1),
            sequence: TermSequence(sequence),
            body,
        }
        .encode()
        .unwrap();
        stored(offset, payload)
    }

    fn project(_: ChainedReplicaFrame) -> Result<Entry<()>> {
        Ok(Entry::Batch(Batch {
            t: Timestamp(42),
            ops: vec![],
            key: None,
            intake: None,
        }))
    }

    fn start() -> KafkaFold<AppliedCounter> {
        let fold = KafkaFold::start(
            Incarnation([1; 32]),
            AppliedCounter {
                count: 0,
                available: Rc::new(Cell::new(true)),
            },
        );
        let claim = record(&fold, 0, 0, ChainedBody::Claim([2; 16]));
        fold.apply(&claim, project).ok().unwrap().0
    }

    #[test]
    fn admission_acknowledgement_confirms_only_the_own_installed_frame() {
        let fold = KafkaFold::start(
            Incarnation([1; 32]),
            AppliedCounter {
                count: 0,
                available: Rc::new(Cell::new(true)),
            },
        );
        let nonce = [2; 16];
        let claim = record(&fold, 0, 0, ChainedBody::Claim(nonce));
        let own = DurableWrite {
            raw: Pos(1),
            stamp: WriteStamp::Claim {
                term: Term(1),
                nonce,
            },
            stored: claim.digest,
        };
        let (_, delivery) = fold
            .apply(&claim, |_| {
                panic!("a claim is projected from the wire identity")
            })
            .ok()
            .unwrap();
        let delivery = delivery.unwrap();
        assert_eq!(delivery.confirm(own), Some(Pos(1)));
        assert_eq!(delivery.confirm(DurableWrite { raw: Pos(2), ..own }), None);
        assert_eq!(
            delivery.confirm(DurableWrite {
                stored: [9; 32],
                ..own
            }),
            None
        );
        assert_eq!(
            delivery.confirm(DurableWrite {
                stamp: WriteStamp::Claim {
                    term: Term(1),
                    nonce: [8; 16]
                },
                ..own
            }),
            None
        );
    }

    #[test]
    fn admission_exact_claim_requests_ledger_install_before_serving() {
        use super::super::writer_session::KafkaWriter;
        use rtdb_tenure::{
            port::{Epoch, Guard, Plan},
            session::Effect,
        };

        let fold = KafkaFold::start(
            Incarnation([1; 32]),
            AppliedCounter {
                count: 0,
                available: Rc::new(Cell::new(true)),
            },
        );
        let writer = KafkaWriter::<()>::follower(fold.anchor(), None);
        let (writer, effects) = writer.plan(Plan::Claim {
            guard: Guard::None,
            expect: None,
        });
        assert_eq!(
            effects,
            [Effect::Claim {
                epoch: Epoch(1),
                guard: Guard::None
            }]
        );
        let nonce = [2; 16];
        let claim = record(&fold, 0, 0, ChainedBody::Claim(nonce));
        let own = DurableWrite {
            raw: Pos(1),
            stamp: WriteStamp::Claim {
                term: Term(1),
                nonce,
            },
            stored: claim.digest,
        };
        let (fold, applied) = fold.apply(&claim, project).ok().unwrap();
        let applied = applied.unwrap();
        let (writer, effects) = writer.confirm_claim(
            &applied,
            DurableWrite {
                stored: [9; 32],
                ..own
            },
        );
        assert!(effects.is_empty());
        let (writer, effects) = writer.confirm_claim(&applied, own);
        assert_eq!(effects, [Effect::LedgerInstall { epoch: Epoch(1) }]);
        assert_eq!(writer.installed_writer(fold.anchor()), None);
    }

    #[test]
    fn fold_kafka_barrier_preserves_the_dense_effective_position() {
        let fold = start();
        let barrier = Barrier::new(Term(7), [3; 16]).unwrap().encode();
        let (fold, applied) = fold
            .apply(&stored(1, Bytes::copy_from_slice(&barrier)), |_| {
                panic!("a barrier stays outside the history")
            })
            .ok()
            .unwrap();
        let applied = applied.unwrap();
        assert_eq!((applied.at.raw, applied.at.effective), (Pos(2), Pos(1)));
        assert_eq!(applied.at.term, Term(1));
        assert_eq!(applied.stamp, None);

        let body = ChainedBody::Replica(ReplicaBody::NoOp(Default::default()));
        let write = record(&fold, 2, 1, body);
        let (fold, applied) = fold.apply(&write, project).ok().unwrap();
        let applied = applied.unwrap();
        assert_eq!((applied.at.raw, applied.at.effective), (Pos(3), Pos(2)));
        assert_eq!(applied.metadata.offset, LogOffset(2));
        assert_eq!(applied.stamp, Some(Timestamp(42)));
        assert_eq!(fold.history().machine().count, 1);
        let anchor = fold.anchor();
        let (fold, applied) = fold
            .apply(&write, |_| panic!("duplicates stay inert"))
            .ok()
            .unwrap();
        assert!(applied.is_none());
        assert_eq!(fold.anchor(), anchor);
    }

    #[test]
    fn fold_kafka_retry_keeps_the_installed_fence_and_both_positions() {
        let fold = start();
        let anchor = fold.anchor();
        let body = ChainedBody::Replica(ReplicaBody::NoOp(Default::default()));
        let write = record(&fold, 1, 1, body);
        let available = Rc::clone(&fold.history().machine().available);
        available.set(false);
        let Err(KafkaStepError::Retry { state, cause: () }) = fold.apply(&write, project) else {
            panic!("expected a retry from the unchanged prefix");
        };
        assert_eq!(state.anchor(), anchor);
        available.set(true);
        let (installed, _) = state.apply(&write, project).ok().unwrap();
        let mut bad = installed.anchor();
        bad.raw = Pos(3);
        let refusal = KafkaFold::restore(installed.history, bad).err().unwrap();
        assert_eq!(refusal.code, "rtdb.replication/invalid-kafka-checkpoint");
    }
}
