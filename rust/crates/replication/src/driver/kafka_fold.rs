use rtdb_fold::{
    ack::may_acknowledge,
    cursor::Cursor,
    history::{self, Folded, Machine, StepError, Stepped},
    install::VerifiedCut,
    kafka::{TermFence, TermPosition},
};
use rtdb_format::envelope::{chained::ChainedReplicaFrame, intake::ExternalResume};
use rtdb_storage::log::{LogMetadata, StoredLogRecord};
use rtdb_types::{
    Anomaly, Result, Term, TermSequence,
    kernel::{Digest, Entry, Incarnation, Pos, Time},
};

use super::{
    external_checkpoint::ExternalResumes,
    fork::{ExpectedFork, ForkInstallError},
    replay_frame::{KafkaReplay, KafkaReplayFrame, WriteStamp},
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub(super) enum KafkaOrigin {
    Standalone = 1,
    SharingFork = 2,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct KafkaReplayAnchor {
    incarnation: Incarnation,
    pub raw: Pos,
    pub effective: Pos,
    pub term: Term,
    pub sequence: TermPosition,
    pub origin: KafkaOrigin,
}

const REPLAY_ANCHOR_LEN: usize = 1 + 32 + 4 * size_of::<u64>();

impl KafkaReplayAnchor {
    pub(super) fn capture(
        cursor: &Cursor,
        fence: &TermFence,
        effective: Pos,
        origin: KafkaOrigin,
    ) -> Self {
        Self {
            incarnation: cursor.incarnation(),
            raw: Pos(cursor.cut()),
            effective,
            term: fence.highest_term(),
            sequence: fence.position(),
            origin,
        }
    }

    pub(super) fn reopen(self, cursor: &Cursor) -> Result<TermFence> {
        if self.incarnation != cursor.incarnation() || self.raw.0 != cursor.cut() {
            return Err(invalid_anchor());
        }
        self.fence()
    }

    fn fence(self) -> Result<TermFence> {
        let lineage = u64::from(self.origin == KafkaOrigin::SharingFork);
        if self.effective > self.raw
            || (self.raw.0 == 0 && self.term != Term(0))
            || self.effective.0 < lineage
            || (self.term == Term(0) && self.effective.0 != lineage)
        {
            return Err(invalid_anchor());
        }
        TermFence::from_boundary(self.term, self.sequence).map_err(|_| invalid_anchor())
    }

    pub(super) fn incarnation(self) -> Incarnation {
        self.incarnation
    }

    pub(super) fn encode(self) -> [u8; REPLAY_ANCHOR_LEN] {
        let mut bytes = [0; REPLAY_ANCHOR_LEN];
        let next = match self.sequence {
            TermPosition::Expecting(sequence) => sequence.0,
            TermPosition::Voided => 0,
        };
        bytes[0] = self.origin as u8;
        bytes[1..33].copy_from_slice(&self.incarnation.0);
        bytes[33..41].copy_from_slice(&self.raw.0.to_be_bytes());
        bytes[41..49].copy_from_slice(&self.effective.0.to_be_bytes());
        bytes[49..57].copy_from_slice(&self.term.0.to_be_bytes());
        bytes[57..].copy_from_slice(&next.to_be_bytes());
        bytes
    }

    pub(super) fn decode(bytes: &[u8]) -> Result<Self> {
        let bytes: &[u8; REPLAY_ANCHOR_LEN] = bytes.try_into().map_err(|_| invalid_anchor())?;
        let origin = match bytes[0] {
            1 => KafkaOrigin::Standalone,
            2 => KafkaOrigin::SharingFork,
            _ => return Err(invalid_anchor()),
        };
        let next = i64::from_be_bytes(bytes[57..].try_into().expect("sequence width"));
        let sequence = match next {
            0 => TermPosition::Voided,
            1.. => TermPosition::Expecting(TermSequence(next)),
            _ => return Err(invalid_anchor()),
        };
        let anchor = Self {
            incarnation: Incarnation(bytes[1..33].try_into().expect("incarnation width")),
            raw: Pos(u64::from_be_bytes(
                bytes[33..41].try_into().expect("raw position width"),
            )),
            effective: Pos(u64::from_be_bytes(
                bytes[41..49].try_into().expect("effective position width"),
            )),
            term: Term(i64::from_be_bytes(
                bytes[49..57].try_into().expect("term width"),
            )),
            sequence,
            origin,
        };
        anchor.fence()?;
        Ok(anchor)
    }
}

fn invalid_anchor() -> Anomaly {
    Anomaly::fault(
        "rtdb.replication/invalid-kafka-checkpoint",
        "Kafka replay state does not belong to the installed cut",
    )
}

pub(super) struct KafkaFold<M> {
    history: Folded<M>,
    external_resumes: ExternalResumes,
    fence: TermFence,
    effective: Pos,
    origin: KafkaOrigin,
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
            external_resumes: ExternalResumes::default(),
            fence: TermFence::default(),
            effective: Pos(0),
            origin: KafkaOrigin::Standalone,
        }
    }

    pub(super) fn start_fork(
        expected: &ExpectedFork,
        parent: VerifiedCut<M>,
        first: &StoredLogRecord,
    ) -> std::result::Result<Self, ForkInstallError<M>>
    where
        M: Clone,
    {
        let history = expected.install_child(parent, first)?;
        Ok(Self {
            history,
            external_resumes: ExternalResumes::default(),
            fence: TermFence::default(),
            effective: Pos(1),
            origin: KafkaOrigin::SharingFork,
        })
    }

    pub(super) fn restore(
        history: Folded<M>,
        anchor: KafkaReplayAnchor,
        external_resumes: ExternalResumes,
    ) -> Result<Self> {
        let fence = anchor.reopen(history.cursor())?;
        external_resumes.require_watermarks(history.intake())?;
        Ok(Self {
            history,
            external_resumes,
            fence,
            effective: anchor.effective,
            origin: anchor.origin,
        })
    }

    pub(super) fn anchor(&self) -> KafkaReplayAnchor {
        KafkaReplayAnchor::capture(
            self.history.cursor(),
            &self.fence,
            self.effective,
            self.origin,
        )
    }

    pub(super) fn history(&self) -> &Folded<M> {
        &self.history
    }

    pub(super) fn external_resume(&self, source: &str) -> Option<&ExternalResume> {
        self.external_resumes.get(source)
    }

    pub(super) fn external_checkpoint(&self) -> Result<Vec<u8>> {
        self.external_resumes.checkpoint(self.history.intake())
    }

    pub(super) fn apply(
        mut self,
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
        let KafkaReplay::Advance {
            delivery,
            fence,
            resume,
        } = staged
        else {
            return Ok((self, None));
        };
        let stamp = match delivery.entry() {
            Some(Entry::Batch(batch)) => Some(batch.t_c()),
            _ => None,
        };
        let identity = identity.filter(|_| delivery.entry().is_some());
        let effective =
            next_effective(self.effective, identity.is_some()).map_err(KafkaStepError::Fault)?;
        match history::step(self.history, &delivery) {
            Ok((history, stepped)) => {
                if stepped == Stepped::AppliedBatch
                    && let Some(resume) = resume
                {
                    self.external_resumes.observe(resume);
                }
                let folded = Self {
                    history,
                    external_resumes: self.external_resumes,
                    fence,
                    effective,
                    origin: self.origin,
                };
                let applied = AppliedDelivery {
                    at: folded.anchor(),
                    metadata,
                    stamp: stamp.filter(|_| stepped == Stepped::AppliedBatch),
                    identity: identity.filter(|_| {
                        matches!(stepped, Stepped::AppliedBatch | Stepped::AppliedControl)
                    }),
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

pub(super) fn next_effective(position: Pos, admitted: bool) -> Result<Pos> {
    if admitted {
        position.0.checked_add(1).map(Pos).ok_or_else(|| {
            Anomaly::fault(
                "rtdb.replication/effective-position-overflow",
                "Kafka effective position exhausted",
            )
        })
    } else {
        Ok(position)
    }
}

#[cfg(test)]
mod tests {
    use std::{cell::Cell, rc::Rc};

    use bytes::Bytes;
    use rtdb_format::envelope::{ReplicaBody, barrier::Barrier, chained::ChainedBody};
    use rtdb_storage::log::{LogOffset, LogRecord, stored_frame_digest};
    use rtdb_types::{
        Timestamp,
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
            authenticated: None,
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
            port::{Epoch, Plan},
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
        let (writer, effects) = writer.plan(Plan::Claim);
        assert_eq!(
            effects,
            [Effect::Claim { epoch: Epoch(1) }]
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

    #[tokio::test]
    async fn admission_ledger_cas_serves_only_while_the_installed_claim_is_current() {
        use super::super::writer_session::{EpochInstall, KafkaWriter, install_ledger_epoch};
        use rtdb_storage::{
            reclaim::ledger::{Ledger, ReclamationLedger},
            sealing::cipher::Cipher,
        };
        use rtdb_tenure::{
            port::{Epoch, Plan},
            session::Effect,
        };
        use std::sync::Arc;

        let requested = Epoch(2);
        let pending_install = || {
            let fold = start();
            let writer = KafkaWriter::<()>::follower(fold.anchor(), None);
            let (writer, effects) = writer.plan(Plan::Claim);
            assert_eq!(
                effects,
                [Effect::Claim { epoch: requested }]
            );
            let cursor = fold.history().cursor();
            let nonce = [2; 16];
            let payload = ChainedReplicaFrame {
                header: Header {
                    prev: cursor.chain(),
                    replay_from: cursor.replay_from().map(Pos),
                },
                term: Term(2),
                sequence: TermSequence(0),
                body: ChainedBody::Claim(nonce),
            }
            .encode()
            .unwrap();
            let claim = stored(1, payload);
            let durable = DurableWrite {
                raw: Pos(2),
                stamp: WriteStamp::Claim {
                    term: Term(2),
                    nonce,
                },
                stored: claim.digest,
            };
            let (fold, applied) = fold.apply(&claim, project).ok().unwrap();
            let (writer, effects) = writer.confirm_claim(&applied.unwrap(), durable);
            assert_eq!(effects, [Effect::LedgerInstall { epoch: requested }]);
            (writer, fold.anchor())
        };

        let (writer, anchor) = pending_install();
        let open_ledger = |incarnation| {
            ReclamationLedger::new(
                Ledger::memory(),
                incarnation,
                Arc::new(Cipher::new(&[2; 32]).unwrap()),
            )
        };
        let mut other_incarnation = anchor.incarnation();
        other_incarnation.0[0] ^= 0x80;
        let foreign = open_ledger(other_incarnation);
        foreign.initialize(1, Bytes::new()).await.unwrap();
        assert!(matches!(
            install_ledger_epoch(&foreign, anchor.incarnation(), requested).await,
            EpochInstall::Refused { current: None, .. },
        ));
        assert_eq!(foreign.read().await.unwrap().state().epoch(), Some(1));

        let ledger = open_ledger(anchor.incarnation());
        ledger.initialize(1, Bytes::new()).await.unwrap();
        let outcome = install_ledger_epoch(&ledger, anchor.incarnation(), requested).await;
        assert_eq!(writer.installed_writer(anchor), None);
        let (writer, effects, authority) = writer.finish_ledger_install(outcome, anchor);
        assert_eq!(authority.unwrap().epoch(), requested.0);
        assert!(matches!(
            effects.as_slice(),
            [Effect::Serve { cover: Pos(2), .. }]
        ));
        assert_eq!(writer.installed_writer(anchor), Some(requested));

        for displaced in [
            KafkaReplayAnchor {
                term: Term(3),
                ..anchor
            },
            KafkaReplayAnchor {
                sequence: TermPosition::Voided,
                ..anchor
            },
        ] {
            let (writer, _) = pending_install();
            let outcome = install_ledger_epoch(&ledger, anchor.incarnation(), requested).await;
            let (writer, effects, authority) = writer.finish_ledger_install(outcome, displaced);
            assert!(authority.is_none());
            assert_eq!(effects, [Effect::Demote]);
            assert_eq!(writer.installed_writer(displaced), None);
        }

        ledger.install(3).await.unwrap();
        let (writer, _) = pending_install();
        let outcome = install_ledger_epoch(&ledger, anchor.incarnation(), requested).await;
        assert!(matches!(
            &outcome,
            EpochInstall::Refused {
                current: Some(Epoch(3)),
                ..
            }
        ));
        let (writer, effects, authority) = writer.finish_ledger_install(outcome, anchor);
        assert!(authority.is_none());
        assert_eq!(effects, [Effect::Demote]);
        assert_eq!(writer.installed_writer(anchor), None);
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
    fn intake_resume_applies_an_external_coordinate_only_once() {
        use rtdb_types::kernel::{Coord, Src};

        let fold = start();
        let source = Src::External("pg-slot".into());
        let coordinate = Coord {
            t: Timestamp(i64::MIN + 50),
            ord: u64::MAX,
        };
        let original = record(&fold, 1, 1, external(Pos(2), coordinate, vec![1, 2, 3]));
        let (fold, applied) = fold.apply(&original, project).ok().unwrap();
        assert_eq!(applied.unwrap().stamp, Some(Timestamp(42)));
        assert_eq!(fold.history().intake().hw(&source), Some(&coordinate));

        let retry = record(&fold, 2, 2, external(Pos(3), coordinate, vec![4]));
        let retry_write = DurableWrite {
            raw: Pos(3),
            stamp: WriteStamp::Sequenced {
                term: Term(1),
                sequence: TermSequence(2),
            },
            stored: retry.digest,
        };
        let (fold, retried) = fold.apply(&retry, project).ok().unwrap();
        let retried = retried.unwrap();
        assert_eq!(retried.stamp, None);
        assert_eq!(retried.confirm(retry_write), None);
        assert_eq!(retried.at.effective, Pos(3));
        assert_eq!(fold.history().machine().count, 1);
        assert_eq!(fold.history().intake().hw(&source), Some(&coordinate));
        assert_eq!(fold.external_resume("pg-slot").unwrap().token(), &[1, 2, 3]);
    }

    #[test]
    fn intake_external_outcome_requires_the_admitted_position_and_stored_time() {
        let coordinate = rtdb_types::kernel::Coord {
            t: Timestamp(10),
            ord: 8,
        };
        let base = start();
        let wrong_position = record(&base, 1, 1, external(Pos(3), coordinate, vec![1]));
        assert!(
            base.apply(&wrong_position, |_| panic!(
                "a wrong position precedes projection"
            ))
            .is_err()
        );

        let base = start();
        let correct = record(&base, 1, 1, external(Pos(2), coordinate, vec![1]));
        let changed_time = |_| {
            Ok(Entry::Batch(Batch {
                t: Timestamp(43),
                ops: vec![],
                key: None,
                intake: None,
            }))
        };
        assert!(base.apply(&correct, changed_time).is_err());
    }

    fn external(at: Pos, coordinate: rtdb_types::kernel::Coord, token: Vec<u8>) -> ChainedBody {
        use rtdb_format::{envelope::intake::ExternalBatch, log::proto};

        ChainedBody::External(
            ExternalBatch::new(
                "pg-slot".into(),
                coordinate,
                proto::ResolvedTx {
                    tx_id: Some(i64::try_from(at.0).unwrap()),
                    system_time_micros: Some(42),
                    committed: Some(true),
                    src_msg_id: Some(-1),
                    external_source_token: Some(token),
                    ..Default::default()
                },
            )
            .unwrap(),
        )
    }

    const BASE_IMAGE_ROOT: [u8; 32] = [4; 32];

    fn open_restart(
        base: &KafkaFold<AppliedCounter>,
        head: u64,
        root_publication: rtdb_types::kernel::RootPublish,
        anchor: KafkaReplayAnchor,
        external_checkpoint: &[u8],
    ) -> std::result::Result<
        super::super::recovery::KafkaRestart<AppliedCounter>,
        super::super::recovery::RecoveryError<AppliedCounter>,
    > {
        use super::super::recovery::KafkaRestart;
        use rtdb_fold::{
            codec::Decoded,
            install::{Evidence, EvidenceKind, capture},
        };

        let cursor = base.history().cursor();
        let image = Decoded {
            capture: capture(cursor).into_anchor(),
            machine: AppliedCounter {
                count: base.history().machine().count,
                available: Rc::new(Cell::new(true)),
            },
            intake: base.history().intake().clone(),
            version: root_publication.codec,
            root: BASE_IMAGE_ROOT,
            fold: root_publication.fold,
            tables: vec![],
        };
        let publish_at = Pos(root_publication.through.0.checked_add(1).unwrap());
        let evidence = Evidence {
            kind: EvidenceKind::Restart,
            incarnation: cursor.incarnation(),
            floor: publish_at.0,
            head,
        };
        KafkaRestart::open(
            evidence,
            publish_at,
            root_publication,
            1,
            image,
            anchor,
            external_checkpoint,
        )
    }

    fn restart_from(
        base: &KafkaFold<AppliedCounter>,
        head: u64,
        root_publication: rtdb_types::kernel::RootPublish,
    ) -> super::super::recovery::KafkaRestart<AppliedCounter> {
        open_restart(base, head, root_publication, base.anchor(), &[])
            .ok()
            .unwrap()
    }

    fn root_publication(base: &KafkaFold<AppliedCounter>) -> rtdb_types::kernel::RootPublish {
        let checkpoint = base.external_checkpoint().unwrap();
        rtdb_types::kernel::RootPublish {
            through: base.anchor().raw,
            chain: base.history().cursor().chain(),
            root: super::super::recovery::kafka_image_root(
                BASE_IMAGE_ROOT,
                base.anchor(),
                &checkpoint,
            ),
            codec: 1,
            fold: [5; 32],
            t_through: Timestamp(0),
        }
    }

    #[test]
    fn recovery_kafka_installs_the_exact_suffix_through_an_inert_barrier() {
        let base = start();
        let root_publication = root_publication(&base);
        let mut restart = restart_from(&base, 4, root_publication.clone());
        let memory = rtdb_columnar::MemoryBudget::new(1 << 20);
        let root_publish = record(&base, 1, 1, ChainedBody::RootPublish(root_publication));
        restart.push(&root_publish, &memory, project).ok().unwrap();
        let (live, _) = base.apply(&root_publish, project).ok().unwrap();
        let write = record(
            &live,
            2,
            2,
            ChainedBody::Replica(ReplicaBody::NoOp(Default::default())),
        );
        restart.push(&write, &memory, project).ok().unwrap();
        let (live, _) = live.apply(&write, project).ok().unwrap();
        let barrier = Barrier::new(Term(7), [3; 16]).unwrap().encode();
        let barrier = stored(3, Bytes::copy_from_slice(&barrier));
        restart.push(&barrier, &memory, project).ok().unwrap();
        let (live, _) = live.apply(&barrier, project).ok().unwrap();

        let installed = restart.install().ok().unwrap();
        assert_eq!(installed.history().cursor(), live.history().cursor());
        assert_eq!(installed.history().machine().count, 1);
        assert_eq!(installed.anchor(), live.anchor());
        assert_eq!(
            (installed.anchor().raw, installed.anchor().effective),
            (Pos(4), Pos(3))
        );
    }

    #[tokio::test]
    async fn recovery_native_trace_certifies_acknowledgement_and_the_retained_suffix_after_trim() {
        use std::time::Duration;

        use rtdb_columnar::MemoryBudget;
        use rtdb_fold::{
            install::Refusal,
            ready::{Readiness, readiness},
        };
        use rtdb_storage::{
            log::{LogReplayTail, MemoryLog, SharedLog},
            object_store::ReadReservation,
        };
        use serde_json::json;

        use super::super::recovery::RecoveryError;

        async fn read(
            tail: &mut dyn LogReplayTail,
            memory: &std::sync::Arc<MemoryBudget>,
        ) -> StoredLogRecord {
            let head = tail.poll_head(Duration::ZERO).await.unwrap().unwrap();
            let allocation = memory.reserve(head.allocation_bound).unwrap();
            tail.read_stored_head(
                head,
                ReadReservation::new(head.allocation_bound, allocation),
            )
            .await
            .unwrap()
        }

        let log = MemoryLog::new(1 << 20);
        let memory = MemoryBudget::new(1 << 20);
        let mut tail = log.read_after(LogOffset(-1)).await.unwrap();
        let empty = KafkaFold::start(
            Incarnation([1; 32]),
            AppliedCounter {
                count: 0,
                available: Rc::new(Cell::new(true)),
            },
        );
        let mut events = Vec::new();
        let claim = record(&empty, 0, 0, ChainedBody::Claim([2; 16]));
        let receipt = log
            .append_stored(claim.record.payload, Timestamp(20))
            .await
            .unwrap();
        let claimed = Pos::from_zero_based_offset(receipt.metadata.offset.0)
            .unwrap()
            .0;
        events.push(json!({"append": {"atPosition": claimed}}));
        let (claimed_fold, claim) = empty
            .apply(&read(tail.as_mut(), &memory).await, project)
            .ok()
            .unwrap();
        let cut = claim.unwrap().at.raw.0;
        assert_eq!(cut, claimed);
        events.push(json!({"apply": {"atPosition": cut}}));

        let batch = record(
            &claimed_fold,
            1,
            1,
            ChainedBody::Replica(ReplicaBody::NoOp(Default::default())),
        );
        let receipt = log
            .append_stored(batch.record.payload, Timestamp(21))
            .await
            .unwrap();
        let raw = Pos::from_zero_based_offset(receipt.metadata.offset.0).unwrap();
        let head = Pos::from_zero_based_offset(SharedLog::latest(&log).unwrap().0)
            .unwrap()
            .0;
        events.push(json!({"append": {"atPosition": raw.0}}));
        assert_eq!(
            readiness(cut, head, true, Some(raw.0), raw.0, true),
            Readiness::Replaying { cut, target: raw.0 }
        );
        events.push(
            json!({"ready": {"reported": "replaying", "head": head, "target": raw.0,
            "linearizable": true, "writer": true, "sealedMine": raw.0}}),
        );
        let exact = DurableWrite {
            raw,
            stamp: WriteStamp::Sequenced {
                term: Term(1),
                sequence: TermSequence(1),
            },
            stored: receipt.digest,
        };
        let (base, applied) = claimed_fold
            .apply(&read(tail.as_mut(), &memory).await, project)
            .ok()
            .unwrap();
        let applied = applied.unwrap();
        assert_eq!(applied.confirm(exact), Some(raw));
        events.push(json!({"apply": {"atPosition": applied.at.raw.0}}));
        events
            .push(json!({"ack": {"atPosition": raw.0, "durable": raw.0, "readbackMatches": true}}));

        let root_publish = root_publication(&base);
        assert!(matches!(
            open_restart(&base, head, root_publish.clone(), base.anchor(), &[]),
            Err(RecoveryError::Refused(Refusal::Unpublished))
        ));
        let frame = record(&base, 2, 2, ChainedBody::RootPublish(root_publish.clone()));
        let receipt = log
            .append_stored(frame.record.payload, Timestamp(22))
            .await
            .unwrap();
        let publish_at = Pos::from_zero_based_offset(receipt.metadata.offset.0)
            .unwrap()
            .0;
        events
            .push(json!({"announce": {"atPosition": publish_at, "through": root_publish.through.0}}));
        log.truncate_before(receipt.metadata.offset).unwrap();
        assert!(matches!(
            log.read_after(LogOffset(-1)).await,
            Err(rtdb_storage::Error::UnavailableLogRange {
                requested: 0,
                first_retained,
            }) if first_retained == receipt.metadata.offset.0
        ));
        let floor = Pos::from_zero_based_offset(log.first_retained().0)
            .unwrap()
            .0;
        events.push(json!({"trim": {"newFloor": floor}}));

        let head = Pos::from_zero_based_offset(SharedLog::latest(&log).unwrap().0)
            .unwrap()
            .0;
        let mut restart = restart_from(&base, head, root_publish);
        let (live, applied) = base
            .apply(&read(tail.as_mut(), &memory).await, project)
            .ok()
            .unwrap();
        events.push(json!({"apply": {"atPosition": applied.unwrap().at.raw.0}}));
        let mut suffix = log
            .read_after(LogOffset(receipt.metadata.offset.0 - 1))
            .await
            .unwrap();
        restart
            .push(&read(suffix.as_mut(), &memory).await, &memory, project)
            .ok()
            .unwrap();
        let reopened = restart.install().ok().unwrap();
        assert_eq!(live.anchor(), reopened.anchor());
        assert_eq!(
            live.history().machine().count,
            reopened.history().machine().count
        );
        let installed = reopened.anchor().raw.0;
        events.push(json!({"install": {"announceAt": publish_at, "target": installed}}));
        assert_eq!(
            readiness(installed, head, true, None, floor, false),
            Readiness::Fresh(head)
        );
        events.push(
            json!({"ready": {"reported": "fresh", "head": head, "target": floor,
            "linearizable": true, "writer": false, "sealedMine": null}}),
        );

        if let Some(path) = std::env::var_os("RTDB_NATIVE_RECOVERY_TRACE") {
            use std::io::Write;
            let mut file = std::fs::File::create(path).unwrap();
            for event in events {
                writeln!(file, "{event}").unwrap();
            }
        }
    }

    #[test]
    fn recovery_kafka_certifies_external_resume_and_preserves_the_first_token_at_each_coordinate() {
        use super::super::recovery::{RecoveryError, kafka_image_root};
        use rtdb_fold::install::Refusal;
        use rtdb_types::kernel::Coord;

        let fresh = start();
        let first = Coord {
            t: Timestamp(10),
            ord: u64::MAX,
        };
        let next = Coord {
            t: Timestamp(11),
            ord: 0,
        };
        let applied = record(&fresh, 1, 1, external(Pos(2), first, vec![1]));
        let (base, _) = fresh.apply(&applied, project).ok().unwrap();
        let bytes = base.external_checkpoint().unwrap();
        let root_published = root_publication(&base);
        let mut substituted = bytes.clone();
        *substituted.last_mut().unwrap() ^= 1;
        assert!(matches!(
            open_restart(&base, 5, root_published.clone(), base.anchor(), &substituted),
            Err(RecoveryError::Refused(Refusal::RootMismatch))
        ));
        let missing = rtdb_types::kernel::RootPublish {
            root: kafka_image_root(BASE_IMAGE_ROOT, base.anchor(), &[]),
            ..root_published.clone()
        };
        let Err(RecoveryError::Fault(mismatch)) =
            open_restart(&base, 5, missing, base.anchor(), &[])
        else {
            panic!("expected a checkpoint without external resume evidence to be refused");
        };
        assert_eq!(mismatch.code, "rtdb.replication/external-resume-mismatch");

        let mut restart = open_restart(&base, 5, root_published.clone(), base.anchor(), &bytes)
            .ok()
            .unwrap();
        let memory = rtdb_columnar::MemoryBudget::new(1 << 20);
        let root_publish = record(&base, 2, 2, ChainedBody::RootPublish(root_published));
        restart.push(&root_publish, &memory, project).ok().unwrap();
        let (live, _) = base.apply(&root_publish, project).ok().unwrap();
        let apply = record(&live, 3, 3, external(Pos(4), next, vec![2]));
        restart.push(&apply, &memory, project).ok().unwrap();
        let (live, _) = live.apply(&apply, project).ok().unwrap();
        let retry = record(&live, 4, 4, external(Pos(5), next, vec![3]));
        restart.push(&retry, &memory, project).ok().unwrap();
        let (live, _) = live.apply(&retry, project).ok().unwrap();

        let installed = restart.install().ok().unwrap();
        assert_eq!(installed.history().machine().count, 2);
        assert_eq!(installed.anchor(), live.anchor());
        let resume = installed.external_resume("pg-slot").unwrap();
        assert_eq!(
            (resume.coordinate(), resume.token()),
            (next, [2].as_slice())
        );
        assert_eq!(
            installed.external_checkpoint().unwrap(),
            live.external_checkpoint().unwrap()
        );
    }

    #[test]
    fn recovery_kafka_refuses_an_image_without_its_own_in_band_publication() {
        use super::super::recovery::RecoveryError;
        use rtdb_fold::install::Refusal;

        let base = start();
        let mut root_published = root_publication(&base);
        let mut restart = restart_from(&base, 2, root_published.clone());
        let memory = rtdb_columnar::MemoryBudget::new(1 << 20);
        root_published.root = [9; 32];
        let substituted = record(&base, 1, 1, ChainedBody::RootPublish(root_published));
        restart.push(&substituted, &memory, project).ok().unwrap();
        assert!(matches!(
            restart.install(),
            Err(RecoveryError::Refused(Refusal::Unpublished))
        ));
    }

    #[test]
    fn recovery_kafka_refuses_a_substituted_term_or_effective_cut() {
        use super::super::recovery::RecoveryError;
        use rtdb_fold::install::Refusal;

        let base = start();
        let saved = base.anchor();
        for changed in [
            KafkaReplayAnchor {
                term: Term(2),
                ..saved
            },
            KafkaReplayAnchor {
                effective: Pos(0),
                ..saved
            },
        ] {
            assert!(matches!(
                open_restart(&base, 2, root_publication(&base), changed, &[]),
                Err(RecoveryError::Refused(Refusal::RootMismatch)),
            ));
        }
    }

    #[test]
    fn recovery_kafka_anchor_binds_dense_progress_to_the_same_incarnation() {
        let fold = start();
        let saved = fold.anchor();
        let encoded = saved.encode();
        let decoded = KafkaReplayAnchor::decode(&encoded).unwrap();
        assert_eq!(decoded, saved);
        let restored = KafkaFold::restore(fold.history, decoded, fold.external_resumes).unwrap();
        assert_eq!(restored.anchor(), saved);
        let mut changed = encoded;
        changed[1] ^= 0x80;
        let other_incarnation = KafkaReplayAnchor::decode(&changed).unwrap();
        let refused = KafkaFold::restore(
            restored.history,
            other_incarnation,
            restored.external_resumes,
        )
        .err()
        .unwrap();
        assert_eq!(refused.code, "rtdb.replication/invalid-kafka-checkpoint");
    }

    #[test]
    fn recovery_kafka_anchor_refuses_a_negative_term_or_impossible_effective_cut() {
        let saved = start().anchor();
        for invalid in [
            KafkaReplayAnchor {
                term: Term(-1),
                ..saved
            },
            KafkaReplayAnchor {
                effective: Pos(2),
                ..saved
            },
        ] {
            let refused = KafkaReplayAnchor::decode(&invalid.encode()).unwrap_err();
            assert_eq!(refused.code, "rtdb.replication/invalid-kafka-checkpoint");
        }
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
        let refusal = KafkaFold::restore(installed.history, bad, installed.external_resumes)
            .err()
            .unwrap();
        assert_eq!(refusal.code, "rtdb.replication/invalid-kafka-checkpoint");
    }
}
