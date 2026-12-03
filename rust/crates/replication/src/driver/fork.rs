use rtdb_fold::{
    digest::chain_seed,
    history::{self, Delivery, Folded, Machine, Stepped},
    install::{self, EvidenceKind, InstallError, VerifiedCut},
};
use rtdb_format::envelope::{lineage::LineageBootstrap, seal_header::SealCoordinate};
use rtdb_storage::log::{LogOffset, StoredLogRecord};
use rtdb_types::{
    Anomaly, Result,
    kernel::{Digest, Entry, Framed, Header, Incarnation, Lineage, Pos, StoredEntry},
};

pub(super) struct ExpectedFork {
    child: Incarnation,
    stream: Digest,
    bootstrap: LineageBootstrap,
    parent_chain: Digest,
}

pub(super) enum ForkInstallError<M: Machine> {
    Fault(Anomaly),
    Parent(InstallError<M::Retry, M::Invalid>),
}

impl ExpectedFork {
    /// The caller obtains the predecessor chain and lineage evidence from the retained parent root.
    pub(super) fn new(
        child: Incarnation,
        stream: Digest,
        lineage: Lineage,
        parent_chain: Digest,
    ) -> Result<Self> {
        if lineage.predecessor.incarnation == child {
            return Err(invalid_genesis());
        }
        Ok(Self {
            child,
            stream,
            bootstrap: LineageBootstrap {
                prev: chain_seed(child),
                lineage,
            },
            parent_chain,
        })
    }

    pub(super) fn first_delivery<V>(&self, record: &StoredLogRecord) -> Result<Delivery<V>> {
        if record.record.metadata.offset != LogOffset(0)
            || !record.authenticated.is_some_and(|frame| {
                frame.header.stream == self.stream
                    && frame.header.coordinate == SealCoordinate::Lineage
            })
            || LineageBootstrap::decode(&record.record.payload)? != Some(self.bootstrap)
        {
            return Err(invalid_genesis());
        }
        Ok(Delivery::Admitted(Framed {
            at: Pos(1),
            header: Header {
                prev: self.bootstrap.prev,
                replay_from: None,
            },
            stored: StoredEntry {
                entry: Entry::Lineage(self.bootstrap.lineage),
                digest: record.digest,
            },
        }))
    }

    pub(super) fn install_child<M: Machine + Clone>(
        &self,
        parent: VerifiedCut<M>,
        record: &StoredLogRecord,
    ) -> std::result::Result<Folded<M>, ForkInstallError<M>> {
        let predecessor = self.bootstrap.lineage.predecessor;
        let plan = parent.plan();
        let evidence = plan.evidence();
        if evidence.kind != EvidenceKind::Fork
            || evidence.incarnation != predecessor.incarnation
            || plan.target() != predecessor.through.0
        {
            return Err(ForkInstallError::Fault(invalid_genesis()));
        }
        let first = self
            .first_delivery(record)
            .map_err(ForkInstallError::Fault)?;
        let parent = install::install(parent).map_err(ForkInstallError::Parent)?;
        if parent.cursor().chain() != self.parent_chain {
            return Err(ForkInstallError::Fault(invalid_genesis()));
        }
        let child = Folded::start(self.child, parent.machine().clone());
        let (child, Stepped::AppliedControl) =
            history::step(child, &first).map_err(|_| ForkInstallError::Fault(invalid_genesis()))?
        else {
            return Err(ForkInstallError::Fault(invalid_genesis()));
        };
        Ok(child)
    }
}

fn invalid_genesis() -> Anomaly {
    Anomaly::fault(
        "rtdb.replication/fork-genesis",
        "The first replica record does not attest the expected fork origin",
    )
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use rtdb_fold::{
        codec::Decoded,
        install::{Candidate, Evidence, ImageHeader, capture, verify_cut},
    };
    use rtdb_format::envelope::seal_header::SealHeader;
    use rtdb_storage::log::{AuthenticatedFrame, LogMetadata, LogRecord};
    use rtdb_types::{
        Timestamp,
        kernel::{Announce, Batch, Coord, Cut, Intake, Src},
    };

    use super::*;

    fn stored_first(bootstrap: LineageBootstrap, offset: i64, stream: Digest) -> StoredLogRecord {
        StoredLogRecord {
            record: LogRecord::new(
                LogMetadata {
                    offset: LogOffset(offset),
                    timestamp: Timestamp(10),
                },
                Bytes::copy_from_slice(&bootstrap.encode()),
            ),
            digest: [5; 32],
            authenticated: Some(AuthenticatedFrame {
                header: SealHeader {
                    stream,
                    coordinate: SealCoordinate::Lineage,
                },
                generation: 1,
            }),
        }
    }

    #[test]
    fn db_op_fork_genesis_binds_the_first_stored_record_to_the_child_and_parent() {
        let parent = Incarnation([1; 32]);
        let child = Incarnation([2; 32]);
        let stream = [3; 32];
        let lineage = Lineage {
            predecessor: Cut {
                incarnation: parent,
                through: Pos(10),
            },
            evidence: [4; 32],
        };
        let fork = ExpectedFork::new(child, stream, lineage, [8; 32]).unwrap();
        let record = stored_first(fork.bootstrap, 0, stream);
        let Delivery::Admitted(frame) = fork.first_delivery::<()>(&record).unwrap() else {
            panic!("the first lineage record must be admitted");
        };
        assert_eq!(frame.at, Pos(1));
        assert_eq!(frame.header.prev, chain_seed(child));
        assert_eq!(frame.stored.entry, Entry::Lineage(lineage));
        assert_eq!(frame.stored.digest, record.digest);

        let wrong_parent_root = LineageBootstrap {
            lineage: Lineage {
                evidence: [6; 32],
                ..lineage
            },
            ..fork.bootstrap
        };
        for invalid in [
            stored_first(fork.bootstrap, 1, stream),
            stored_first(fork.bootstrap, 0, [7; 32]),
            stored_first(wrong_parent_root, 0, stream),
            StoredLogRecord {
                authenticated: None,
                ..record
            },
        ] {
            assert!(fork.first_delivery::<()>(&invalid).is_err());
        }
        assert!(ExpectedFork::new(parent, stream, lineage, [8; 32]).is_err());
    }

    #[derive(Clone)]
    struct Applied(u64);

    impl Machine for Applied {
        type Value = ();
        type Prepared = ();
        type Retry = ();
        type Invalid = ();

        fn prepare(&self, _: &Batch<()>) -> std::result::Result<(), ()> {
            Ok(())
        }

        fn apply(self, _: Pos, _: ()) -> std::result::Result<Self, ()> {
            Ok(Self(self.0 + 1))
        }
    }

    fn delivery(
        state: &Folded<Applied>,
        at: Pos,
        entry: Entry<()>,
        digest: Digest,
    ) -> Delivery<()> {
        let cursor = state.cursor();
        Delivery::Admitted(Framed {
            at,
            header: Header {
                prev: cursor.chain(),
                replay_from: cursor.replay_from().map(Pos),
            },
            stored: StoredEntry { entry, digest },
        })
    }

    fn sourced(commit: i64, src: Src, time: i64, ord: u64) -> Entry<()> {
        Entry::Batch(Batch {
            t: Timestamp(commit),
            ops: vec![],
            key: None,
            intake: Some(Intake {
                src,
                coord: Coord {
                    t: Timestamp(time),
                    ord,
                },
            }),
        })
    }

    #[test]
    fn db_op_fork_inherits_the_verified_parent_state_with_independent_child_intake() {
        use rtdb_fold::digest::chain_link;
        use rtdb_format::envelope::{
            ReplicaBody,
            chained::{ChainedBody, ChainedReplicaFrame},
        };
        use rtdb_types::{Term, TermSequence};

        use super::super::{
            external_checkpoint::ExternalResumes,
            kafka_fold::{KafkaFold, KafkaOrigin, KafkaReplayAnchor},
        };

        let parent = Incarnation([1; 32]);
        let child = Incarnation([2; 32]);
        let stream = [3; 32];
        let parent_start = Folded::start(parent, Applied(0));
        let parent_batch = delivery(
            &parent_start,
            Pos(1),
            sourced(5, Src::Source, 5, 8192),
            [4; 32],
        );
        let (parent_with_source, _) = history::step(parent_start, &parent_batch).ok().unwrap();
        let external = Src::External("pg-slot".into());
        let external_batch = delivery(
            &parent_with_source,
            Pos(2),
            sourced(6, external.clone(), 42, 0),
            [5; 32],
        );
        let (snapshot, _) = history::step(parent_with_source, &external_batch)
            .ok()
            .unwrap();
        let announced = Announce {
            through: Pos(2),
            root: [6; 32],
            codec: 1,
            keys: vec![],
            chain: snapshot.cursor().chain(),
            fold: [7; 32],
            t_through: Timestamp(6),
        };
        let parent_chain = chain_link(announced.chain, [8; 32]);
        let verified_parent = || {
            verify_cut(
                Candidate {
                    evidence: Some(Evidence {
                        kind: EvidenceKind::Fork,
                        incarnation: parent,
                        floor: 3,
                        head: 3,
                    }),
                    announce_at: 3,
                    announced: ImageHeader {
                        incarnation: parent,
                        through: announced.through.0,
                        chain: announced.chain,
                        root: announced.root,
                        codec: announced.codec,
                        keys: &announced.keys,
                        fold: announced.fold,
                    },
                    current_codec: 1,
                    target: 3,
                    target_chain: parent_chain,
                    suffix: vec![delivery(
                        &snapshot,
                        Pos(3),
                        Entry::Announce(announced.clone()),
                        [8; 32],
                    )],
                },
                Decoded {
                    capture: capture(snapshot.cursor()).into_anchor(),
                    machine: snapshot.machine().clone(),
                    intake: snapshot.intake().clone(),
                    version: 1,
                    keys: vec![],
                    root: announced.root,
                    fold: announced.fold,
                    tables: vec![],
                },
            )
            .unwrap()
        };
        let lineage = Lineage {
            predecessor: Cut {
                incarnation: parent,
                through: Pos(3),
            },
            evidence: [9; 32],
        };
        let expected = ExpectedFork::new(child, stream, lineage, parent_chain).unwrap();
        let first = stored_first(expected.bootstrap, 0, stream);
        let wrong_chain = ExpectedFork::new(child, stream, lineage, [11; 32]).unwrap();
        assert!(matches!(
            wrong_chain.install_child(verified_parent(), &first),
            Err(ForkInstallError::Fault(_))
        ));

        let fresh = KafkaFold::start_fork(&expected, verified_parent(), &first)
            .ok()
            .unwrap();
        let head = fresh.history();
        assert_eq!(head.cursor().incarnation(), child);
        assert_eq!(
            head.cursor().chain(),
            chain_link(chain_seed(child), first.digest)
        );
        assert_eq!(head.machine().0, 2);
        assert_eq!(head.intake().hw(&Src::Source), None);
        assert_eq!(head.intake().hw(&external), None);
        let genesis = fresh.anchor();
        assert_eq!(genesis.origin, KafkaOrigin::SharingFork);
        assert_eq!(
            (genesis.raw, genesis.effective, genesis.term),
            (Pos(1), Pos(1), Term(0))
        );
        let mut encoded = genesis.encode();
        let decoded = KafkaReplayAnchor::decode(&encoded).unwrap();
        assert_eq!(decoded, genesis);
        let reopened = expected
            .install_child(verified_parent(), &first)
            .ok()
            .unwrap();
        let fresh = KafkaFold::restore(reopened, decoded, ExternalResumes::default()).unwrap();
        assert!(fresh.external_checkpoint().unwrap().is_empty());
        encoded[0] = KafkaOrigin::Standalone as u8;
        assert!(KafkaReplayAnchor::decode(&encoded).is_err());

        let stored = |head: &KafkaFold<Applied>, offset, sequence, body| {
            let cursor = head.history().cursor();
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
            StoredLogRecord {
                digest: rtdb_fold::digest::stored_frame_digest(&payload),
                record: LogRecord::new(
                    LogMetadata {
                        offset: LogOffset(offset),
                        timestamp: Timestamp(10),
                    },
                    Bytes::from(payload),
                ),
                authenticated: None,
            }
        };
        let claim = stored(&fresh, 1, 0, ChainedBody::Claim([10; 16]));
        let (fresh, _) = fresh
            .apply(&claim, |_| panic!("the claim has its own projection"))
            .ok()
            .unwrap();
        let transaction = stored(
            &fresh,
            2,
            1,
            ChainedBody::Replica(ReplicaBody::NoOp(Default::default())),
        );
        let (fresh, applied) = fresh
            .apply(&transaction, |_| Ok(sourced(11, Src::Source, 0, 0)))
            .ok()
            .unwrap();
        assert_eq!(applied.unwrap().stamp, Some(Timestamp(11)));
        assert_eq!(fresh.history().machine().0, 3);
        assert_eq!(fresh.anchor().origin, KafkaOrigin::SharingFork);
    }
}
