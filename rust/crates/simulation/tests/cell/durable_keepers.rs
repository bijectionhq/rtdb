use std::{
    collections::HashMap,
    num::NonZeroU32,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

use bytes::Bytes;
use logkeeper::{KeeperPort, LogConfig, MemoryRegisters, PortError};
use logkeeper_contract::{
    BoxFuture, Caller, CellId, Clock, DbRef, DurablePoint, EMPTY_CHAIN, EndCause, Ending, Head, HeadVersion, Heads,
    KeeperId, KeyDigest, LossEvidence, Lsn, Member, Next, NoRoots, NodeId, PoolId, SegmentReads, Record, Refusal, RootBasis,
    Scope, Sealed, SegmentId, TimeWitness, WriteError, chain_base, chain_fold,
};
use logkeeper_keeper::{SegmentStore, StoreSettings};
use logkeeper_proto::{SegReply, SegRequest};
use logkeeper_testkit::{MemorySegmentKeys, TestIdentities};
use rtdb_effects::{Skew, Skewed, WallClock};
use rtdb_log::log_address::{db_ref, successor_ref};
use rtdb_log::keeper::LogTier;
use rtdb_simulation::{keepers::{KeeperCopy, KeeperMedia, RecordCopies, acknowledged_copies}, registers::ScheduledRegisters, sched::run_seed_with_effects, scheduler::{Effect, Io, Outcome, Owner}};

const QUIET_MS: u64 = 1_000;

#[test]
fn the_pinned_keeper_rejects_the_previous_fence_state_encoding() {
    let files = [
        ("wal-00000000000000000001", [b"LKSEGW25".as_slice(), &[0xE9], &1u64.to_be_bytes()].concat()),
        ("checkpoint", [b"LKCUT006".as_slice(), &[0xE9]].concat()),
        ("slots/00000000000000000000000000000001.snap", [b"LKSLOT06".as_slice(), &[0xE9]].concat()),
    ];
    for (name, bytes) in files {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("slots")).unwrap();
        std::fs::write(dir.path().join(name), bytes).unwrap();
        let identity = logkeeper_keeper::KeeperIdentity::unsigned(
            KeeperId(1), logkeeper_contract::Zone::new("zone-1").unwrap(), None,
        );
        let error = SegmentStore::open(dir.path(), StoreSettings::new(identity, QUIET_MS)).err().unwrap();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
        assert!(error.to_string().contains("unsupported"), "{name}: {error}");
    }
}
#[test]
fn the_pinned_keeper_rejects_the_previous_advance_feed_encoding() {
    let files = [
        ("wal-00000000000000000001", [b"LKSEGW26".as_slice(), &[0xE8], &1u64.to_be_bytes()].concat()),
        ("checkpoint", [b"LKCUT007".as_slice(), &[0xE8]].concat()),
        ("slots/00000000000000000000000000000001.snap", [b"LKSLOT07".as_slice(), &[0xE8]].concat()),
    ];
    for (name, bytes) in files {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("slots")).unwrap();
        std::fs::write(dir.path().join(name), bytes).unwrap();
        let identity = logkeeper_keeper::KeeperIdentity::unsigned(
            KeeperId(1), logkeeper_contract::Zone::new("zone-1").unwrap(), None,
        );
        let error = SegmentStore::open(dir.path(), StoreSettings::new(identity, QUIET_MS)).err().unwrap();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
        assert!(error.to_string().contains("unsupported"), "{name}: {error}");
    }
}

fn database(caller: &Caller, id: &str) -> DbRef {
    db_ref(&caller.scope, id.parse().unwrap())
}

struct MountedKeeper {
    store: SegmentStore,
    media: KeeperMedia,
}

#[derive(Debug, Eq, PartialEq)]
struct CapturedAppend {
    segment: SegmentId,
    first: Lsn,
    records: Vec<Record>,
}

struct ScheduledKeepers {
    keepers: HashMap<KeeperId, MountedKeeper>,
    caller: Caller,
    io: Io,
    append: Mutex<Option<CapturedAppend>>,
}

impl ScheduledKeepers {
    fn open(
        root: &Path,
        members: &[Member],
        identities: &Arc<TestIdentities>,
        caller: Caller,
        io: Io,
        wall: &Arc<dyn WallClock>,
    ) -> Self {
        let mut keepers = HashMap::with_capacity(members.len());
        let base_micros = wall.now().as_micros();
        for member in members {
            let keeper = member.keeper;
            let identity = logkeeper_keeper::KeeperIdentity::signed(
                member.zone.clone(), Some(caller.scope.cell.clone()), Arc::new(identities.issue(keeper)), identities.clone(),
            );
            let settings = StoreSettings::new(identity, QUIET_MS);
            let clock = Skewed::new(
                Arc::clone(wall),
                Skew {
                    offset_micros: boot_wall(keeper).saturating_sub(base_micros),
                    rate_ppm: NonZeroU32::new(1_000_000).unwrap(),
                },
            );
            let store = SegmentStore::open_with_clock(
                &root.join(keeper.0.to_string()),
                settings,
                Arc::new(move || clock.now().as_micros()),
            )
            .unwrap();
            keepers.insert(
                keeper,
                MountedKeeper {
                    store,
                    media: KeeperMedia::new(keeper, member.zone.as_str()),
                },
            );
        }
        Self {
            keepers,
            caller,
            io,
            append: Mutex::default(),
        }
    }
}

fn boot_wall(keeper: KeeperId) -> i64 {
    500_000 + i64::try_from(keeper.0).unwrap() * 100
}

fn held_records(store: &SegmentStore, caller: &Caller, segment: SegmentId) -> Vec<(Lsn, Record)> {
    let reply = store
        .step(
            caller,
            SegRequest::Read {
                segment,
                from: Lsn(1),
                max: 2,
            },
        )
        .unwrap();
    let SegReply::Records { records, .. } = reply else {
        panic!("keeper refused a read of {segment:?}: {reply:?}");
    };
    records
}

impl KeeperPort for ScheduledKeepers {
    fn key(&self) -> KeyDigest {
        self.caller.key
    }

    fn node(&self) -> NodeId {
        NodeId(1)
    }

    fn call(
        &self,
        keeper: KeeperId,
        request: SegRequest,
    ) -> BoxFuture<'_, Result<SegReply, PortError>> {
        Box::pin(async move {
            let mounted = self.keepers.get(&keeper).ok_or(PortError::Unreachable)?;
            let endpoint = format!("keeper/{}", keeper.0);
            let (operation, reply_operation) = match &request {
                SegRequest::Append { .. } => ("keeper.append", "keeper.append.reply"),
                SegRequest::Genesis { .. } => ("keeper.genesis", "keeper.genesis.reply"),
                SegRequest::Beacon { .. } => ("keeper.beacon", "keeper.beacon.reply"),
                SegRequest::Fence { .. } => ("keeper.fence", "keeper.fence.reply"),
                SegRequest::Witness { .. } => ("keeper.witness", "keeper.witness.reply"),
                unexpected => panic!("unexpected keeper request {unexpected:?}"),
            };
            self.io
                .complete(Effect::new(Owner::Host, &endpoint, operation))
                .await
                .map_err(|_| PortError::Unreachable)?;
            let append = if let SegRequest::Append {
                segment,
                at,
                records,
                ..
            } = &request
            {
                let batch = CapturedAppend {
                    segment: *segment,
                    first: *at,
                    records: records.clone(),
                };
                let mut first = self.append.lock().unwrap();
                if let Some(first) = first.as_ref() {
                    assert_eq!(&batch, first);
                } else {
                    *first = Some(batch);
                }
                Some(*segment)
            } else {
                None
            };
            let reply = mounted
                .store
                .step(&self.caller, request)
                .map_err(|_| PortError::Unreachable)?;
            if let (Some(segment), SegReply::Accepted { .. }) = (append, &reply) {
                let records = held_records(&mounted.store, &self.caller, segment);
                mounted.media.synced_records(segment, records);
            }
            self.io
                .complete(Effect::new(Owner::Host, &endpoint, reply_operation))
                .await
                .map_err(|_| PortError::Unreachable)?;
            Ok(reply)
        })
    }
}

#[test]
fn cell_durable_keeper_append_survives_a_lost_reply_and_reopen() {
    let media_dir = tempfile::tempdir().unwrap();
    let identities = Arc::new(TestIdentities::new());
    let keys = Arc::new(MemorySegmentKeys::new());
    let members: Vec<_> = (1..=3)
        .map(|id| Member {
            keeper: KeeperId(id),
            zone: logkeeper_contract::Zone::new(format!("zone-{id}")).unwrap(),
        })
        .collect();
    let caller = Caller {
        key: [1; 32],
        node: NodeId(1),
        scope: Scope { cell: CellId::new("cell").unwrap(), pool: PoolId::new("pool").unwrap() },
    };
    let submitted = [
        Record::plain(Bytes::from_static(b"plain"), [0; 32]),
        Record::masking(Bytes::from_static(b"masking"), [0; 32]),
    ];
    let open = |io, wall: &Arc<dyn WallClock>| {
        ScheduledKeepers::open(media_dir.path(), &members, &identities, caller.clone(), io, wall)
    };
    let mut lost = false;
    let run = run_seed_with_effects(
        41,
        None,
        |io, effects| {
            let (caller, identities, members, submitted, keys) =
                (&caller, &identities, &members, &submitted, &keys);
            async move {
                let keepers = Arc::new(open(io.clone(), effects.wall()));
                let tier = LogTier::new(
                    keepers.clone(),
                    Arc::new(ScheduledRegisters::new(
                        Arc::new(MemoryRegisters::new()),
                        io,
                    )),
                    rtdb_log::keeper::Placement::Static(members.clone()),
                    caller.scope.cell.clone(),
                    QUIET_MS,
                    LogConfig::new(Duration::from_millis(QUIET_MS)),
                    identities.clone(),
                    keys.clone(),
                    Arc::new(NoRoots),
                )
                .unwrap();
                let log = tier.log(&caller.scope.pool).unwrap();

                let nonce = [7; 32];
                let witness = log.witness(&caller.scope, nonce).await.unwrap();
                let witness_time = witness
                    .check(&caller.scope.cell, &nonce, identities.as_ref())
                    .unwrap();
                let expected_time = TimeWitness::of(
                    members
                        .iter()
                        .map(|member| (member.keeper, boot_wall(member.keeper)))
                        .collect(),
                );
                assert_eq!(witness_time, expected_time);
                assert!(
                    witness
                        .check(&caller.scope.cell, &[8; 32], identities.as_ref())
                        .is_err()
                );
                assert!(
                    keepers
                        .keepers
                        .values()
                        .all(|mounted| mounted.store.live() == 0)
                );

                let db = database(caller, "00000000-0000-0000-0000-000000000001");
                let cold = log.birth(&db, logkeeper_contract::Birth::empty(db.db, Bytes::from_static(b"empty"))).await.unwrap();
                let Sealed::Hot { writer, .. } = log
                    .seal(&db, cold.version, Next::Hot { checkpoint: None })
                    .await
                    .unwrap()
                else {
                    panic!("a wake returns the writer");
                };
                let segment = writer.segment().clone();
                let mut appended = writer.append(Lsn(1), submitted.to_vec()).await.unwrap();
                assert_eq!(appended.end, Lsn(2));
                appended.witnessed.acks.sort_by_key(|(keeper, _)| keeper.0);
                assert_eq!(
                    appended.witnessed.acks,
                    [
                        (KeeperId(2), boot_wall(KeeperId(2))),
                        (KeeperId(3), boot_wall(KeeperId(3)))
                    ]
                );
                assert_eq!(appended.witnessed.lo, boot_wall(KeeperId(2)));
                assert_eq!(appended.witnessed.hi, boot_wall(KeeperId(3)));

                let CapturedAppend {
                    segment: sealed_segment,
                    first,
                    records: ciphertext,
                } = keepers.append.lock().unwrap().take().unwrap();
                assert_eq!((sealed_segment, first), (segment.id, Lsn(1)));
                assert_eq!(ciphertext.len(), submitted.len());
                for (ciphertext, plaintext) in ciphertext.iter().zip(submitted) {
                    assert_ne!(ciphertext.bytes, plaintext.bytes);
                    assert_eq!(ciphertext.masking, plaintext.masking);
                    assert!(ciphertext.masking_matches_sealed());
                }
                assert_eq!(
                    appended.chain,
                    chain_fold(chain_base(segment.id), &ciphertext)
                );
                let copies = acknowledged_copies(
                    keepers.keepers.values().map(|mounted| &mounted.media),
                    segment.id,
                    Lsn(1),
                    appended.end,
                    &ciphertext,
                );
                let expected: Vec<_> = [Lsn(1), Lsn(2)]
                    .into_iter()
                    .map(|position| RecordCopies {
                        position,
                        members: members
                            .iter()
                            .map(|member| KeeperCopy {
                                keeper: member.keeper,
                                zone: member.zone.as_str().to_owned(),
                            })
                            .collect(),
                    })
                    .collect();
                assert_eq!(copies, expected);

                (segment.id, ciphertext)
            }
        },
        |ready, default| {
            if let Some(chosen) = ready
                .iter()
                .position(|effect| effect.operation == "keeper.append")
            {
                return (chosen, Outcome::Complete);
            }
            if !lost
                && let Some(chosen) = ready.iter().position(|effect| {
                    effect.endpoint == "keeper/1" && effect.operation == "keeper.append.reply"
                })
            {
                lost = true;
                return (chosen, Outcome::Lose);
            }
            (default, Outcome::Complete)
        },
        |_, _| (),
    )
    .unwrap();
    let (segment, ciphertext) = run.result.unwrap();
    assert!(lost);
    assert!(
        run.decisions
            .iter()
            .map(|decision| decision.ready[decision.chosen].operation.as_str())
            .take_while(|operation| *operation != "register.put")
            .all(|operation| matches!(operation, "keeper.witness" | "keeper.witness.reply"))
    );

    run_seed_with_effects(
        41,
        None,
        |io, effects| async move {
            let reopened = open(io, effects.wall());
            let expected: Vec<_> = [Lsn(1), Lsn(2)].into_iter().zip(ciphertext).collect();
            for mounted in reopened.keepers.values() {
                assert_eq!(
                    held_records(&mounted.store, &reopened.caller, segment),
                    expected
                );
            }
        },
        |_, chosen| (chosen, Outcome::Complete),
        |_, _| (),
    )
    .unwrap()
    .result
    .unwrap();
}

#[test]
fn cell_declared_loss_without_checkpoint_ends_on_its_birth_basis() {
    let media_dir = tempfile::tempdir().unwrap();
    let members: Vec<_> = (1..=3)
        .map(|id| Member {
            keeper: KeeperId(id),
            zone: logkeeper_contract::Zone::new(format!("zone-{id}")).unwrap(),
        })
        .collect();
    let identities = Arc::new(TestIdentities::new());
    let caller = Caller {
        key: [1; 32],
        node: NodeId(1),
        scope: Scope { cell: CellId::new("cell").unwrap(), pool: PoolId::new("pool").unwrap() },
    };
    let run = run_seed_with_effects(
        41,
        None,
        |io, effects| async move {
            let keepers = Arc::new(ScheduledKeepers::open(
                media_dir.path(),
                &members,
                &identities,
                caller.clone(),
                io.clone(),
                effects.wall(),
            ));
            let log = LogTier::new(
                keepers,
                Arc::new(ScheduledRegisters::new(
                    Arc::new(MemoryRegisters::new()),
                    io,
                )),
                rtdb_log::keeper::Placement::Static(members),
                caller.scope.cell.clone(),
                QUIET_MS,
                LogConfig::new(Duration::from_millis(QUIET_MS)),
                identities.clone(),
                Arc::new(MemorySegmentKeys::new()),
                Arc::new(NoRoots),
            )
            .unwrap()
            .log(&caller.scope.pool)
            .unwrap();

            let db = database(&caller, "00000000-0000-0000-0000-000000000001");
            let successor = database(&caller, "00000000-0000-0000-0000-000000000002");
            let root = Bytes::from_static(b"birth root");
            let cold = log.birth(&db, logkeeper_contract::Birth::empty(db.db, root.clone())).await.unwrap();
            let (hot, writer) = log
                .seal(&db, cold.version, Next::Hot { checkpoint: None })
                .await
                .unwrap()
                .into_parts();
            let writer = writer.expect("a wake returns the writer");
            let appended = writer
                .append(Lsn(1), vec![Record::plain(Bytes::from_static(b"unflushed"), [0; 32])])
                .await
                .unwrap();
            assert_eq!(appended.end, Lsn(1));
            let successor_head = log
                .birth(&successor, logkeeper_contract::Birth::empty(successor.db, Bytes::from_static(b"successor root")))
                .await
                .unwrap();

            let evidence = LossEvidence {
                keepers: vec![KeeperId(2), KeeperId(3)],
                statement: Bytes::from_static(b"keeper retirement"),
            };
            let named = successor_ref(caller.scope.pool.clone(), rtdb_log::log_address::database(&successor));
            let next = |evidence| {
                Next::End(Ending::Lost { evidence, durable: None, successor: Some(named.clone()) })
            };
            assert_eq!(
                log.seal(
                    &db,
                    hot.version,
                    next(LossEvidence {
                        keepers: vec![KeeperId(2)],
                        ..evidence.clone()
                    }),
                )
                .await,
                Err(WriteError::Definite(Refusal::UnprovenLoss)),
            );
            assert_eq!(log.head(&db).await.unwrap(), Some(hot.clone()));

            let ended = log
                .seal(&db, hot.version, next(evidence.clone()))
                .await
                .unwrap()
                .into_head();
            assert_eq!(ended.version, HeadVersion(hot.version.0 + 1));
            assert_eq!(
                ended.value,
                Head::End {
                    end: Lsn(0),
                    root: None,
                    chain: EMPTY_CHAIN,
                    basis: RootBasis::Lost {
                        durable: DurablePoint::Empty,
                        evidence,
                    },
                    cause: EndCause::Lost { successor: Some(named.clone()) },
                    last_masking: Lsn(0),
                },
            );
            ended.value.check_basis(&db, identities.as_ref(), None).unwrap();
            assert_eq!(log.head(&db).await.unwrap(), Some(ended));
            assert_eq!(log.head(&successor).await.unwrap(), Some(successor_head));
        },
        |ready, chosen| {
            let effect = &ready[chosen];
            let unavailable = effect.operation == "keeper.fence" && effect.endpoint != "keeper/1";
            (
                chosen,
                if unavailable {
                    Outcome::Lose
                } else {
                    Outcome::Complete
                },
            )
        },
        |_, _| (),
    )
    .unwrap();
    run.result.unwrap();

    let mut unreachable: Vec<_> = run
        .decisions
        .iter()
        .filter(|decision| decision.outcome == Outcome::Lose)
        .map(|decision| decision.ready[decision.chosen].endpoint.as_str())
        .collect();
    unreachable.sort_unstable();
    assert_eq!(unreachable, ["keeper/2", "keeper/3"]);
}
