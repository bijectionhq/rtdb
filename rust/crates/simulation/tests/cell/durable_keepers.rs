use std::{
    collections::HashMap,
    num::NonZeroU32,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

use bytes::Bytes;
use rtdb_logkeeper::{
    KeyDigest, LogId,
    log::{
        BoxFuture, CellId, DbId, DurablePoint, EMPTY_CHAIN, Head, HeadVersion, KeeperId, Log,
        LogError, LogLimits, LossEvidence, Lsn, Member, MemorySegmentKeys, Next, NodeId, PoolId,
        Record, RootBasis, SegmentId, TimeWitness, WriterKey, chain_base, chain_fold, db_ref,
        logkeeper::{KeeperPort, LogConfig, LogTier},
    },
    testing::dst::{Effect, Io, Outcome, Owner},
};
use rtdb_simulation::{
    clock::VirtualClock,
    keepers::{KeeperCopy, KeeperMedia, RecordCopies, acknowledged_copies},
    registers::ScheduledRegisters,
    sched::run_seed,
};
use rtdb_types::Timestamp;
use signed_logkeeper::stream::log::{
    identity::TestIdentities,
    keeper::{Caller, SegReply, SegRequest},
    port::PortError,
    register::MemoryRegisters,
    store::{SegmentStore, StoreSettings},
};
use tokio::time::Instant;

const QUIET_MS: u64 = 1_000;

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
    ) -> Self {
        let mut keepers = HashMap::with_capacity(members.len());
        for member in members {
            let keeper = member.keeper;
            let mut settings = StoreSettings::new(keeper, &member.zone, QUIET_MS);
            settings.identity = Some(Arc::new(identities.issue(keeper)));
            settings.verifier = Some(identities.clone());
            settings.cell = Some(caller.cell.clone());
            let clock = VirtualClock::new(
                Instant::now(),
                Timestamp(boot_wall(keeper)),
                NonZeroU32::new(1_000_000).unwrap(),
                0,
            );
            let store = SegmentStore::open_with_clock(
                &root.join(keeper.0.to_string()),
                settings,
                Arc::new(move || clock.sample().wall.0),
            )
            .unwrap();
            keepers.insert(
                keeper,
                MountedKeeper {
                    store,
                    media: KeeperMedia::new(keeper, &member.zone),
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
            zone: format!("zone-{id}"),
        })
        .collect();
    let caller = Caller {
        key: [1; 32],
        cell: CellId::new("cell").unwrap(),
        pool: PoolId::new("pool").unwrap(),
    };
    let submitted = [
        Record::plain(Bytes::from_static(b"plain")),
        Record::masking(Bytes::from_static(b"masking")),
    ];
    let open =
        |io| ScheduledKeepers::open(media_dir.path(), &members, &identities, caller.clone(), io);
    let mut lost = false;
    let run = run_seed(
        41,
        None,
        |io| {
            let (caller, identities, members, submitted, keys) =
                (&caller, &identities, &members, &submitted, &keys);
            async move {
                let keepers = Arc::new(open(io.clone()));
                let tier = LogTier::new(
                    keepers.clone(),
                    Arc::new(ScheduledRegisters::new(
                        Arc::new(MemoryRegisters::new()),
                        io,
                    )),
                    members.clone(),
                    caller.cell.clone(),
                    LogLimits {
                        quiet_ms: QUIET_MS,
                        quota_bytes: 64 << 20,
                        max_record_bytes: 1 << 20,
                        db_log: LogId(1),
                    },
                    LogConfig::new(Duration::from_millis(QUIET_MS)),
                    identities.clone(),
                    keys.clone(),
                )
                .unwrap();
                let log = tier.log(&caller.pool).unwrap();

                let nonce = [7; 32];
                let witness = log.witness(nonce).await.unwrap();
                let witness_time = witness
                    .check(&caller.cell, &nonce, identities.as_ref())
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
                        .check(&caller.cell, &[8; 32], identities.as_ref())
                        .is_err()
                );
                assert!(
                    keepers
                        .keepers
                        .values()
                        .all(|mounted| mounted.store.live() == 0)
                );

                let db = DbId("00000000-0000-0000-0000-000000000001".parse().unwrap());
                let cold = log.create(db, Bytes::from_static(b"empty")).await.unwrap();
                let hot = log
                    .seal(
                        db,
                        cold.version,
                        Next::Hot {
                            writer: WriterKey(caller.key),
                            checkpoint: None,
                        },
                    )
                    .await
                    .unwrap();
                let segment = hot.head.segment().unwrap();
                let mut appended = log
                    .append(&segment, Lsn(1), submitted.to_vec())
                    .await
                    .unwrap();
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
                                zone: member.zone.clone(),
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

    run_seed(
        41,
        None,
        |io| async move {
            let reopened = open(io);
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
fn cell_declared_loss_without_checkpoint_retains_birth_root() {
    let media_dir = tempfile::tempdir().unwrap();
    let members: Vec<_> = (1..=3)
        .map(|id| Member {
            keeper: KeeperId(id),
            zone: format!("zone-{id}"),
        })
        .collect();
    let identities = Arc::new(TestIdentities::new());
    let caller = Caller {
        key: [1; 32],
        cell: CellId::new("cell").unwrap(),
        pool: PoolId::new("pool").unwrap(),
    };
    let run = run_seed(
        41,
        None,
        |io| async {
            let keepers = Arc::new(ScheduledKeepers::open(
                media_dir.path(),
                &members,
                &identities,
                caller.clone(),
                io.clone(),
            ));
            let log = LogTier::new(
                keepers,
                Arc::new(ScheduledRegisters::new(
                    Arc::new(MemoryRegisters::new()),
                    io,
                )),
                members,
                caller.cell.clone(),
                LogLimits {
                    quiet_ms: QUIET_MS,
                    quota_bytes: 64 << 20,
                    max_record_bytes: 1 << 20,
                    db_log: LogId(1),
                },
                LogConfig::new(Duration::from_millis(QUIET_MS)),
                identities.clone(),
                Arc::new(MemorySegmentKeys::new()),
            )
            .unwrap()
            .log(&caller.pool)
            .unwrap();

            let db = DbId("00000000-0000-0000-0000-000000000001".parse().unwrap());
            let successor = DbId("00000000-0000-0000-0000-000000000002".parse().unwrap());
            let root = Bytes::from_static(b"birth root");
            let cold = log.create(db, root.clone()).await.unwrap();
            let hot = log
                .seal(
                    db,
                    cold.version,
                    Next::Hot {
                        writer: WriterKey(caller.key),
                        checkpoint: None,
                    },
                )
                .await
                .unwrap();
            let segment = hot.head.segment().unwrap();
            let appended = log
                .append(
                    &segment,
                    Lsn(1),
                    vec![Record::plain(Bytes::from_static(b"unflushed"))],
                )
                .await
                .unwrap();
            assert_eq!(appended.end, Lsn(1));
            let successor_head = log
                .create(successor, Bytes::from_static(b"successor root"))
                .await
                .unwrap();

            let evidence = LossEvidence {
                keepers: vec![KeeperId(2), KeeperId(3)],
                statement: Bytes::from_static(b"keeper retirement"),
            };
            let next = |evidence| Next::End {
                root: Some(root.clone()),
                successor: Some((caller.pool.clone(), successor)),
                lost: true,
                evidence: Some(evidence),
                durable: None,
            };
            assert_eq!(
                log.seal(
                    db,
                    hot.version,
                    next(LossEvidence {
                        keepers: vec![KeeperId(2)],
                        ..evidence.clone()
                    }),
                )
                .await,
                Err(LogError::UnprovenLoss),
            );
            assert_eq!(log.head(db).await.unwrap(), hot);

            let ended = log
                .seal(db, hot.version, next(evidence.clone()))
                .await
                .unwrap();
            assert_eq!(ended.version, HeadVersion(hot.version.0 + 1));
            assert_eq!(
                ended.head,
                Head::End {
                    end: Lsn(0),
                    root: Some(root),
                    chain: EMPTY_CHAIN,
                    basis: RootBasis::Lost {
                        durable: DurablePoint::Empty,
                        evidence,
                    },
                    successor: Some((caller.pool.clone(), successor)),
                    lost: true,
                    last_masking: Lsn(0),
                },
            );
            ended
                .head
                .check_basis(
                    &db_ref(caller.cell.clone(), caller.pool.clone(), db),
                    identities.as_ref(),
                    None,
                )
                .unwrap();
            assert_eq!(log.head(db).await.unwrap(), ended);
            assert_eq!(log.head(successor).await.unwrap(), successor_head);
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
