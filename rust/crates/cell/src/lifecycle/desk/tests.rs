use rtdb_value::tenant::TenantSelectors;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
use uuid::Uuid;
const UNAVAILABLE: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.test/unavailable", rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable));

struct AllowAll;
#[async_trait]
impl AccessAuthorizer for AllowAll {
    async fn admits(&self, _p: &str, _target: LifecycleTarget<'_>, _v: LifecycleVerb) -> Result<bool> { Ok(true) }
}

#[tokio::test]
async fn a_prepared_fork_is_adopted_before_its_first_route_is_published() {
    struct ForkDispatcher {
        records: ControlRecords,
        cell: Cell,
        source: Pool,
        destination: Pool,
        calls: parking_lot::Mutex<Vec<&'static str>>,
    }

    #[async_trait]
    impl ActDispatcher for ForkDispatcher {
        async fn read(&self, _: &Pool, read: LifecycleRead) -> Result<LifecycleReadAnswer> {
            panic!("unexpected read {read:?}");
        }

        async fn dispatch(&self, pool: &Pool, act: LifecycleAct) -> Result<LifecycleOutcome> {
            let db = act.db().unwrap();
            if !matches!(&act, LifecycleAct::MarkMoved { .. }) {
                assert!(self.records.read_route(&self.cell, db).await?.is_none());
                assert_eq!(self.records.birth_pool(&self.cell, db).await?.as_ref(), Some(&self.destination));
            }
            match act {
                LifecycleAct::MovePool { to_pool, .. } => {
                    assert_eq!(pool, &self.source);
                    assert_eq!(to_pool, self.destination);
                    self.calls.lock().push("seal source");
                    Ok(LifecycleOutcome::Moved { database: db, to_pool, end_position: 8 })
                }
                LifecycleAct::Adopt { name: None, from_pool, .. } => {
                    assert_eq!(from_pool, self.source);
                    assert_eq!(pool, &self.destination);
                    self.calls.lock().push("adopt destination");
                    Ok(LifecycleOutcome::Moved { database: db, to_pool: pool.clone(), end_position: 8 })
                }
                LifecycleAct::Attach { name: None, .. } => {
                    assert_eq!(pool, &self.destination);
                    self.calls.lock().push("publish");
                    self.records.publish_unnamed_route(&self.cell, pool, db).await?;
                    Ok(LifecycleOutcome::Created {
                        database: db, writer_epoch: 2, pool: pool.clone(), birth_bytes: Vec::new(),
                    })
                }
                LifecycleAct::MarkMoved { name: None, to_pool, .. } => {
                    assert_eq!(pool, &self.source);
                    assert_eq!(to_pool, self.destination);
                    assert_eq!(self.records.read_route(&self.cell, db).await?.unwrap().value.pool, self.destination);
                    self.calls.lock().push("retire source dues");
                    Ok(LifecycleOutcome::Moved { database: db, to_pool, end_position: 8 })
                }
                other => panic!("unexpected act {other:?}"),
            }
        }
    }

    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let cell = Cell::new("c1");
    let (source, destination) = (Pool::new("source"), Pool::new("destination"));
    let class = crate::pool_envelope::PoolClass::parse("data").unwrap();
    let domain = rtdb_store::register::Domain::new("one");
    for pool in [&source, &destination] {
        records.bind_pool_domain(pool, &domain).await.unwrap();
        records.bind_pool_class(pool, &class).await.unwrap();
    }
    let child = Db(Uuid::from_u128(2));
    let birth_bytes = vec![2, 4, 6];
    let owner = ReceiptKey { issued_at_millis: 1_000, principal: "admin".into(), key: "prepare".into() };
    records.begin_receipt(&source, &owner, &ReceiptRecord {
        request_fingerprint: [0; 32],
        planned: Some(child),
        outcome: Some(LifecycleOutcome::Forked {
            child, parent: Db(Uuid::from_u128(1)), writer_epoch: 1, pool: source.clone(), birth_bytes: birth_bytes.clone(),
        }),
        issued_at_millis: owner.issued_at_millis,
    }).await.unwrap().unwrap();
    let dispatcher = Arc::new(ForkDispatcher {
        records: records.clone(), cell: cell.clone(), source: source.clone(), destination: destination.clone(),
        calls: parking_lot::Mutex::default(),
    });
    let desk = LifecycleDesk::new(cell.clone(), records.clone(), HistoryPolicy::default(), 30_000, Arc::new(AllowAll), dispatcher.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
    let caller = CallerScope::Control { principal: owner.principal.clone() };
    let parent = Db(Uuid::from_u128(1));
    records.create_named(&cell, parent, &crate::records::NamedRecord {
        birth_access: Some(TenantAccess::Open),
        ..crate::records::NamedRecord::new("parent")
    }).await.unwrap();
    records.create_named(&cell, child, &crate::records::NamedRecord {
        fork_source: Some(ForkSource { parent, cut: rtdb_value::coord::TerminalCut { position: 1, time_micros: None } }),
        fork_reservation_pool: Some(source.clone()),
        ..crate::records::NamedRecord::new("child")
    }).await.unwrap();
    let request = LifecycleRequest::Attach {
        child, name: None, pool: source, placement: destination.clone(), reservation_receipt: owner.clone(),
        audience: desk.local_audience("admin", None).unwrap(),
    };
    let retry = ReceiptKey { key: "attach".into(), ..owner };
    let outcome = desk.admit(&caller, &retry, 1_001, request.clone()).await.unwrap();
    assert_eq!(outcome, LifecycleOutcome::Created { database: child, writer_epoch: 2, pool: destination.clone(), birth_bytes });
    assert_eq!(desk.admit(&caller, &retry, 1_002, request).await.unwrap(), outcome);
    assert_eq!(*dispatcher.calls.lock(), ["seal source", "adopt destination", "publish", "retire source dues"]);
    let route = records.read_route(&cell, child).await.unwrap().unwrap().value;
    assert_eq!((route.pool, route.generation), (destination, RouteGeneration::FIRST));
}

struct DenyAll;
#[async_trait]
impl AccessAuthorizer for DenyAll {
    async fn admits(&self, _p: &str, _target: LifecycleTarget<'_>, _v: LifecycleVerb) -> Result<bool> { Ok(false) }
}

struct CountingDispatcher(AtomicUsize);
#[async_trait]
impl ActDispatcher for CountingDispatcher {
    async fn read(&self, _pool: &Pool, read: LifecycleRead) -> Result<LifecycleReadAnswer> {
        panic!("unexpected read {read:?}")
    }
    async fn dispatch(&self, pool: &Pool, act: LifecycleAct) -> Result<LifecycleOutcome> {
        self.0.fetch_add(1, Ordering::SeqCst);
        match act {
            LifecycleAct::Create { db, .. } => Ok(LifecycleOutcome::Created {
                database: db,
                writer_epoch: 1,
                pool: pool.clone(),
                birth_bytes: vec![1, 2, 3],
            }),
            other => panic!("unexpected act {other:?}"),
        }
    }
}

struct FlakyDispatcher(parking_lot::Mutex<Vec<IdClaim>>);
#[async_trait]
impl ActDispatcher for FlakyDispatcher {
    async fn dispatch(&self, pool: &Pool, act: LifecycleAct) -> Result<LifecycleOutcome> {
        let LifecycleAct::Create { db, claim, .. } = act else { panic!("unexpected act {act:?}") };
        let mut claims = self.0.lock();
        claims.push(claim);
        if claims.len() == 1 {
            return Err(Anomaly::from_code(UNAVAILABLE, "the first attempt's answer was lost"));
        }
        Ok(LifecycleOutcome::Created { database: db, writer_epoch: 1, pool: pool.clone(), birth_bytes: Vec::new() })
    }
    async fn read(&self, _pool: &Pool, read: LifecycleRead) -> Result<LifecycleReadAnswer> {
        panic!("unexpected read {read:?}")
    }
}

#[tokio::test]
async fn pool_retirement_retries_share_one_receipt_and_event() {
    let cell = Cell::new("c1");
    let pool = Pool::new("p1");
    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let dispatcher = Arc::new(CountingDispatcher(AtomicUsize::new(0)));
    let desk = LifecycleDesk::new(cell.clone(), records.clone(), HistoryPolicy::default(), 30_000,
        Arc::new(AllowAll), dispatcher.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
    let key = ReceiptKey { issued_at_millis: 1_000, principal: "retire-pool:caller".into(), key: "one".into() };

    let expected = LifecycleOutcome::PoolRetired { pool: pool.clone(), position: crate::records::RoutePosition(1) };
    let (first, retry) = tokio::join!(
        desk.retire_pool(pool.clone(), PoolRetirement::RetireIfEmpty, &key, 1_000),
        desk.retire_pool(pool.clone(), PoolRetirement::RetireIfEmpty, &key, 1_001),
    );
    assert_eq!(first.unwrap(), expected);
    assert_eq!(retry.unwrap(), expected);
    assert_eq!(records.route_tip(&cell, &pool).await.unwrap(), crate::records::RoutePosition(1));
    assert_eq!(dispatcher.0.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn genesis_finishes_a_lost_reply_and_never_recreates_a_disposed_name() {
    let cell = Cell::new("c1");
    let pool = Pool::new("p1");
    let name = DatabaseName::parse("genesis.cell.indexer").unwrap();
    let db = Db(Uuid::from_u128(12));
    let database = GenesisDatabase { name: name.clone(), database_id: db, pool: pool.clone(), access: GenesisCreator::for_principal("rtdb"), tenant_grants: None };
    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let dispatcher = Arc::new(FlakyDispatcher(parking_lot::Mutex::new(Vec::new())));
    let desk = LifecycleDesk::new(cell.clone(), records.clone(), HistoryPolicy::default(), 30_000,
        Arc::new(AllowAll), dispatcher.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
    assert_eq!(desk.genesis_database(&database).await.unwrap_err().code, UNAVAILABLE);
    records.create_named(&cell, db, &crate::records::NamedRecord {
        birth_access: Some(database.birth_access(&cell).unwrap()),
        ..crate::records::NamedRecord::new(name.as_str())
    }).await.unwrap();
    records.bind_name(&cell, &pool, name.as_str(), db, crate::records::RouteClaim::Claim).await.unwrap();
    desk.genesis_database(&database).await.unwrap();
    let route = records.read_named_route(&cell, name.as_str()).await.unwrap().unwrap();
    records.drop_name(&pool, name.as_str(), db).await.unwrap();
    let dropped = records.name(&pool, name.as_str()).await.unwrap().unwrap();
    records.forget_name(&pool, name.as_str(), &dropped).await.unwrap();
    records.forget_route(&cell, &pool, route.value.database, route.value.stamp()).await.unwrap();

    desk.genesis_database(&database).await.unwrap();
    assert_eq!(*dispatcher.0.lock(), vec![IdClaim::Genesis]);
    assert!(records.read_named_route(&cell, name.as_str()).await.unwrap().is_none());
    assert!(records.name(&pool, name.as_str()).await.unwrap().is_none());
    let replacement = GenesisDatabase { database_id: Db(Uuid::from_u128(13)), ..database };
    assert_eq!(desk.genesis_database(&replacement).await.unwrap_err().code, crate::errors::GENESIS_DATABASE_CONFLICT);
}

#[tokio::test]
async fn genesis_refuses_a_name_and_id_born_under_another_creator() {
    let cell = Cell::new("c1");
    let pool = Pool::new("p1");
    let name = DatabaseName::parse("orders").unwrap();
    let db = Db(Uuid::from_u128(12));
    let database = GenesisDatabase {
        name: name.clone(), database_id: db, pool: pool.clone(), access: GenesisCreator::for_principal("alice"), tenant_grants: None,
    };
    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    records.create_named(&cell, db, &crate::records::NamedRecord {
        birth_access: Some(TenantAccess::restricted(rtdb_value::tenant::TenantSelectors::provision(
            rtdb_value::tenant::TenantSelector::Local {
                realm: rtdb_value::names::CellName::try_from(cell.to_string()).unwrap(), subject: "bob".to_owned(),
            }, None,
        ).unwrap())),
        ..crate::records::NamedRecord::new(name.as_str())
    }).await.unwrap();
    records.bind_name(&cell, &pool, name.as_str(), db, crate::records::RouteClaim::Claim).await.unwrap();
    let dispatcher = Arc::new(FlakyDispatcher(parking_lot::Mutex::new(Vec::new())));
    let desk = LifecycleDesk::new(cell.clone(), records.clone(), HistoryPolicy::default(), 30_000,
        Arc::new(AllowAll), dispatcher.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);

    assert_eq!(desk.genesis_database(&database).await.unwrap_err().code, crate::errors::GENESIS_DATABASE_CONFLICT);
    assert!(dispatcher.0.lock().is_empty());
    let access = records.binding(&cell, db).await.unwrap().unwrap().access;
    assert!(access.admits(Some(rtdb_value::tenant::TenantMember::Local("bob"))));
    assert!(!access.admits(Some(rtdb_value::tenant::TenantMember::Local("alice"))));
}

/// K11: a drop's deadline is the keepers' lower bound plus the bound the desk was configured with, not a default.
#[tokio::test]
async fn a_drop_carries_the_configured_legal_erasure_bound() {
    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let dispatcher = Arc::new(FlakyDispatcher(parking_lot::Mutex::new(Vec::new())));
    let bound = Duration::from_secs(90 * 86_400 + 7);
    let desk = LifecycleDesk::new(
        Cell::new("c1"), records, HistoryPolicy::default(), 30_000, Arc::new(AllowAll), dispatcher, bound,
    );
    let record = desk.drop_record(1_000, crate::records::DropOrigin::default());
    assert_eq!(record.unreadable_by_micros, 1_000 + 90 * 86_400 * 1_000_000 + 7_000_000);
    let default = i64::try_from(rtdb_history::erasure_time::LEGAL_ERASURE_BOUND.as_micros()).unwrap();
    assert_ne!(record.unreadable_by_micros, 1_000 + default, "not the default bound");
}

/// K11: the drop record is create-only, so a later change of the configured bound never moves a promised deadline.
#[tokio::test]
async fn changing_the_configured_bound_after_a_drop_keeps_that_drops_deadline() {
    let pool = Pool::new("p1");
    let db = Db(Uuid::from_u128(21));
    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let dispatcher = Arc::new(FlakyDispatcher(parking_lot::Mutex::new(Vec::new())));
    let before = LifecycleDesk::new(
        Cell::new("c1"), records.clone(), HistoryPolicy::default(), 30_000, Arc::new(AllowAll), dispatcher.clone(),
        Duration::from_secs(10 * 86_400),
    );
    let promised = before.drop_record(5_000, crate::records::DropOrigin::default());
    assert_eq!(records.record_drop(&pool, db, &promised).await.unwrap(), promised);

    let after = LifecycleDesk::new(
        Cell::new("c1"), records.clone(), HistoryPolicy::default(), 30_000, Arc::new(AllowAll), dispatcher,
        Duration::from_secs(400 * 86_400),
    );
    let retried = after.drop_record(9_000, crate::records::DropOrigin::default());
    assert_ne!(retried.unreadable_by_micros, promised.unreadable_by_micros);
    assert_eq!(records.record_drop(&pool, db, &retried).await.unwrap(), promised, "the first record answers a retry");
    assert_eq!(records.dropped(&pool, db).await.unwrap(), Some(promised));
}

#[tokio::test]
async fn a_create_claims_its_id_on_its_receipts_first_dispatch_only() {
    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
    let dispatcher = Arc::new(FlakyDispatcher(parking_lot::Mutex::new(Vec::new())));
    let desk = LifecycleDesk::new(Cell::new("c1"), records, policy, 30_000, Arc::new(AllowAll), dispatcher.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
    let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("p1") };
    let key = ReceiptKey { issued_at_millis: 1_000, principal: "alice".into(), key: "claim-1".into() };
    let request = LifecycleRequest::Create {
        audience: TenantSelectors::for_local("c1".to_owned().try_into().unwrap(), "alice", None).unwrap(),
        custody_edep: None,
        name: DatabaseName::parse("orders").unwrap(),
        pool: Pool::new("p1"),
        history_window: None,
        planned: Db(Uuid::from_u128(12)),
        class: DatabaseClass::Data,
        census: CensusRegister::ungrouped(),
    };
    desk.admit(&caller, &key, 1_000, request.clone()).await.unwrap_err();
    desk.admit(&caller, &key, 1_001, request).await.unwrap();
    assert_eq!(*dispatcher.0.lock(), vec![IdClaim::First, IdClaim::Again]);
}

#[tokio::test]
async fn desk_checks_policy_access_idempotence_and_key_conflicts() {
    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
    let dispatcher = Arc::new(CountingDispatcher(AtomicUsize::new(0)));
    let desk = LifecycleDesk::new(
        Cell::new("c1"),
        records.clone(),
        policy,
        30_000,
        Arc::new(AllowAll),
        dispatcher.clone(),
        rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
    );

    let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("p1") };
    let key = ReceiptKey { issued_at_millis: 1_000, principal: "alice".into(), key: "req-1".into() };
    let db = Db(Uuid::from_u128(10));
    let req = LifecycleRequest::Create {
        audience: TenantSelectors::for_local("c1".to_owned().try_into().unwrap(), "alice", None).unwrap(),
        custody_edep: None,
        name: DatabaseName::parse("orders").unwrap(),
        pool: Pool::new("p1"),
        history_window: Some(Duration::from_secs(7200)),
        planned: db,
        class: DatabaseClass::Data,
        census: CensusRegister::ungrouped(),
    };

    // First call dispatches once and persists the typed receipt.
    let first = desk.admit(&caller, &key, 1_000, req.clone()).await.unwrap();
    assert_eq!(dispatcher.0.load(Ordering::SeqCst), 1);

    // Retry replays the persisted typed outcome without dispatching again.
    let second = desk.admit(&caller, &key, 1_001, req).await.unwrap();
    assert_eq!(first, second);
    assert_eq!(dispatcher.0.load(Ordering::SeqCst), 1);

    // Different request under the same key conflicts.
    let conflict = LifecycleRequest::Create {
        audience: TenantSelectors::for_local("c1".to_owned().try_into().unwrap(), "alice", None).unwrap(),
        custody_edep: None,
        name: DatabaseName::parse("billing").unwrap(),
        pool: Pool::new("p1"),
        history_window: None,
        planned: Db(Uuid::from_u128(11)),
        class: DatabaseClass::Data,
        census: CensusRegister::ungrouped(),
    };
    assert_eq!(desk.admit(&caller, &key, 1_002, conflict).await.unwrap_err().code.name, "rtdb.multi/retry-conflict");

    // Window exceeding policy is refused before dispatch.
    let bad_window = LifecycleRequest::Create {
        audience: TenantSelectors::for_local("c1".to_owned().try_into().unwrap(), "alice", None).unwrap(),
        custody_edep: None,
        name: DatabaseName::parse("big").unwrap(),
        pool: Pool::new("p1"),
        history_window: Some(Duration::from_secs(90_000)),
        planned: Db(Uuid::from_u128(12)),
        class: DatabaseClass::Data,
        census: CensusRegister::ungrouped(),
    };
    let key2 = ReceiptKey { issued_at_millis: 1_002, principal: "alice".into(), key: "req-2".into() };
    assert_eq!(desk.admit(&caller, &key2, 1_002, bad_window).await.unwrap_err().code.name, "rtdb.multi/history-window");

    // Unauthorized caller is refused.
    let denied_desk = LifecycleDesk::new(
        Cell::new("c1"),
        records,
        policy,
        30_000,
        Arc::new(DenyAll),
        dispatcher,
        rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
    );
    let req3 = LifecycleRequest::Create {
        audience: TenantSelectors::for_local("c1".to_owned().try_into().unwrap(), "alice", None).unwrap(),
        custody_edep: None,
        name: DatabaseName::parse("secret").unwrap(),
        pool: Pool::new("p1"),
        history_window: None,
        planned: Db(Uuid::from_u128(13)),
        class: DatabaseClass::Data,
        census: CensusRegister::ungrouped(),
    };
    assert_eq!(denied_desk.admit(&caller, &key2, 1_002, req3).await.unwrap_err().code.name, "rtdb.auth/access-denied");
}

#[tokio::test]
async fn concurrent_retry_race_returns_the_recorded_outcome_to_both_callers() {
    use tokio::sync::Barrier;

    struct RacingDispatcher {
        calls: AtomicUsize,
        barrier: Arc<Barrier>,
    }

    #[async_trait]
    impl ActDispatcher for RacingDispatcher {
        async fn read(&self, _pool: &Pool, read: LifecycleRead) -> Result<LifecycleReadAnswer> {
            panic!("unexpected read {read:?}")
        }
        async fn dispatch(&self, pool: &Pool, act: LifecycleAct) -> Result<LifecycleOutcome> {
            let n = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
            // Wait so both concurrent retries dispatch before either finishes the receipt.
            self.barrier.wait().await;
            match act {
                LifecycleAct::Create { db, .. } => Ok(LifecycleOutcome::Created {
                    database: db,
                    writer_epoch: n as u64,
                    pool: pool.clone(),
                    birth_bytes: vec![n as u8],
                }),
                other => panic!("unexpected act {other:?}"),
            }
        }
    }

    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
    let dispatcher = Arc::new(RacingDispatcher {
        calls: AtomicUsize::new(0),
        barrier: Arc::new(Barrier::new(2)),
    });
    let desk = Arc::new(LifecycleDesk::new(
        Cell::new("c1"),
        records.clone(),
        policy,
        30_000,
        Arc::new(AllowAll),
        dispatcher.clone(),
        rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
    ));

    let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("p1") };
    let key = ReceiptKey { issued_at_millis: 2_000, principal: "alice".into(), key: "race-1".into() };
    let db = Db(Uuid::from_u128(42));
    let req = LifecycleRequest::Create {
        audience: TenantSelectors::for_local("c1".to_owned().try_into().unwrap(), "alice", None).unwrap(),
        custody_edep: None,
        name: DatabaseName::parse("orders").unwrap(),
        pool: Pool::new("p1"),
        history_window: None,
        planned: db,
        class: DatabaseClass::Data,
        census: CensusRegister::ungrouped(),
    };

    let (a, b) = tokio::join!(
        desk.admit(&caller, &key, 2_000, req.clone()),
        desk.admit(&caller, &key, 2_000, req),
    );
    let a = a.unwrap();
    let b = b.unwrap();
    assert_eq!(a, b);
    let stored = records
        .receipts()
        .read(&records.receipt_key(&Pool::new("p1"), &key).unwrap())
        .await
        .unwrap()
        .unwrap()
        .value
        .outcome
        .unwrap();
    assert_eq!(a, stored);
}

#[tokio::test]
async fn expired_key_retry_is_refused_and_not_redispatched_even_across_stale_watermark_race() {
    use bytes::Bytes;
    use rtdb_blob::{
        BlobMeta, BlobStore, CreateOutcome, ListContinuation, ListPage, NamespaceId, ReadContext, ReplaceOutcome,
        StagePayload, StorageRoot, Tag, UploadToken, error::Result as BlobResult, key::ObjectKey, memory::MemoryBlobStore,
    };
    use std::sync::atomic::AtomicBool;

    /// A provider leaf that, once armed, moves the receipt watermark right after the first receipt write lands.
    struct WatermarkRacingStore {
        inner: Arc<dyn BlobStore>,
        watermark_key: ObjectKey,
        watermark_bytes: Bytes,
        armed: AtomicBool,
    }

    impl WatermarkRacingStore {
        async fn race(&self, key: &ObjectKey) -> BlobResult<()> {
            if key.as_str().contains("/receipt/") && self.armed.swap(false, Ordering::SeqCst)
                && let CreateOutcome::Occupied = self.inner.create(&self.watermark_key, self.watermark_bytes.clone()).await?
            {
                let existing = self.inner.get_tagged(&self.watermark_key, &ReadContext::foreground()).await?.map(|(bytes, _)| bytes);
                assert_eq!(existing, Some(self.watermark_bytes.clone()), "the watermark is absent or already moved");
            }
            Ok(())
        }
    }

    #[async_trait]
    impl BlobStore for WatermarkRacingStore {
        fn namespace(&self) -> &NamespaceId { self.inner.namespace() }
        async fn create(&self, key: &ObjectKey, bytes: Bytes) -> BlobResult<CreateOutcome> {
            let outcome = self.inner.create(key, bytes).await?;
            self.race(key).await?;
            Ok(outcome)
        }
        async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> BlobResult<ReplaceOutcome> {
            let outcome = self.inner.replace(key, tag, bytes).await?;
            self.race(key).await?;
            Ok(outcome)
        }
        async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> BlobResult<bool> { self.inner.delete_tagged(key, tag).await }
        async fn read(&self, key: &ObjectKey, range: Option<std::ops::Range<u64>>, ctx: &ReadContext) -> BlobResult<Bytes> { self.inner.read(key, range, ctx).await }
        async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> BlobResult<BlobMeta> { self.inner.head(key, ctx).await }
        async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> BlobResult<Option<(Bytes, Tag)>> { self.inner.get_tagged(key, ctx).await }
        async fn list_page(&self, prefix: Option<&ObjectKey>, continuation: Option<&ListContinuation>, limit: usize, ctx: &ReadContext) -> BlobResult<ListPage> {
            self.inner.list_page(prefix, continuation, limit, ctx).await
        }
        async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> BlobResult<UploadToken> { self.inner.stage(key, payload).await }
        async fn complete(&self, token: &UploadToken) -> BlobResult<CreateOutcome> { self.inner.complete(token).await }
        async fn abort(&self, token: &UploadToken) -> BlobResult<()> { self.inner.abort(token).await }
        async fn completed(&self, token: &UploadToken) -> BlobResult<Option<BlobMeta>> { self.inner.completed(token).await }
    }

    let blob = MemoryBlobStore::new("ns-desk");
    let (plain, _) = blob.open_with_retirement(&StorageRoot::root()).unwrap();
    let seed_records = ControlRecords::new(plain.registers.clone());
    let pool = Pool::new("p1");
    let wm_key = seed_records.receipt_watermark_key(&pool).unwrap();
    let wm_bytes = Bytes::from(rtdb_store::register::encode_envelope(1, &5_000i64).unwrap());

    let (racing, _) = blob.open_decorated(&StorageRoot::root(), |inner| Arc::new(WatermarkRacingStore {
        inner,
        watermark_key: plain.registers.qualify(&ObjectKey::new(wm_key.as_str()).unwrap()).unwrap(),
        watermark_bytes: wm_bytes,
        armed: AtomicBool::new(true),
    })).unwrap();
    let records = ControlRecords::new(racing.registers);
    let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
    let dispatcher = Arc::new(CountingDispatcher(AtomicUsize::new(0)));
    let desk = LifecycleDesk::new(
        Cell::new("c1"),
        records.clone(),
        policy,
        30_000,
        Arc::new(AllowAll),
        dispatcher.clone(),
        rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
    );

    let caller = CallerScope::Pool { principal: "alice".into(), pool: pool.clone() };
    let expired_key = ReceiptKey { issued_at_millis: 4_000, principal: "alice".into(), key: "old-1".into() };
    let req = LifecycleRequest::Create {
        audience: TenantSelectors::for_local("c1".to_owned().try_into().unwrap(), "alice", None).unwrap(),
        custody_edep: None,
        name: DatabaseName::parse("orders").unwrap(),
        pool: pool.clone(),
        history_window: None,
        planned: Db(Uuid::from_u128(99)),
        class: DatabaseClass::Data,
        census: CensusRegister::ungrouped(),
    };

    // Watermark races past 4_000 after initial read and receipt create; post-create re-read
    // refuses with rtdb.multi/receipt-expired without dispatching and cleans up the receipt.
    let err = desk.admit(&caller, &expired_key, 6_000, req.clone()).await.unwrap_err();
    assert_eq!(err.code.name, "rtdb.multi/receipt-expired");
    assert_eq!(dispatcher.0.load(Ordering::SeqCst), 0);
    assert!(records.receipts().read(&records.receipt_key(&pool, &expired_key).unwrap()).await.unwrap().is_none());

    // Subsequent retry after watermark already moved past key is refused immediately.
    let err2 = desk.admit(&caller, &expired_key, 6_001, req).await.unwrap_err();
    assert_eq!(err2.code.name, "rtdb.multi/receipt-expired");
    assert_eq!(dispatcher.0.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_pool_move_replays_its_receipt_to_finish_the_source_marker_without_resealing() {
    struct MoveDispatcher(parking_lot::Mutex<Vec<(Pool, LifecycleAct)>>, ControlRecords);
    #[async_trait]
    impl ActDispatcher for MoveDispatcher {
        async fn read(&self, _pool: &Pool, read: LifecycleRead) -> Result<LifecycleReadAnswer> {
            panic!("unexpected read {read:?}")
        }
        async fn dispatch(&self, pool: &Pool, act: LifecycleAct) -> Result<LifecycleOutcome> {
            self.0.lock().push((pool.clone(), act.clone()));
            match act {
                LifecycleAct::MovePool { db, to_pool, .. } => {
                    Ok(LifecycleOutcome::Moved { database: db, to_pool, end_position: 10 })
                }
                LifecycleAct::Adopt { name, db, .. } => {
                    if let Some(name) = name {
                        self.1.bind_name(&Cell::new("c1"), pool, name.as_str(), db, crate::records::RouteClaim::Keep).await?;
                    }
                    Ok(LifecycleOutcome::Moved { database: db, to_pool: pool.clone(), end_position: 10 })
                }
                LifecycleAct::MarkMoved { name, db, to_pool } => {
                    let route = self.1.read_route(&Cell::new("c1"), db).await?.unwrap();
                    assert_eq!(route.value.pool, to_pool, "the source's name says Moved only once the route moved");
                    let mark_attempts = self.0.lock().iter()
                        .filter(|(_, act)| matches!(act, LifecycleAct::MarkMoved { .. })).count();
                    if mark_attempts == 1 {
                        return Err(Anomaly::from_code(UNAVAILABLE, "Control stopped before marking the source"));
                    }
                    if let Some(name) = name {
                        self.1.mark_name_moved(pool, name.as_str(), db, &to_pool).await?;
                    }
                    Ok(LifecycleOutcome::Moved { database: db, to_pool, end_position: 10 })
                }
                other => panic!("unexpected act {other:?}"),
            }
        }
    }

    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
    let dispatcher = Arc::new(MoveDispatcher(parking_lot::Mutex::new(Vec::new()), records.clone()));
    let desk = LifecycleDesk::new(Cell::new("c1"), records.clone(), policy, 30_000, Arc::new(AllowAll), dispatcher.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
    let db = Db(Uuid::from_u128(5));
    records.bind_name(&Cell::new("c1"), &Pool::new("p1"), "orders", db, crate::records::RouteClaim::Claim).await.unwrap();
    let request = LifecycleRequest::MovePool {
        name: Some(DatabaseName::parse("orders").unwrap()),
        from_pool: Pool::new("p1"),
        to_pool: Pool::new("p2"),
        db,
        route_generation: crate::records::RouteGeneration::FIRST,
    };
    let key = ReceiptKey { issued_at_millis: 3_000, principal: "op".into(), key: "move-1".into() };
    let caller = CallerScope::Control { principal: "op".into() };
    assert_eq!(desk.admit(&caller, &key, 3_000, request.clone()).await.unwrap_err().code, UNAVAILABLE);
    let outcome = desk.admit(&caller, &key, 3_001, request.clone()).await.unwrap();
    assert_eq!(desk.admit(&caller, &key, 3_002, request).await.unwrap(), outcome);

    assert_eq!(outcome, LifecycleOutcome::PoolMoved {
        database: db, to_pool: Pool::new("p2"), end_position: 10, route_generation: crate::records::RouteGeneration(2),
    }, "the move's receipt stamps the route generation that names the destination");
    let sent = dispatcher.0.lock().clone();
    assert_eq!(sent.len(), 4);
    assert_eq!(sent[0].0, Pool::new("p1"));
    assert!(matches!(&sent[0].1, LifecycleAct::MovePool { to_pool, .. } if *to_pool == Pool::new("p2")));
    assert_eq!(sent[1].0, Pool::new("p2"));
    assert!(matches!(&sent[1].1, LifecycleAct::Adopt { from_pool, .. } if *from_pool == Pool::new("p1")));
    assert_eq!(sent[2].0, Pool::new("p1"));
    assert!(matches!(&sent[2].1, LifecycleAct::MarkMoved { to_pool, .. } if *to_pool == Pool::new("p2")));
    assert!(matches!(&sent[3].1, LifecycleAct::MarkMoved { to_pool, .. } if *to_pool == Pool::new("p2")));
    assert_eq!(records.read_named_route(&Cell::new("c1"), "orders").await.unwrap().unwrap().value.pool, Pool::new("p2"));
    assert_eq!(
        records.name(&Pool::new("p1"), "orders").await.unwrap().unwrap().value,
        crate::records::NameRecord::Moved { db, pool: Pool::new("p2") }
    );
}

#[test]
fn the_request_fingerprint_binds_every_field_that_changes_the_act() {
    let base = LifecycleRequest::Fork {
        custody_edep: None,
        parent: DatabaseName::parse("orders").unwrap(),
        parent_db: Db(Uuid::from_u128(1)),
        cut_position: 10,
        filter: None,
        child: DatabaseName::parse("orders-copy").unwrap(),
        pool: Pool::new("p1"),
        history_window: None,
        planned: Db(Uuid::from_u128(2)),
    };
    let LifecycleRequest::Fork { parent, parent_db, filter, child, pool, history_window, planned, .. } = base.clone() else {
        unreachable!()
    };
    let moved_cut = LifecycleRequest::Fork { custody_edep: None, parent, parent_db, cut_position: 11, filter, child, pool, history_window, planned };
    assert_ne!(base.fingerprint().unwrap(), moved_cut.fingerprint().unwrap());
    assert_eq!(base.fingerprint().unwrap(), base.clone().fingerprint().unwrap());
}

#[test]
fn a_quarantine_acceptance_fingerprint_binds_the_held_seal_it_accepts() {
    let accept = |seal: &[u8]| LifecycleRequest::ClearQuarantine {
        name: DatabaseName::parse("orders").unwrap(),
        pool: Pool::new("p1"),
        db: Db(Uuid::from_u128(1)),
        seal: seal.to_vec(),
    };
    assert_ne!(accept(b"held-a").fingerprint().unwrap(), accept(b"held-b").fingerprint().unwrap());
    assert_eq!(accept(b"held-a").fingerprint().unwrap(), accept(b"held-a").fingerprint().unwrap());
}

#[test]
fn a_create_fingerprint_binds_its_database_class() {
    let data = LifecycleRequest::Create {
        audience: TenantSelectors::for_local("c1".to_owned().try_into().unwrap(), "alice", None).unwrap(),
        custody_edep: None,
        name: DatabaseName::parse("orders").unwrap(),
        pool: Pool::new("p1"),
        history_window: None,
        planned: Db(Uuid::from_u128(1)),
        class: DatabaseClass::Data,
        census: CensusRegister::ungrouped(),
    };
    let LifecycleRequest::Create { name, pool, history_window, planned, census, .. } = data.clone() else {
        unreachable!()
    };
    let ledger = LifecycleRequest::Create {
        audience: TenantSelectors::for_local("c1".to_owned().try_into().unwrap(), "alice", None).unwrap(),
        custody_edep: None,
        name: name.clone(),
        pool: pool.clone(),
        history_window,
        planned,
        class: DatabaseClass::Ledger,
        census: census.clone(),
    };
    assert_ne!(data.fingerprint().unwrap(), ledger.fingerprint().unwrap());
}

#[tokio::test]
async fn a_desk_refuses_a_fork_restore_or_declared_loss_of_a_ledger_before_any_receipt_or_dispatch() {
    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let cell = Cell::new("c1");
    let ledger = Db(Uuid::from_u128(80));
    let named = crate::records::NamedRecord { class: DatabaseClass::Ledger, ..crate::records::NamedRecord::new("journal") };
    records.create_named(&cell, ledger, &named).await.unwrap();
    let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
    let dispatcher = Arc::new(CountingDispatcher(AtomicUsize::new(0)));
    let desk = LifecycleDesk::new(cell, records.clone(), policy, 30_000, Arc::new(AllowAll), dispatcher.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
    let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("p1") };
    let journal = DatabaseName::parse("journal").unwrap();

    let fork = LifecycleRequest::Fork {
        custody_edep: None,
        parent: journal.clone(),
        parent_db: ledger,
        cut_position: 10,
        filter: None,
        child: DatabaseName::parse("journal-copy").unwrap(),
        pool: Pool::new("p1"),
        history_window: None,
        planned: Db(Uuid::from_u128(81)),
    };
    let restore = LifecycleRequest::Restore {
        custody_edep: None,
        name: journal.clone(),
        pool: Pool::new("p1"),
        db: ledger,
        target_position: 4,
        keep_as: None,
        history_window: None,
    };
    let LifecycleRequest::DeclareLost { pool, successor, history_window, evidence, .. } = declared_loss(complete_evidence()) else {
        unreachable!()
    };
    let lost = LifecycleRequest::DeclareLost { custody_edep: None, name: journal, pool, db: ledger, successor, history_window, evidence };
    for (index, request) in [fork, restore, lost].into_iter().enumerate() {
        let key = ReceiptKey { issued_at_millis: 1_000, principal: "alice".into(), key: format!("ledger-{index}") };
        let refused = desk.admit(&caller, &key, 1_000, request).await.unwrap_err();
        assert_eq!(refused.code, crate::errors::LEDGER_CLASS);
        assert!(records.receipts().read(&records.receipt_key(&Pool::new("p1"), &key).unwrap()).await.unwrap().is_none());
    }
    assert_eq!(dispatcher.0.load(Ordering::SeqCst), 0);
}

struct ReadDispatcher(parking_lot::Mutex<Vec<(Pool, LifecycleRead)>>);
#[async_trait]
impl ActDispatcher for ReadDispatcher {
    async fn dispatch(&self, _pool: &Pool, act: LifecycleAct) -> Result<LifecycleOutcome> {
        panic!("a read dispatches no act {act:?}")
    }
    async fn read(&self, pool: &Pool, read: LifecycleRead) -> Result<LifecycleReadAnswer> {
        self.0.lock().push((pool.clone(), read));
        Ok(LifecycleReadAnswer::ForkTime { lo_micros: 1, hi_micros: 2 })
    }
}

#[tokio::test]
async fn a_read_is_scoped_and_authorized_like_an_act_and_dispatched_without_a_receipt() {
    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
    let dispatcher = Arc::new(ReadDispatcher(parking_lot::Mutex::new(Vec::new())));
    let request = LifecycleReadRequest {
        name: DatabaseName::parse("orders").unwrap(),
        pool: Pool::new("p1"),
        read: LifecycleRead::ForkTime,
    };
    let desk = LifecycleDesk::new(Cell::new("c1"), records.clone(), policy, 30_000, Arc::new(AllowAll), dispatcher.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);

    let elsewhere = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("p2") };
    assert_eq!(desk.read(&elsewhere, request.clone()).await.unwrap_err().code.name, "rtdb.auth/pool-scope");
    let denied = LifecycleDesk::new(Cell::new("c1"), records.clone(), policy, 30_000, Arc::new(DenyAll), dispatcher.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
    let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("p1") };
    assert_eq!(denied.read(&caller, request.clone()).await.unwrap_err().code.name, "rtdb.auth/access-denied");
    assert!(dispatcher.0.lock().is_empty(), "a refused read reaches no node");

    let answer = desk.read(&caller, request).await.unwrap();
    assert_eq!(answer, LifecycleReadAnswer::ForkTime { lo_micros: 1, hi_micros: 2 });
    assert_eq!(*dispatcher.0.lock(), vec![(Pool::new("p1"), LifecycleRead::ForkTime)]);
}

const FIXTURE_FAMILY: &str = "desk-test/v1";

struct FixtureExtension;

impl LifecycleExtension for FixtureExtension {
    fn open(&self, order: &ExtensionPayload) -> Result<Box<dyn super::super::extension::ExtensionOrder>> {
        let (family, bytes) = order.parts();
        if family != FIXTURE_FAMILY {
            return Err(super::super::extension::unsupported());
        }
        let number = std::str::from_utf8(bytes).unwrap().parse::<u32>()
            .map_err(|error| Anomaly::from_code(crate::errors::LOSS_EVIDENCE, error.to_string()))?;
        Ok(Box::new(FixtureOrder(number)))
    }
}

struct FixtureOrder(u32);

#[async_trait]
impl super::super::extension::ExtensionOrder for FixtureOrder {
    fn verb(&self) -> LifecycleVerb {
        LifecycleVerb::Extension { family: FIXTURE_FAMILY, verb: "order" }
    }
    fn rebuilds(&self, _db: Db) -> Option<Db> { None }
    fn canonical(&self) -> Result<ExtensionPayload> {
        Ok(ExtensionPayload::new(FIXTURE_FAMILY, self.0.to_string().into_bytes()))
    }
    fn validate(&self) -> Result<()> {
        if self.0 == 0 {
            return Err(Anomaly::from_code(crate::errors::LOSS_EVIDENCE, "Zero is not an admitted fixture order"));
        }
        Ok(())
    }
    async fn execute(&self, _writer: super::super::extension::ExtensionWriter<'_>) -> Result<ExtensionPayload> {
        unreachable!("the fixture dispatcher records the transmitted act")
    }
}

struct ExtensionDispatcher(parking_lot::Mutex<Vec<LifecycleAct>>);

#[async_trait]
impl ActDispatcher for ExtensionDispatcher {
    async fn read(&self, _pool: &Pool, read: LifecycleRead) -> Result<LifecycleReadAnswer> {
        panic!("unexpected read {read:?}")
    }
    async fn dispatch(&self, _pool: &Pool, act: LifecycleAct) -> Result<LifecycleOutcome> {
        self.0.lock().push(act.clone());
        let LifecycleAct::Extension { order, .. } = act else { panic!("unexpected act {act:?}") };
        Ok(LifecycleOutcome::Extension(order))
    }
}

struct AuthorizeFixture;

#[async_trait]
impl AccessAuthorizer for AuthorizeFixture {
    async fn admits(&self, principal: &str, target: LifecycleTarget<'_>, verb: LifecycleVerb) -> Result<bool> {
        assert_eq!(target, LifecycleTarget::Name(&DatabaseName::parse("orders").unwrap()));
        assert_eq!(verb, LifecycleVerb::Extension { family: FIXTURE_FAMILY, verb: "order" });
        Ok(principal == "operator")
    }
}

#[tokio::test]
async fn an_extension_is_authorized_and_canonicalized_before_receipt_lookup() {
    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
    let dispatcher = Arc::new(ExtensionDispatcher(parking_lot::Mutex::new(Vec::new())));
    let desk = LifecycleDesk::new(Cell::new("c1"), records.clone(), policy, 30_000, Arc::new(AuthorizeFixture), dispatcher.clone(),
        rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
    let caller = CallerScope::Control { principal: "operator".into() };
    let other_caller = CallerScope::Control { principal: "other".into() };
    let pool = Pool::new("p1");
    let db = Db(Uuid::from_u128(90));
    let name = DatabaseName::parse("orders").unwrap();
    let request = |family, number: &[u8]| LifecycleRequest::Extension {
        name: name.clone(), pool: pool.clone(), db, order: ExtensionPayload::new(family, number.to_vec()),
    };
    let key = ReceiptKey { issued_at_millis: 1_000, principal: "operator".into(), key: "extension".into() };

    let unsupported = crate::errors::EXTENSION_UNSUPPORTED;
    assert_eq!(desk.admit(&caller, &key, 1_000, request(FIXTURE_FAMILY, b"1")).await.unwrap_err().code, unsupported);
    let desk = desk.with_extension(Some(&FixtureExtension));
    assert_eq!(desk.admit(&caller, &key, 1_000, request("unknown/v1", b"1")).await.unwrap_err().code, unsupported);
    assert_eq!(desk.admit(&caller, &key, 1_000, request(FIXTURE_FAMILY, b"0")).await.unwrap_err().code,
        crate::errors::LOSS_EVIDENCE);
    let stored_key = records.receipt_key(&pool, &key).unwrap();
    assert!(records.receipts().read(&stored_key).await.unwrap().is_none());

    let canonical = ExtensionPayload::new(FIXTURE_FAMILY, b"1".to_vec());
    let outcome = LifecycleOutcome::Extension(canonical.clone());
    assert_eq!(desk.admit(&caller, &key, 1_000, request(FIXTURE_FAMILY, b"01")).await.unwrap(), outcome);
    assert_eq!(desk.admit(&caller, &key, 1_001, request(FIXTURE_FAMILY, b"1")).await.unwrap(), outcome);
    assert_eq!(desk.admit(&other_caller, &key, 1_001, request(FIXTURE_FAMILY, b"1")).await.unwrap_err().code,
        crate::errors::ACCESS_DENIED);
    assert_eq!(desk.admit(&caller, &key, 1_002, request(FIXTURE_FAMILY, b"2")).await.unwrap_err().code,
        crate::errors::RETRY_CONFLICT);
    assert_eq!(*dispatcher.0.lock(), vec![LifecycleAct::Extension { name, db, order: canonical }]);
    let stored = records.receipts().read(&stored_key).await.unwrap().unwrap().value;
    assert_eq!(stored.outcome, Some(outcome));
    assert_eq!(stored.request_fingerprint, hex_digest("bb0829bc9ae83903a4aba190e9f873dea83ae1cdcc8519f02bad671ea86ff09e"));
}

fn hex_digest(hex: &str) -> [u8; 32] {
    std::array::from_fn(|index| u8::from_str_radix(&hex[2 * index..2 * index + 2], 16).unwrap())
}

fn declared_loss(evidence: LossEvidence) -> LifecycleRequest {
    LifecycleRequest::DeclareLost {
        custody_edep: None,
        name: DatabaseName::parse("orders").unwrap(),
        pool: Pool::new("p1"),
        db: Db(Uuid::from_u128(1)),
        successor: (DatabaseName::parse("orders").unwrap(), Db(Uuid::from_u128(2))),
        history_window: None,
        evidence,
    }
}

fn complete_evidence() -> LossEvidence {
    LossEvidence {
        keepers: vec![1, 2],
        terminated: vec!["i-1".into(), "i-2".into()],
        statement: "terminated by the operator".into(),
        confirmed: true,
    }
}

#[test]
fn a_declared_loss_fingerprint_binds_its_operator_evidence() {
    let base = declared_loss(complete_evidence());
    assert_eq!(base.fingerprint().unwrap(), hex_digest("e59b5f45cb4841fb9b834a61665ffd65dae06119d783f84db1724c509bb794ff"));
    let other = declared_loss(LossEvidence { statement: "another statement".into(), ..complete_evidence() });
    assert_ne!(base.fingerprint().unwrap(), other.fingerprint().unwrap());
    assert_eq!(base.fingerprint().unwrap(), base.clone().fingerprint().unwrap());
}

#[tokio::test]
async fn a_declared_loss_without_complete_evidence_is_refused_before_any_dispatch() {
    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
    let dispatcher = Arc::new(CountingDispatcher(AtomicUsize::new(0)));
    let desk = LifecycleDesk::new(Cell::new("c1"), records, policy, 30_000, Arc::new(AllowAll), dispatcher.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
    let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("p1") };
    let key = ReceiptKey { issued_at_millis: 1_000, principal: "alice".into(), key: "lost-1".into() };

    let unconfirmed = declared_loss(LossEvidence { confirmed: false, ..complete_evidence() });
    let refused = desk.admit(&caller, &key, 1_000, unconfirmed).await.unwrap_err();
    assert_eq!(refused.code.name, "rtdb.multi/loss-unconfirmed");
    assert_eq!(dispatcher.0.load(Ordering::SeqCst), 0);
}

#[test]
fn pure_receipt_step_functions_enforce_watermark_conflict_replay_and_race_winner() {
    let winner = LifecycleOutcome::Dropped { database: Db(Uuid::from_u128(1)), end_position: 5 };
    let loser = LifecycleOutcome::Dropped { database: Db(Uuid::from_u128(1)), end_position: 6 };
    let pending = ExistingReceipt { fingerprint_matches: true, outcome: None };
    let finished = ExistingReceipt { fingerprint_matches: true, outcome: Some(winner.clone()) };
    let other = ExistingReceipt { fingerprint_matches: false, outcome: None };

    assert_eq!(admit_receipt_step::<LifecycleOutcome>(100, 200, 10, 100, None), ReceiptAdmissionStep::Expired);
    assert_eq!(admit_receipt_step::<LifecycleOutcome>(250, 200, 10, 50, None), ReceiptAdmissionStep::FutureSkew);
    assert_eq!(admit_receipt_step(100, 200, 10, 50, Some(&other)), ReceiptAdmissionStep::Conflict);
    assert_eq!(admit_receipt_step(100, 200, 10, 50, Some(&finished)), ReceiptAdmissionStep::Replay(winner.clone()));
    assert_eq!(admit_receipt_step(100, 200, 10, 50, Some(&pending)), ReceiptAdmissionStep::Dispatch);

    assert_eq!(finish_receipt_step(winner.clone(), true, Some(&finished)), FinishReceiptStep::Recorded(winner.clone()));
    assert_eq!(finish_receipt_step(loser, false, Some(&finished)), FinishReceiptStep::ReplayWinner(winner));
    assert_eq!(finish_receipt_step(LifecycleOutcome::Dropped { database: Db(Uuid::from_u128(1)), end_position: 7 }, false, Some(&other)), FinishReceiptStep::Conflict);
    assert_eq!(finish_receipt_step(LifecycleOutcome::Dropped { database: Db(Uuid::from_u128(1)), end_position: 7 }, false, Some(&pending)), FinishReceiptStep::Unavailable);
}
