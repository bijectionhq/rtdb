use rtdb_cell_records::standing::ReceiptKey;
use rtdb_value::error::{BusyKind, Kind, OutcomeEffect, Retry};
use rtdb_domain::tenant::TenantSelectors;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
use uuid::Uuid;
const UNAVAILABLE: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.test/unavailable", rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable));


#[tokio::test]
async fn a_prepared_fork_is_adopted_before_its_route_and_a_stopped_attach_ends_without_its_client() {
    struct ForkDispatcher {
        records: ControlRecords,
        cell: Cell,
        source: Pool,
        destination: Pool,
        calls: parking_lot::Mutex<Vec<&'static str>>,
        stopped: std::sync::atomic::AtomicBool,
    }

    #[async_trait]
    impl ActDispatcher for ForkDispatcher {
        async fn read(&self, _: &Pool, read: LifecycleRead, _budget: &DispatchBudget) -> Result<LifecycleReadAnswer> {
            panic!("unexpected read {read:?}");
        }

        async fn dispatch(&self, pool: &Pool, act: LifecycleAct, _budget: &DispatchBudget) -> Result<LifecycleOutcome> {
            let db = act.db().unwrap();
            if !matches!(&act, LifecycleAct::MarkMoved { .. }) {
                if !matches!(&act, LifecycleAct::Attach { .. }) { assert!(self.records.read_route(&self.cell, db).await?.is_none()); }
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
                    if !self.stopped.swap(true, Ordering::SeqCst) {
                        self.calls.lock().push("the client stops");
                        return Err(Anomaly::from_code(UNAVAILABLE, "the control process stopped before the mark"));
                    }
                    self.calls.lock().push("retire source dues");
                    Ok(LifecycleOutcome::MoveMarked { database: db, to_pool })
                }
                other => panic!("unexpected act {other:?}"),
            }
        }
        async fn arm_birth(&self, _: &Pool, _: Db, _: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<()> { Ok(()) }
        async fn ended_unborn(&self, _: &Pool, _: Db) -> Result<bool> { Ok(false) }
    }

    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let cell = Cell::new("c1");
    let (source, destination) = (Pool::new("source"), Pool::new("destination"));
    let class = rtdb_cell_records::pool_class::PoolClass::parse("data").unwrap();
    let domain = rtdb_identity::issuer_records::StorageBinding::in_memory("one");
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
        fork_expires_at: None, drop_plan: None, loss_plan: None, brought_by: None, ordered_again: false,
        outcome: Some(LifecycleOutcome::Forked {
            child, parent: Db(Uuid::from_u128(1)), writer_epoch: 1, pool: source.clone(), birth_bytes: birth_bytes.clone(),
        }),
        issued_at_millis: owner.issued_at_millis,
    }).await.unwrap().unwrap();
    let dispatcher = Arc::new(ForkDispatcher {
        records: records.clone(), cell: cell.clone(), source: source.clone(), destination: destination.clone(),
        calls: parking_lot::Mutex::default(), stopped: std::sync::atomic::AtomicBool::new(false),
    });
    let desk = LifecycleDesk::new(&rtdb_effects::system::effects(), cell.clone(), records.clone(), HistoryPolicy::default(), 30_000, dispatcher.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
    let caller = CallerScope::Control { principal: owner.principal.clone() };
    let parent = Db(Uuid::from_u128(1));
    records.create_named(&cell, parent, &rtdb_cell_records::records::NamedRecord {
        birth_access: Some(TenantAccess::Open),
        ..rtdb_cell_records::records::NamedRecord::new("parent", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
    }).await.unwrap();
    let admin = TenantAccess::for_local(desk.cell().as_str().to_owned().try_into().unwrap(), "admin", rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16])).unwrap();
    records.create_named(&cell, child, &rtdb_cell_records::records::NamedRecord {
        fork_source: Some(ForkSource { parent, cut: rtdb_value::coord::TerminalCut { position: 1, time_micros: None } }),
        fork_reservation_pool: Some(source.clone()),
        preparation: Some(rtdb_cell_records::records::ForkPreparation { retry_digest: [1; 32], reservation: [3; 32], filtered: false, audience: admin.audience().digest() }),
        ..rtdb_cell_records::records::NamedRecord::new("child", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
    }).await.unwrap();
    let request = LifecycleRequest::Attach {
        source: ForkSource { parent, cut: rtdb_value::coord::TerminalCut { position: 1, time_micros: None } }, feed_key: Vec::new(),
        child, name: None, pool: source.clone(), placement: destination.clone(), reservation_receipt: owner.clone(),
        audience: rtdb_domain::tenant::TenantSelectors::for_local(desk.cell().as_str().to_owned().try_into().unwrap(), "admin", rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]), None).unwrap(), ceilings: Default::default(),
    };
    let retry = ReceiptKey { key: "attach".into(), ..owner };
    assert_eq!(desk.admit(&caller, &retry, 1_001, request.clone()).await.unwrap_err().code, UNAVAILABLE);
    let open = records.open_attaches_page(&source, None).await.unwrap().attaching;
    assert_eq!(open.iter().map(|(db, claim)| (*db, &claim.placement)).collect::<Vec<_>>(), [(child, &destination)]);
    let budget = DispatchBudget::standard(&rtdb_effects::system::monotonic());
    let AttachEnd::Published(recovered) = desk.complete_attach(&source, child, &budget).await.unwrap() else { panic!("the attach goes on") };
    assert!(records.open_attaches_page(&source, None).await.unwrap().attaching.is_empty());
    let outcome = desk.admit(&caller, &retry, 1_001, request.clone()).await.unwrap();
    assert_eq!(outcome, recovered, "a client that comes back reads what the recovery finished");
    assert_eq!(outcome, LifecycleOutcome::Created { database: child, writer_epoch: 2, pool: destination.clone(), birth_bytes });
    assert_eq!(desk.admit(&caller, &retry, 1_002, request.clone()).await.unwrap(), outcome);
    let route = records.read_route(&cell, child).await.unwrap().unwrap().value;
    assert_eq!((route.pool, route.generation), (destination, RouteGeneration::FIRST));

    records.end_fork_attach(&cell, &source, child).await.unwrap();
    for now in [0, rtdb_cell_records::records::ENDED_ATTACH_KEPT_MILLIS] {
        records.forget_ended_attach(&cell, &source, child, now).await.unwrap();
    }
    crate::lifecycle::seed_receipt_watermark(&records, &source, retry.issued_at_millis).await.unwrap();
    let attach = ReceiptKey { issued_at_millis: 1_003, key: "recover-attach".into(), ..retry };
    assert_indeterminate_expiry(&desk.admit(&caller, &attach, 1_003, request).await.unwrap_err());
    assert_eq!(*dispatcher.calls.lock(), [
        "seal source", "adopt destination", "publish", "the client stops", "publish", "retire source dues",
    ]);
}

/// What the source does when the head of a prepared fork is asked to move.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ForkSourceDoes { Moves, EndsFork, Refuses }

/// The nodes of a prepared fork's two pools.
struct ForkNodes {
    records: ControlRecords,
    cell: Cell,
    source_does: ForkSourceDoes,
}

#[async_trait]
impl ActDispatcher for ForkNodes {
    async fn read(&self, _: &Pool, read: LifecycleRead, _budget: &DispatchBudget) -> Result<LifecycleReadAnswer> {
        panic!("unexpected read {read:?}");
    }

    async fn dispatch(&self, pool: &Pool, act: LifecycleAct, _budget: &DispatchBudget) -> Result<LifecycleOutcome> {
        let db = act.db().unwrap();
        match act {
            LifecycleAct::MovePool { .. } if self.source_does == ForkSourceDoes::Refuses =>
                Err(Anomaly::from_code(Kind::Busy(BusyKind::Busy).code(), "the source has no room")),
            LifecycleAct::MovePool { .. } if self.source_does == ForkSourceDoes::EndsFork => {
                self.records.end_fork_attach(&self.cell, pool, db).await?;
                // Another process that carries the same attach reserved for it before it read the end.
                self.records.reserve_birth_pool(&self.cell, &Pool::new("destination"), db).await?;
                Err(Anomaly::from_code(rtdb_cell_records::errors::MOVE_CONFLICT, "the fork ended"))
            }
            LifecycleAct::MovePool { to_pool, .. } => Ok(LifecycleOutcome::Moved { database: db, to_pool, end_position: 8 }),
            LifecycleAct::Adopt { .. } => Ok(LifecycleOutcome::Moved { database: db, to_pool: pool.clone(), end_position: 8 }),
            LifecycleAct::Attach { name: Some(name), .. } => {
                self.records.bind_name(&self.cell, pool, name.as_str(), db, rtdb_cell_records::records::RouteClaim::Claim).await?;
                Ok(LifecycleOutcome::Created { database: db, writer_epoch: 2, pool: pool.clone(), birth_bytes: Vec::new() })
            }
            LifecycleAct::MarkMoved { to_pool, .. } => Ok(LifecycleOutcome::MoveMarked { database: db, to_pool }),
            other => panic!("unexpected act {other:?}"),
        }
    }
    async fn arm_birth(&self, _: &Pool, _: Db, _: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<()> { Ok(()) }
    async fn ended_unborn(&self, _: &Pool, _: Db) -> Result<bool> { Ok(false) }
}

/// A desk with a fork of `db 1` that is prepared in `source`, and the attach of it under a name.
async fn prepared_fork(source_does: ForkSourceDoes) -> (LifecycleDesk, ControlRecords, impl Fn(&str) -> LifecycleRequest) {
    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let cell = Cell::new("c1");
    let (source, destination) = (Pool::new("source"), Pool::new("destination"));
    let class = rtdb_cell_records::pool_class::PoolClass::parse("data").unwrap();
    let domain = rtdb_identity::issuer_records::StorageBinding::in_memory("one");
    for pool in [&source, &destination] {
        records.bind_pool_domain(pool, &domain).await.unwrap();
        records.bind_pool_class(pool, &class).await.unwrap();
    }
    let (parent, child) = (Db(Uuid::from_u128(1)), Db(Uuid::from_u128(2)));
    let owner = ReceiptKey { issued_at_millis: 1_000, principal: "admin".into(), key: "prepare".into() };
    records.begin_receipt(&source, &owner, &ReceiptRecord {
        request_fingerprint: [0; 32],
        planned: Some(child),
        fork_expires_at: None, drop_plan: None, loss_plan: None, brought_by: None, ordered_again: false,
        outcome: Some(LifecycleOutcome::Forked { child, parent, writer_epoch: 1, pool: source.clone(), birth_bytes: Vec::new() }),
        issued_at_millis: owner.issued_at_millis,
    }).await.unwrap().unwrap();
    let statement = rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap();
    records.create_named(&cell, parent, &rtdb_cell_records::records::NamedRecord {
        birth_access: Some(TenantAccess::Open),
        ..rtdb_cell_records::records::NamedRecord::new("parent", statement)
    }).await.unwrap();
    let account = rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]);
    let admin = TenantAccess::for_local("c1".to_owned().try_into().unwrap(), "admin", account).unwrap();
    records.create_named(&cell, child, &rtdb_cell_records::records::NamedRecord {
        fork_source: Some(ForkSource { parent, cut: rtdb_value::coord::TerminalCut { position: 1, time_micros: None } }),
        fork_reservation_pool: Some(source.clone()),
        preparation: Some(rtdb_cell_records::records::ForkPreparation { retry_digest: [1; 32], reservation: [3; 32], filtered: false, audience: admin.audience().digest() }),
        ..rtdb_cell_records::records::NamedRecord::new("child", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
    }).await.unwrap();
    let nodes = Arc::new(ForkNodes { records: records.clone(), cell: cell.clone(), source_does });
    let desk = LifecycleDesk::new(&rtdb_effects::system::effects(), cell, records.clone(), HistoryPolicy::default(), 30_000,
        nodes, rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
    let attach = move |name: &str| LifecycleRequest::Attach {
        source: ForkSource { parent, cut: rtdb_value::coord::TerminalCut { position: 1, time_micros: None } }, feed_key: Vec::new(),
        child, name: Some(DatabaseName::parse(name).unwrap()), pool: source.clone(), placement: destination.clone(),
        reservation_receipt: owner.clone(),
        audience: rtdb_domain::tenant::TenantSelectors::for_local(
            "c1".to_owned().try_into().unwrap(), "admin", rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]), None,
        ).unwrap(),
        ceilings: Default::default(),
    };
    (desk, records, attach)
}

/// The control process makes one receipt key from the fork's reservation, so every attach of the fork comes under it.
fn attach_order() -> (CallerScope, ReceiptKey) {
    (CallerScope::Control { principal: "admin".into() },
     ReceiptKey { issued_at_millis: 1_000, principal: "admin".into(), key: "attach-prepare".into() })
}

#[tokio::test]
async fn a_fork_whose_name_was_taken_attaches_under_another_one_with_the_same_reservation() {
    let (desk, records, attach) = prepared_fork(ForkSourceDoes::Moves).await;
    let (caller, order) = attach_order();
    records.reserve_create_name(desk.cell(), &Pool::new("destination"), "taken", Db(Uuid::from_u128(9))).await.unwrap();
    for first in [true, false] {
        let refused = desk.admit(&caller, &order, 1_001, attach("taken")).await.unwrap_err();
        assert_eq!((refused.code.clone(), refused.effect(), refused.is_without_effect()),
            (rtdb_cell_records::errors::NAME_TAKEN, OutcomeEffect::NotApplied, first), "the claim went with the name");
    }
    let created = desk.admit(&caller, &order, 1_002, attach("free")).await.unwrap();
    assert!(matches!(&created, LifecycleOutcome::Created { pool, .. } if *pool == Pool::new("destination")));
    assert_eq!(desk.admit(&caller, &order, 1_003, attach("free")).await.unwrap(), created);
    assert_eq!(desk.admit(&caller, &order, 1_004, attach("other")).await.unwrap_err().code, rtdb_cell_records::errors::RETRY_CONFLICT);
}

/// (Unrun.) The claim stands and Control goes on with it, so the first caller may not hear that nothing was recorded.
#[tokio::test]
async fn an_attach_that_fails_behind_its_claim_is_open_and_one_without_a_claim_is_not() {
    let (desk, records, attach) = prepared_fork(ForkSourceDoes::Refuses).await;
    let (caller, order) = attach_order();
    let source = Pool::new("source");
    let refused = desk.admit(&caller, &order, 1_001, attach("fork")).await.unwrap_err();
    assert_eq!((refused.effect(), refused.is_without_effect()), (OutcomeEffect::MayHaveApplied, false));
    assert_eq!(records.open_attaches_page(&source, None).await.unwrap().attaching.len(), 1);

    // The receipt went and the process stopped. The claim says that the attach goes on.
    let key = records.receipt_key(&source, &order).unwrap();
    let receipt = records.receipts().read(&key).await.unwrap().unwrap().value;
    records.delete_unfinished_receipt(&source, &order, receipt.request_fingerprint).await.unwrap();
    assert!(!desk.admit(&caller, &order, 1_002, attach("fork")).await.unwrap_err().is_without_effect());
}

/// (Unrun.) The order is done when its receipt turns out to be another request's.
#[tokio::test]
async fn an_order_that_is_done_is_never_told_as_not_applied() {
    use super::admission::ReceiptClaim;

    let pool = Pool::new("p1");
    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let desk = LifecycleDesk::new(&rtdb_effects::system::effects(), Cell::new("c1"), records.clone(), HistoryPolicy::default(), 30_000,
        Arc::new(CountingDispatcher(AtomicUsize::new(0))), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
    let key = ReceiptKey { issued_at_millis: 1_000, principal: "caller".into(), key: "done".into() };
    let refused = desk.with_receipt(&pool, &key, 1_000, [7; 32], ReceiptHome::Pool, ReceiptClaim::Ordinary(None), |_, _| async {
        records.delete_unfinished_receipt(&pool, &key, [7; 32]).await?;
        records.begin_receipt(&pool, &key, &ReceiptRecord {
            request_fingerprint: [8; 32], planned: None, fork_expires_at: None, drop_plan: None, loss_plan: None, brought_by: None, ordered_again: false,
            outcome: None, issued_at_millis: key.issued_at_millis,
        }).await?.unwrap();
        Ok(LifecycleOutcome::PoolRetired { pool: pool.clone(), position: rtdb_cell_records::records::RoutePosition(1) })
    }).await.unwrap_err();
    assert_eq!((refused.code.clone(), refused.effect(), refused.is_without_effect()),
        (rtdb_cell_records::errors::RETRY_CONFLICT, OutcomeEffect::MayHaveApplied, false));
}

/// (Unrun.) Two sends of one order run at once. The first is refused for certain, but the second may do it.
#[tokio::test]
async fn an_attempt_speaks_for_its_key_only_while_it_is_alone() {
    use super::admission::ReceiptClaim;

    let pool = Pool::new("p1");
    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let desk = LifecycleDesk::new(&rtdb_effects::system::effects(), Cell::new("c1"), records.clone(), HistoryPolicy::default(), 30_000,
        Arc::new(CountingDispatcher(AtomicUsize::new(0))), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
    let busy = || Err(Anomaly::from_code(rtdb_cell_records::errors::RETRY_CONFLICT, "refused before any write"));
    for (name, beside) in [("alone", false), ("beside", true)] {
        let key = ReceiptKey { issued_at_millis: 1_000, principal: "caller".into(), key: name.into() };
        let refused = desk.with_receipt(&pool, &key, 1_000, [7; 32], ReceiptHome::Pool, ReceiptClaim::Ordinary(None), |_, _| async {
            if beside {
                let second = desk.with_receipt(&pool, &key, 1_000, [7; 32], ReceiptHome::Pool, ReceiptClaim::Ordinary(None),
                    |_, _| async { busy() }).await.unwrap_err();
                assert!(!second.is_without_effect());
            }
            busy()
        }).await.unwrap_err();
        assert_eq!(refused.is_without_effect(), !beside, "{name}");
    }
}

#[tokio::test]
async fn an_attach_whose_fork_ended_leaves_no_reservation() {
    let (desk, records, attach) = prepared_fork(ForkSourceDoes::EndsFork).await;
    let (caller, order) = attach_order();
    let child = Db(Uuid::from_u128(2));
    for _ in 0..2 {
        let refused = desk.admit(&caller, &order, 1_001, attach("fork")).await.unwrap_err();
        assert_eq!((refused.code.clone(), refused.is_without_effect()), (rtdb_cell_records::errors::FORK_DISCARD_SELECTED, false),
            "the recovery can have published the fork before it ended");
        assert!(records.birth_pool(desk.cell(), child).await.unwrap().is_none());
    }
    records.reserve_create_name(desk.cell(), &Pool::new("destination"), "fork", Db(Uuid::from_u128(9))).await.unwrap();
}


#[tokio::test]
async fn an_attach_of_a_fork_that_expired_did_nothing_on_every_repeat() {
    use rtdb_cell_records::errors::{FORK_DISCARD_SELECTED, FORK_RESERVATION_MISSING};

    let (desk, records, attach) = prepared_fork(ForkSourceDoes::Moves).await;
    let (caller, order) = attach_order();
    let (source, child) = (Pool::new("source"), Db(Uuid::from_u128(2)));
    records.reserve_create_name(desk.cell(), &Pool::new("destination"), "taken", Db(Uuid::from_u128(9))).await.unwrap();
    desk.admit(&caller, &order, 1_001, attach("taken")).await.unwrap_err();
    records.put_fork_disposition(&source, child, None, &ForkDisposition::Expired).await.unwrap();
    for _ in 0..2 {
        let refused = desk.admit(&caller, &order, 1_002, attach("taken")).await.unwrap_err();
        assert_eq!((refused.code.clone(), refused.is_without_effect()), (FORK_DISCARD_SELECTED, true));
    }

    let unknown = ReceiptKey { key: "attach-unknown".into(), ..order };
    let refused = desk.admit(&caller, &unknown, 1_003, under("unknown", attach("fork"))).await.unwrap_err();
    assert_eq!(refused.code, FORK_RESERVATION_MISSING, "another reservation hears nothing of the end");
}

#[tokio::test]
async fn an_attach_of_a_fork_that_is_not_prepared_waits_for_its_expiry_and_not_for_its_key() {
    use rtdb_cell_records::errors::{FORK_BIRTH_PENDING, FORK_DISCARD_SELECTED};

    let (desk, records, attach) = prepared_fork(ForkSourceDoes::Moves).await;
    let (caller, order) = attach_order();
    let (source, child) = (Pool::new("source"), Db(Uuid::from_u128(2)));
    let reservation = ReceiptKey { key: "late".into(), ..order.clone() };
    records.begin_receipt(&source, &reservation, &ReceiptRecord {
        request_fingerprint: [0; 32], planned: Some(child), fork_expires_at: Some(9_000), drop_plan: None, loss_plan: None,
        brought_by: None, ordered_again: false, outcome: None, issued_at_millis: reservation.issued_at_millis,
    }).await.unwrap().unwrap();
    let order = ReceiptKey { key: "attach-late".into(), ..order };
    let ask = async || desk.admit(&caller, &order, 1_001, under("late", attach("fork"))).await.unwrap_err();

    assert_eq!(ask().await.code, FORK_BIRTH_PENDING);
    assert!(records.fork_disposition(&source, child).await.unwrap().is_none(), "nothing was claimed");
    records.put_fork_disposition(&source, child, None, &ForkDisposition::Expired).await.unwrap();
    let refused = ask().await;
    assert_eq!((refused.code.clone(), refused.is_without_effect()), (FORK_DISCARD_SELECTED, true));
}

#[tokio::test]
async fn an_attach_whose_forked_child_was_disposed_of_claims_nothing() {
    let (desk, records, attach) = prepared_fork(ForkSourceDoes::Moves).await;
    let (caller, order) = attach_order();
    let child = Db(Uuid::from_u128(2));
    records.forget_named(desk.cell(), child).await.unwrap();
    assert_eq!(desk.admit(&caller, &order, 1_001, attach("fork")).await.unwrap_err().code, rtdb_cell_records::errors::FORK_DISCARD_SELECTED);
    assert!(records.fork_disposition(&Pool::new("source"), child).await.unwrap().is_none());
}

/// `request` under the reservation `key`.
fn under(key: &str, mut request: LifecycleRequest) -> LifecycleRequest {
    let LifecycleRequest::Attach { reservation_receipt, .. } = &mut request else { panic!("no attach") };
    reservation_receipt.key = key.into();
    request
}

struct CountingDispatcher(AtomicUsize);
#[async_trait]
impl ActDispatcher for CountingDispatcher {
    async fn read(&self, _pool: &Pool, read: LifecycleRead, _budget: &DispatchBudget) -> Result<LifecycleReadAnswer> {
        panic!("unexpected read {read:?}")
    }
    async fn dispatch(&self, pool: &Pool, act: LifecycleAct, _budget: &DispatchBudget) -> Result<LifecycleOutcome> {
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
    async fn arm_birth(&self, _: &Pool, _: Db, _: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<()> { Ok(()) }
    async fn ended_unborn(&self, _: &Pool, _: Db) -> Result<bool> { Ok(false) }
}

struct FlakyDispatcher(parking_lot::Mutex<Vec<IdClaim>>);
#[async_trait]
impl ActDispatcher for FlakyDispatcher {
    async fn dispatch(&self, pool: &Pool, act: LifecycleAct, _budget: &DispatchBudget) -> Result<LifecycleOutcome> {
        let LifecycleAct::Create { db, claim, .. } = act else { panic!("unexpected act {act:?}") };
        let mut claims = self.0.lock();
        claims.push(claim);
        if claims.len() == 1 {
            return Err(Anomaly::from_code(UNAVAILABLE, "the first attempt's answer was lost"));
        }
        Ok(LifecycleOutcome::Created { database: db, writer_epoch: 1, pool: pool.clone(), birth_bytes: Vec::new() })
    }
    async fn read(&self, _pool: &Pool, read: LifecycleRead, _budget: &DispatchBudget) -> Result<LifecycleReadAnswer> {
        panic!("unexpected read {read:?}")
    }
    async fn arm_birth(&self, _: &Pool, _: Db, _: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<()> { Ok(()) }
    async fn ended_unborn(&self, _: &Pool, _: Db) -> Result<bool> { Ok(false) }
}

#[tokio::test]
async fn a_lost_dispatch_reply_reopens_the_matching_original_receipt() {
    use super::admission::ReceiptClaim;

    let pool = Pool::new("p1");
    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let desk = LifecycleDesk::new(&rtdb_effects::system::effects(), Cell::new("c1"), records, HistoryPolicy::default(), 30_000,
        Arc::new(CountingDispatcher(AtomicUsize::new(0))), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
    let key = ReceiptKey { issued_at_millis: 1_000, principal: "caller".into(), key: "original".into() };
    let fingerprint = [7; 32];
    let expected = LifecycleOutcome::PoolRetired { pool: pool.clone(), position: rtdb_cell_records::records::RoutePosition(1) };

    let answer = desk.with_receipt(&pool, &key, 1_000, fingerprint, ReceiptHome::Pool, ReceiptClaim::Ordinary(None), |_, _| async {
        desk.complete_receipt(&pool, &key, 1_000, fingerprint, expected.clone()).await.unwrap();
        Err(crate::lifecycle::dispatch_unavailable().with_prior_use_unknown())
    }).await.unwrap();
    assert_eq!(answer, expected);
}

#[tokio::test]
async fn pool_retirement_retries_share_one_receipt_and_closure() {
    let cell = Cell::new("c1");
    let pool = Pool::new("p1");
    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let dispatcher = Arc::new(CountingDispatcher(AtomicUsize::new(0)));
    let desk = LifecycleDesk::new(&rtdb_effects::system::effects(), cell.clone(), records.clone(), HistoryPolicy::default(), 30_000,
        dispatcher.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
    let id = rtdb_cell_records::records::RetryId::new("retire-pool:caller", b"one");
    let key = ReceiptKey { issued_at_millis: 1_000, principal: id.principal, key: id.key };

    let expected = LifecycleOutcome::PoolRetired { pool: pool.clone(), position: rtdb_cell_records::records::RoutePosition(2) };
    let first_budget = DispatchBudget::standard(&desk.monotonic);
    let retry_budget = DispatchBudget::standard(&desk.monotonic);
    let (first, retry) = futures::join!(
        desk.retire_pool(pool.clone(), PoolRetirement::RetireIfEmpty, &key, 1_000, &first_budget),
        desk.retire_pool(pool.clone(), PoolRetirement::RetireIfEmpty, &key, 1_001, &retry_budget),
    );
    assert_eq!(first.unwrap(), expected);
    assert_eq!(retry.unwrap(), expected);
    use rtdb_cell_records::records::{RouteChanges, RoutePosition};
    let RouteChanges::Page(events) = records.route_changes(&cell, &pool, RoutePosition::ORIGIN, 8).await.unwrap()
        else { panic!("expected the retirement events") };
    assert_eq!(events.iter().map(|event| event.position).collect::<Vec<_>>(), vec![RoutePosition(1), RoutePosition(2)], "the drain and the closure");
    assert_eq!(dispatcher.0.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn genesis_finishes_a_lost_reply_and_never_recreates_a_disposed_name() {
    let cell = Cell::new("c1");
    let pool = Pool::new("p1");
    let name = DatabaseName::parse("genesis.cell.indexer").unwrap();
    let db = Db(Uuid::from_u128(12));
    let database = GenesisDatabase { statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(), name: name.clone(), database_id: db, pool: pool.clone(), access: GenesisCreator::for_account("rtdb", rtdb_domain::tenant::AccountIncarnation::ROOT), stale_work_bound_micros: None, tenant_grants: None, explicit_ceilings: Default::default() };
    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let dispatcher = Arc::new(FlakyDispatcher(parking_lot::Mutex::new(Vec::new())));
    let desk = LifecycleDesk::new(&rtdb_effects::system::effects(), cell.clone(), records.clone(), HistoryPolicy::default(), 30_000,
        dispatcher.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
    assert_eq!(desk.genesis_database(&database).await.unwrap_err().code, UNAVAILABLE);
    records.create_named(&cell, db, &rtdb_cell_records::records::NamedRecord {
        birth_access: Some(database.birth_access(&cell).unwrap()),
        ..rtdb_cell_records::records::NamedRecord::new(name.as_str(), rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
    }).await.unwrap();
    let birth = records.named(&cell, db).await.unwrap().unwrap().value;
    assert_eq!(GenesisDatabase::awaited_in(&records, &cell, db, &birth).await.unwrap(), Some(pool.clone()), "the timer leaves it to genesis");
    assert_eq!(GenesisDatabase::awaited_in(&records, &cell, Db(Uuid::from_u128(13)), &birth).await.unwrap(), None);
    let mut successor = birth.clone();
    successor.succeeds = Some(Db(Uuid::from_u128(11)));
    assert_eq!(GenesisDatabase::awaited_in(&records, &cell, db, &successor).await.unwrap(), None);
    let mut other_statement = birth.clone();
    other_statement.statement = Some(rtdb_history::lineage::BirthStatement::new([0x5b; 32]).unwrap());
    assert_eq!(GenesisDatabase::awaited_in(&records, &cell, db, &other_statement).await.unwrap(), None);
    records.bind_name(&cell, &pool, name.as_str(), db, rtdb_cell_records::records::RouteClaim::Claim).await.unwrap();
    desk.genesis_database(&database).await.unwrap();
    let birth = records.named(&cell, db).await.unwrap().unwrap().value;
    assert_eq!(GenesisDatabase::awaited_in(&records, &cell, db, &birth).await.unwrap(), None, "genesis finished");
    let route = records.read_named_route(&cell, name.as_str()).await.unwrap().unwrap();
    records.drop_name(&pool, name.as_str(), db).await.unwrap();
    let dropped = records.name(&pool, name.as_str()).await.unwrap().unwrap();
    records.forget_name(&pool, name.as_str(), &dropped).await.unwrap();
    records.forget_route(&cell, &pool, route.value.database, route.value.stamp()).await.unwrap();

    desk.genesis_database(&database).await.unwrap();
    assert_eq!(*dispatcher.0.lock(), vec![IdClaim::Genesis]);
    assert!(records.read_named_route(&cell, name.as_str()).await.unwrap().is_none());
    assert!(records.name(&pool, name.as_str()).await.unwrap().is_none());
    let changed = GenesisDatabase { stale_work_bound_micros: Some(0), ..database.clone() };
    assert_eq!(desk.genesis_database(&changed).await.unwrap_err().code, rtdb_cell_records::errors::GENESIS_DATABASE_CONFLICT);
    let replacement = GenesisDatabase { database_id: Db(Uuid::from_u128(13)), ..database };
    assert_eq!(desk.genesis_database(&replacement).await.unwrap_err().code, rtdb_cell_records::errors::GENESIS_DATABASE_CONFLICT);
}

#[tokio::test]
async fn genesis_refuses_a_name_and_id_born_under_another_creator() {
    let cell = Cell::new("c1");
    let pool = Pool::new("p1");
    let name = DatabaseName::parse("orders").unwrap();
    let db = Db(Uuid::from_u128(12));
    let database = GenesisDatabase {
        statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
        name: name.clone(), database_id: db, pool: pool.clone(), access: GenesisCreator::for_account("alice", rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16])), stale_work_bound_micros: None, tenant_grants: None,
        explicit_ceilings: Default::default(),
    };
    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    records.create_named(&cell, db, &rtdb_cell_records::records::NamedRecord {
        birth_access: Some(TenantAccess::restricted(rtdb_domain::tenant::TenantSelectors::provision(
            rtdb_domain::tenant::TenantSelector::Local {
                realm: rtdb_domain::names::CellName::try_from(cell.to_string()).unwrap(), subject: "bob".to_owned(),
                incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]),
            }, None,
        ).unwrap(), Default::default())),
        ..rtdb_cell_records::records::NamedRecord::new(name.as_str(), rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
    }).await.unwrap();
    records.bind_name(&cell, &pool, name.as_str(), db, rtdb_cell_records::records::RouteClaim::Claim).await.unwrap();
    let dispatcher = Arc::new(FlakyDispatcher(parking_lot::Mutex::new(Vec::new())));
    let desk = LifecycleDesk::new(&rtdb_effects::system::effects(), cell.clone(), records.clone(), HistoryPolicy::default(), 30_000,
        dispatcher.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);

    assert_eq!(desk.genesis_database(&database).await.unwrap_err().code, rtdb_cell_records::errors::GENESIS_DATABASE_CONFLICT);
    assert!(dispatcher.0.lock().is_empty());
    let access = records.binding(&cell, db).await.unwrap().unwrap().access;
    assert!(access.admits(Some(rtdb_domain::tenant::TenantMember::Local { subject: "bob", incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) })));
    assert!(!access.admits(Some(rtdb_domain::tenant::TenantMember::Local { subject: "alice", incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) })));
}

/// K11: a drop's deadline is the keepers' lower bound plus the bound the desk was configured with, not a default.
#[tokio::test]
async fn a_drop_carries_the_configured_legal_erasure_bound() {
    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let dispatcher = Arc::new(FlakyDispatcher(parking_lot::Mutex::new(Vec::new())));
    let bound = Duration::from_secs(90 * 86_400 + 7);
    let desk = LifecycleDesk::new(
        &rtdb_effects::system::effects(),
        Cell::new("c1"), records, HistoryPolicy::default(), 30_000, dispatcher, bound,
    );
    let record = desk.drop_record(1_000, rtdb_cell_records::records::DropOrigin::default(), rtdb_cell_records::records::DropBasis::Unbound, Default::default()).unwrap();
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
        &rtdb_effects::system::effects(),
        Cell::new("c1"), records.clone(), HistoryPolicy::default(), 30_000, dispatcher.clone(),
        Duration::from_secs(10 * 86_400),
    );
    let promised = before.drop_record(5_000, rtdb_cell_records::records::DropOrigin::default(), rtdb_cell_records::records::DropBasis::Unbound, Default::default()).unwrap();
    assert_eq!(records.record_drop(&pool, db, &promised).await.unwrap(), promised);

    let after = LifecycleDesk::new(
        &rtdb_effects::system::effects(),
        Cell::new("c1"), records.clone(), HistoryPolicy::default(), 30_000, dispatcher,
        Duration::from_secs(400 * 86_400),
    );
    let retried = after.drop_record(9_000, rtdb_cell_records::records::DropOrigin::default(), rtdb_cell_records::records::DropBasis::Unbound, Default::default()).unwrap();
    assert_ne!(retried.unreadable_by_micros, promised.unreadable_by_micros);
    assert_eq!(records.record_drop(&pool, db, &retried).await.unwrap(), promised, "the first record answers a retry");
    assert_eq!(records.dropped(&pool, db).await.unwrap(), Some(promised));
}

#[tokio::test]
async fn a_create_claims_its_id_on_its_receipts_first_dispatch_only() {
    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
    let dispatcher = Arc::new(FlakyDispatcher(parking_lot::Mutex::new(Vec::new())));
    let desk = LifecycleDesk::new(&rtdb_effects::system::effects(), Cell::new("c1"), records, policy, 30_000, dispatcher.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
    let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("p1") };
    let key = ReceiptKey { issued_at_millis: 1_000, principal: "alice".into(), key: "claim-1".into() };
    let request = LifecycleRequest::Create {
        statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
        founder: FounderProvision::Declare { stale_work_bound_micros: Some(30), id_chosen: false },
        audience: TenantSelectors::for_local("c1".to_owned().try_into().unwrap(), "alice", rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]), None).unwrap(),
        custody_edep: None,
        name: DatabaseName::parse("orders").unwrap(),
        pool: Pool::new("p1"),
        history_window: None,
        planned: Db(Uuid::from_u128(12)),
        custody: rtdb_history::disposal::Custody::Standalone, lineage_policy: LineagePolicy::Mutable,
        census: CensusRegister::ungrouped(), ceilings: Default::default(),
    };
    desk.admit(&caller, &key, 1_000, request.clone()).await.unwrap_err();
    let mut changed = request.clone();
    let LifecycleRequest::Create { founder, .. } = &mut changed else { unreachable!() };
    *founder = FounderProvision::Declare { stale_work_bound_micros: Some(40), id_chosen: false };
    assert_eq!(desk.admit(&caller, &key, 1_001, changed).await.unwrap_err().code, rtdb_cell_records::errors::RETRY_CONFLICT);
    let mut restated = request.clone();
    let LifecycleRequest::Create { statement, .. } = &mut restated else { unreachable!() };
    *statement = rtdb_history::lineage::BirthStatement::new([0x5b; 32]).unwrap();
    assert_eq!(desk.admit(&caller, &key, 1_001, restated).await.unwrap_err().code, rtdb_cell_records::errors::RETRY_CONFLICT,
        "a replay never changes what the birth states");
    desk.admit(&caller, &key, 1_001, request).await.unwrap();
    assert_eq!(*dispatcher.0.lock(), vec![IdClaim::First, IdClaim::Again]);
}

#[tokio::test]
async fn the_caller_that_reserved_a_birth_continues_it_under_a_later_key() {
    use rtdb_cell_records::records::{NamedRecord, Provisioned, RetryId};

    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
    let dispatcher = Arc::new(FlakyDispatcher(parking_lot::Mutex::new(Vec::new())));
    let desk = LifecycleDesk::new(&rtdb_effects::system::effects(), Cell::new("c1"), records.clone(), policy, 30_000, dispatcher.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
    let db = Db(Uuid::from_u128(13));
    let provision = Provisioned {
        owner: RetryId::new("alice", b"monday"), request: "aa".into(), pool: Pool::new("p1"), stale_work_bound_micros: None, held_until_micros: Some(1),
    };
    records.create_named(&Cell::new("c1"), db, &NamedRecord {
        provisioned: Some(provision.clone()),
        ..NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
    }).await.unwrap();
    let request = |provision: &Provisioned| LifecycleRequest::Create {
        statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
        founder: FounderProvision::Reserved(provision.clone()),
        audience: TenantSelectors::for_local("c1".to_owned().try_into().unwrap(), "alice", rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]), None).unwrap(),
        custody_edep: None,
        name: DatabaseName::parse("orders").unwrap(),
        pool: Pool::new("p1"),
        history_window: None,
        planned: db,
        custody: rtdb_history::disposal::Custody::Standalone, lineage_policy: LineagePolicy::Mutable,
        census: CensusRegister::ungrouped(), ceilings: Default::default(),
    };
    let key = |principal: &str, key: &str| ReceiptKey { issued_at_millis: 1_000, principal: principal.into(), key: key.into() };
    let alice = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("p1") };
    let bob = CallerScope::Pool { principal: "bob".into(), pool: Pool::new("p1") };

    desk.admit(&alice, &key("alice", "monday"), 1_000, request(&provision)).await.unwrap_err();
    let taken = desk.admit(&bob, &key("bob", "wednesday"), 1_000, request(&provision)).await.unwrap_err();
    assert_eq!(taken.code, rtdb_cell_records::errors::CLAIMED_ID_TAKEN, "another caller continues nothing");
    desk.admit(&alice, &key("alice", "wednesday"), 1_000, request(&provision)).await.unwrap();
    assert_eq!(*dispatcher.0.lock(), vec![IdClaim::First, IdClaim::Again], "a fresh key of the same birth claims nothing anew");

    let planned = Provisioned { held_until_micros: None, ..provision };
    assert!(planned.owned_by(&RetryId::new("alice", b"monday")));
    assert!(!planned.owned_by(&RetryId::new("alice", b"wednesday")), "nobody asks again for an id that the attempt planned");
}

/// A pool that bears nothing and has fenced every id that the flag covers.
struct FencedPool(std::sync::atomic::AtomicBool);
#[async_trait]
impl ActDispatcher for FencedPool {
    async fn ended_unborn(&self, _pool: &Pool, _db: Db) -> Result<bool> { Ok(self.0.load(Ordering::SeqCst)) }
    async fn dispatch(&self, _pool: &Pool, _act: LifecycleAct, _budget: &DispatchBudget) -> Result<LifecycleOutcome> {
        Err(Anomaly::from_code(rtdb_cell_records::errors::PLANNED_ENDED, "the id is spent"))
    }
    async fn read(&self, _pool: &Pool, read: LifecycleRead, _budget: &DispatchBudget) -> Result<LifecycleReadAnswer> {
        panic!("unexpected read {read:?}")
    }
    async fn arm_birth(&self, _: &Pool, _: Db, _: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<()> { Ok(()) }
}

#[tokio::test]
async fn a_birth_that_ended_unborn_says_so_to_its_own_caller_alone_before_and_after_disposal() {
    use rtdb_cell_records::errors::{BIRTH_ENDED_UNBORN, PLANNED_ENDED};
    use rtdb_cell_records::records::UnbornBirth;

    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
    let dispatcher = Arc::new(FencedPool(std::sync::atomic::AtomicBool::new(false)));
    let desk = LifecycleDesk::new(&rtdb_effects::system::effects(), Cell::new("c1"), records.clone(), policy, 30_000, dispatcher.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
    let (cell, db) = (Cell::new("c1"), Db(Uuid::from_u128(31)));
    let request = |name: &str| LifecycleRequest::Create {
        statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
        founder: FounderProvision::Declare { stale_work_bound_micros: None, id_chosen: true },
        audience: TenantSelectors::for_local("c1".to_owned().try_into().unwrap(), "alice", rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]), None).unwrap(),
        custody_edep: None,
        name: DatabaseName::parse(name).unwrap(),
        pool: Pool::new("p1"),
        history_window: None,
        planned: db,
        custody: rtdb_history::disposal::Custody::Standalone, lineage_policy: LineagePolicy::Mutable,
        census: CensusRegister::ungrouped(), ceilings: Default::default(),
    };
    let asked = async |principal: &str, key: &str, name: &str| {
        let caller = CallerScope::Pool { principal: principal.into(), pool: Pool::new("p1") };
        let key = ReceiptKey { issued_at_millis: 1_000, principal: principal.into(), key: key.into() };
        desk.admit(&caller, &key, 1_000, request(name)).await.unwrap_err().code.clone()
    };

    assert_eq!(asked("alice", "monday", "orders").await, PLANNED_ENDED, "the pool does not say that the id is fenced");
    dispatcher.0.store(true, Ordering::SeqCst);
    assert_eq!(asked("alice", "friday", "orders").await, BIRTH_ENDED_UNBORN, "a later key of the same request");
    let another = asked("alice", "saturday", "billing").await;
    assert_ne!(another, BIRTH_ENDED_UNBORN, "another request is another birth");
    assert_ne!(asked("bob", "monday", "orders").await, BIRTH_ENDED_UNBORN);

    let reserved = records.named(&cell, db).await.unwrap().unwrap().value.provisioned.unwrap();
    records.record_unborn(&cell, db, &UnbornBirth::of(db, &reserved).unwrap()).await.unwrap();
    records.forget_named(&cell, db).await.unwrap();
    assert_eq!(asked("alice", "sunday", "orders").await, BIRTH_ENDED_UNBORN);
    assert_eq!(asked("bob", "sunday", "orders").await, PLANNED_ENDED);
    assert_eq!(asked("alice", "sunday-2", "billing").await, PLANNED_ENDED);
}

/// The pool drains, and finds nothing that needs it, before the timer of the birth is armed.
struct DrainsBeforeTheTimer(ControlRecords);
#[async_trait]
impl ActDispatcher for DrainsBeforeTheTimer {
    async fn arm_birth(&self, pool: &Pool, _db: Db, _budget: &DispatchBudget) -> Result<()> {
        self.0.retire_route_pool(&Cell::new("c1"), pool).await.map(drop)
    }
    async fn dispatch(&self, _pool: &Pool, act: LifecycleAct, _budget: &DispatchBudget) -> Result<LifecycleOutcome> {
        panic!("unexpected act {act:?}")
    }
    async fn read(&self, _pool: &Pool, read: LifecycleRead, _budget: &DispatchBudget) -> Result<LifecycleReadAnswer> {
        panic!("unexpected read {read:?}")
    }
    async fn ended_unborn(&self, _: &Pool, _: Db) -> Result<bool> { Ok(false) }
}

#[tokio::test]
async fn no_birth_is_reserved_in_a_pool_that_retires_before_its_timer_is_armed() {
    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
    let dispatcher = Arc::new(DrainsBeforeTheTimer(records.clone()));
    let desk = LifecycleDesk::new(&rtdb_effects::system::effects(), Cell::new("c1"), records.clone(), policy, 30_000, dispatcher, rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
    let (cell, pool, db) = (Cell::new("c1"), Pool::new("p1"), Db(Uuid::from_u128(32)));
    records.require_open_route_pool(&cell, &pool).await.unwrap();

    let birth = rtdb_cell_records::records::NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap());
    let refused = desk.reserve_birth(&pool, db, &birth).await.unwrap_err();

    assert_eq!(refused.code, rtdb_cell_records::errors::POOL_CLOSED);
    assert!(records.named(&cell, db).await.unwrap().is_none());
}

/// Every first claim is refused, as where a later key already bore the database.
struct BornElsewhere(parking_lot::Mutex<Vec<IdClaim>>);
#[async_trait]
impl ActDispatcher for BornElsewhere {
    async fn dispatch(&self, pool: &Pool, act: LifecycleAct, _budget: &DispatchBudget) -> Result<LifecycleOutcome> {
        let LifecycleAct::Create { db, claim, .. } = act else { panic!("unexpected act {act:?}") };
        self.0.lock().push(claim);
        if claim == IdClaim::First {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::CLAIMED_ID_TAKEN, "a birth root stands"));
        }
        Ok(LifecycleOutcome::Created { database: db, writer_epoch: 1, pool: pool.clone(), birth_bytes: Vec::new() })
    }
    async fn read(&self, _pool: &Pool, read: LifecycleRead, _budget: &DispatchBudget) -> Result<LifecycleReadAnswer> {
        panic!("unexpected read {read:?}")
    }
    async fn arm_birth(&self, _: &Pool, _: Db, _: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<()> { Ok(()) }
    async fn ended_unborn(&self, _: &Pool, _: Db) -> Result<bool> { Ok(false) }
}

#[tokio::test]
async fn a_chosen_id_is_continued_by_its_caller_and_a_planned_one_by_nobody() {
    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
    let dispatcher = Arc::new(BornElsewhere(parking_lot::Mutex::new(Vec::new())));
    let desk = LifecycleDesk::new(&rtdb_effects::system::effects(), Cell::new("c1"), records.clone(), policy, 30_000, dispatcher.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
    let request = |name: &str, planned: u128, id_chosen: bool| LifecycleRequest::Create {
        statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
        founder: FounderProvision::Declare { stale_work_bound_micros: None, id_chosen },
        audience: TenantSelectors::for_local("c1".to_owned().try_into().unwrap(), "alice", rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]), None).unwrap(),
        custody_edep: None,
        name: DatabaseName::parse(name).unwrap(),
        pool: Pool::new("p1"),
        history_window: None,
        planned: Db(Uuid::from_u128(planned)),
        custody: rtdb_history::disposal::Custody::Standalone, lineage_policy: LineagePolicy::Mutable,
        census: CensusRegister::ungrouped(), ceilings: Default::default(),
    };
    let key = |key: &str| ReceiptKey { issued_at_millis: 1_000, principal: "alice".into(), key: key.into() };
    let alice = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("p1") };

    desk.admit(&alice, &key("monday"), 1_000, request("orders", 21, true)).await.unwrap();
    assert_eq!(std::mem::take(&mut *dispatcher.0.lock()), vec![IdClaim::First, IdClaim::Again], "the birth under the id is the caller's own");
    desk.admit(&alice, &key("wednesday"), 2_000, request("orders", 21, true)).await.unwrap();
    assert_eq!(std::mem::take(&mut *dispatcher.0.lock()), vec![IdClaim::Again]);
    let held = records.named(&Cell::new("c1"), Db(Uuid::from_u128(21))).await.unwrap().unwrap().value.provisioned.unwrap();
    assert_eq!(held.held_until_micros, Some(1_000_000 + 7 * 86_400 * 1_000_000), "counted from the first request");
    let other = desk.admit(&alice, &key("friday"), 1_000, request("billing", 21, true)).await.unwrap_err();
    assert_eq!(other.code, rtdb_cell_records::errors::CLAIMED_ID_TAKEN, "another request continues nothing");

    let planned = desk.admit(&alice, &key("sunday"), 1_000, request("planned", 22, false)).await.unwrap_err();
    assert_eq!(planned.code, rtdb_cell_records::errors::CLAIMED_ID_TAKEN);
    assert_eq!(*dispatcher.0.lock(), vec![IdClaim::First]);
}

#[tokio::test]
async fn desk_checks_policy_access_idempotence_and_key_conflicts() {
    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
    let dispatcher = Arc::new(CountingDispatcher(AtomicUsize::new(0)));
    let desk = LifecycleDesk::new(
        &rtdb_effects::system::effects(),
        Cell::new("c1"),
        records.clone(),
        policy,
        30_000,
        dispatcher.clone(),
        rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
    );

    let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("p1") };
    let key = ReceiptKey { issued_at_millis: 1_000, principal: "alice".into(), key: "req-1".into() };
    let db = Db(Uuid::from_u128(10));
    let req = LifecycleRequest::Create {
        statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
        founder: FounderProvision::Declare { stale_work_bound_micros: None, id_chosen: false },
        audience: TenantSelectors::for_local("c1".to_owned().try_into().unwrap(), "alice", rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]), None).unwrap(),
        custody_edep: None,
        name: DatabaseName::parse("orders").unwrap(),
        pool: Pool::new("p1"),
        history_window: Some(Duration::from_secs(7200)),
        planned: db,
        custody: rtdb_history::disposal::Custody::Standalone, lineage_policy: LineagePolicy::Mutable,
        census: CensusRegister::ungrouped(), ceilings: Default::default(),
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
        statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
        founder: FounderProvision::Declare { stale_work_bound_micros: None, id_chosen: false },
        audience: TenantSelectors::for_local("c1".to_owned().try_into().unwrap(), "alice", rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]), None).unwrap(),
        custody_edep: None,
        name: DatabaseName::parse("billing").unwrap(),
        pool: Pool::new("p1"),
        history_window: None,
        planned: Db(Uuid::from_u128(11)),
        custody: rtdb_history::disposal::Custody::Standalone, lineage_policy: LineagePolicy::Mutable,
        census: CensusRegister::ungrouped(), ceilings: Default::default(),
    };
    assert_eq!(desk.admit(&caller, &key, 1_002, conflict).await.unwrap_err().code.name, "rtdb.multi/retry-conflict");

    // An explicit ceiling must name a capability key of the restricted audience, refused before dispatch.
    let key_selector = |key_digest| rtdb_domain::tenant::TenantSelector::CapabilityKey { cell: "c1".to_owned().try_into().unwrap(), key_digest };
    let outside = rtdb_domain::tenant::ExplicitCeilings::try_from(vec![rtdb_domain::tenant::ExplicitCeiling {
        identity: key_selector([4; 32]), rights: rtdb_domain::tenant::ExtendedRights { erase: true, export: false },
    }]).unwrap();
    let outside_ceiling = LifecycleRequest::Create {
        statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
        founder: FounderProvision::Declare { stale_work_bound_micros: None, id_chosen: false },
        audience: TenantSelectors::for_local("c1".to_owned().try_into().unwrap(), "alice", rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]), None).unwrap(),
        custody_edep: None,
        name: DatabaseName::parse("erasable").unwrap(),
        pool: Pool::new("p1"),
        history_window: None,
        planned: Db(Uuid::from_u128(12)),
        custody: rtdb_history::disposal::Custody::Standalone, lineage_policy: LineagePolicy::Mutable,
        census: CensusRegister::ungrouped(), ceilings: outside,
    };
    let other_key = ReceiptKey { key: "req-ceiling".into(), ..key.clone() };
    assert_eq!(desk.admit(&caller, &other_key, 1_002, outside_ceiling).await.unwrap_err().code,
        rtdb_domain::tenant::INVALID_TENANT_SELECTOR);
    assert_eq!(dispatcher.0.load(Ordering::SeqCst), 1);

    // Window exceeding policy is refused before dispatch.
    let bad_window = LifecycleRequest::Create {
        statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
        founder: FounderProvision::Declare { stale_work_bound_micros: None, id_chosen: false },
        audience: TenantSelectors::for_local("c1".to_owned().try_into().unwrap(), "alice", rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]), None).unwrap(),
        custody_edep: None,
        name: DatabaseName::parse("big").unwrap(),
        pool: Pool::new("p1"),
        history_window: Some(Duration::from_secs(90_000)),
        planned: Db(Uuid::from_u128(12)),
        custody: rtdb_history::disposal::Custody::Standalone, lineage_policy: LineagePolicy::Mutable,
        census: CensusRegister::ungrouped(), ceilings: Default::default(),
    };
    let key2 = ReceiptKey { issued_at_millis: 1_002, principal: "alice".into(), key: "req-2".into() };
    let mut short_window = bad_window.clone();
    let LifecycleRequest::Create { history_window, .. } = &mut short_window else { unreachable!() };
    *history_window = Some(Duration::from_secs(3_599));
    for refused in [bad_window, short_window] {
        assert_eq!(desk.admit(&caller, &key2, 1_002, refused).await.unwrap_err().code.name, "rtdb.multi/history-window");
    }
    assert_eq!(dispatcher.0.load(Ordering::SeqCst), 1);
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
        async fn read(&self, _pool: &Pool, read: LifecycleRead, _budget: &DispatchBudget) -> Result<LifecycleReadAnswer> {
            panic!("unexpected read {read:?}")
        }
        async fn dispatch(&self, pool: &Pool, act: LifecycleAct, _budget: &DispatchBudget) -> Result<LifecycleOutcome> {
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
        async fn arm_birth(&self, _: &Pool, _: Db, _: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<()> { Ok(()) }
        async fn ended_unborn(&self, _: &Pool, _: Db) -> Result<bool> { Ok(false) }
    }

    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
    let dispatcher = Arc::new(RacingDispatcher {
        calls: AtomicUsize::new(0),
        barrier: Arc::new(Barrier::new(2)),
    });
    let desk = Arc::new(LifecycleDesk::new(
        &rtdb_effects::system::effects(),
        Cell::new("c1"),
        records.clone(),
        policy,
        30_000,
        dispatcher.clone(),
        rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
    ));

    let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("p1") };
    let key = ReceiptKey { issued_at_millis: 2_000, principal: "alice".into(), key: "race-1".into() };
    let db = Db(Uuid::from_u128(42));
    let req = LifecycleRequest::Create {
        statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
        founder: FounderProvision::Declare { stale_work_bound_micros: None, id_chosen: false },
        audience: TenantSelectors::for_local("c1".to_owned().try_into().unwrap(), "alice", rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]), None).unwrap(),
        custody_edep: None,
        name: DatabaseName::parse("orders").unwrap(),
        pool: Pool::new("p1"),
        history_window: None,
        planned: db,
        custody: rtdb_history::disposal::Custody::Standalone, lineage_policy: LineagePolicy::Mutable,
        census: CensusRegister::ungrouped(), ceilings: Default::default(),
    };

    let (a, b) = futures::join!(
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
    use rtdb_cell_records::receipt_watermark::advance_after_write;
    use rtdb_blob::{StorageRoot, memory::MemoryBlobStore};

    let blob = MemoryBlobStore::new("ns-desk");
    let (plain, _) = blob.open_with_retirement(&StorageRoot::root()).unwrap();
    let seed_records = ControlRecords::new(plain.registers);
    let pool = Pool::new("p1");
    let expired_key = ReceiptKey { issued_at_millis: 4_000, principal: "alice".into(), key: "old-1".into() };
    let register = seed_records.receipt_key(&pool, &expired_key).unwrap();
    let records = advance_after_write(&blob, &register, pool.clone(), expired_key.issued_at_millis);
    let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
    let dispatcher = Arc::new(CountingDispatcher(AtomicUsize::new(0)));
    let desk = LifecycleDesk::new(
        &rtdb_effects::system::effects(),
        Cell::new("c1"),
        records.clone(),
        policy,
        30_000,
        dispatcher.clone(),
        rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
    );

    let caller = CallerScope::Pool { principal: "alice".into(), pool: pool.clone() };
    let req = LifecycleRequest::Create {
        statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
        founder: FounderProvision::Declare { stale_work_bound_micros: None, id_chosen: false },
        audience: TenantSelectors::for_local("c1".to_owned().try_into().unwrap(), "alice", rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]), None).unwrap(),
        custody_edep: None,
        name: DatabaseName::parse("orders").unwrap(),
        pool: pool.clone(),
        history_window: None,
        planned: Db(Uuid::from_u128(99)),
        custody: rtdb_history::disposal::Custody::Standalone, lineage_policy: LineagePolicy::Mutable,
        census: CensusRegister::ungrouped(), ceilings: Default::default(),
    };

    let err = desk.admit(&caller, &expired_key, 6_000, req.clone()).await.unwrap_err();
    assert_indeterminate_expiry(&err);
    assert_eq!(dispatcher.0.load(Ordering::SeqCst), 0);
    assert!(records.receipts().read(&records.receipt_key(&pool, &expired_key).unwrap()).await.unwrap().is_none());

    let err2 = desk.admit(&caller, &expired_key, 6_001, req).await.unwrap_err();
    assert_indeterminate_expiry(&err2);
    assert_eq!(dispatcher.0.load(Ordering::SeqCst), 0);
}

fn assert_indeterminate_expiry(error: &Anomaly) {
    assert_eq!(error.code, rtdb_cell_records::errors::RECEIPT_EXPIRED);
    assert_eq!(error.effect(), OutcomeEffect::MayHaveApplied);
    assert_eq!(error.retry(), Retry::ResolveFirst);
}

#[tokio::test]
async fn expiry_while_finalizing_a_missing_lifecycle_receipt_is_indeterminate() {
    use super::admission::ReceiptClaim;

    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let desk = LifecycleDesk::new(&rtdb_effects::system::effects(), Cell::new("c1"), records.clone(), HistoryPolicy::default(), 30_000,
        Arc::new(CountingDispatcher(AtomicUsize::new(0))),
        rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
    let pool = Pool::new("p1");
    let receipt = ReceiptKey { issued_at_millis: 4_000, principal: "alice".into(), key: "drop".into() };
    let db = Db(Uuid::from_u128(5));
    let dispatched = AtomicUsize::new(0);
    let fingerprint = [1; 32];

    let error = desk.with_receipt(&pool, &receipt, 4_000, fingerprint, ReceiptHome::Pool, ReceiptClaim::Ordinary(None), |fresh, _| {
        assert!(fresh);
        async {
            dispatched.fetch_add(1, Ordering::SeqCst);
            crate::lifecycle::seed_receipt_watermark(&records, &pool, receipt.issued_at_millis).await.unwrap();
            records.delete_unfinished_receipt(&pool, &receipt, fingerprint).await.unwrap();
            Ok(LifecycleOutcome::Dropped { database: db, end_position: 10, record: rtdb_cell_records::records::DropRecord::stamp(0, std::time::Duration::ZERO, Default::default(), rtdb_cell_records::records::DropBasis::Unbound).unwrap() })
        }
    }).await.unwrap_err();
    assert_eq!(dispatched.load(Ordering::SeqCst), 1);
    assert_indeterminate_expiry(&error);
}

#[tokio::test]
async fn a_pool_move_keeps_its_recorded_outcome_across_receipt_expiry() {
    use rtdb_cell_records::records::{MoveAdmission, MoveReservation};

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Start {
        Fresh,
        Selected,
        Published,
    }

    struct MoveDispatcher {
        calls: parking_lot::Mutex<Vec<(Pool, LifecycleAct)>>,
        records: ControlRecords,
        start: Start,
        through_millis: i64,
    }
    #[async_trait]
    impl ActDispatcher for MoveDispatcher {
        async fn read(&self, _pool: &Pool, read: LifecycleRead, _budget: &DispatchBudget) -> Result<LifecycleReadAnswer> {
            panic!("unexpected read {read:?}")
        }
        async fn dispatch(&self, pool: &Pool, act: LifecycleAct, _budget: &DispatchBudget) -> Result<LifecycleOutcome> {
            self.calls.lock().push((pool.clone(), act.clone()));
            match act {
                LifecycleAct::MovePool { db, to_pool, .. } => {
                    Ok(LifecycleOutcome::Moved { database: db, to_pool, end_position: 10 })
                }
                LifecycleAct::Adopt { name, db, .. } => {
                    if let Some(name) = name {
                        self.records.bind_name(&Cell::new("c1"), pool, name.as_str(), db, rtdb_cell_records::records::RouteClaim::Keep).await?;
                    }
                    Ok(LifecycleOutcome::Moved { database: db, to_pool: pool.clone(), end_position: 10 })
                }
                LifecycleAct::MarkMoved { name, db, to_pool, authority } => {
                    let route = self.records.read_route(&Cell::new("c1"), db).await?.unwrap();
                    assert_eq!(route.value.pool, to_pool);
                    crate::lifecycle::seed_receipt_watermark(&self.records, pool, self.through_millis).await?;
                    let mark_attempts = self.calls.lock().iter()
                        .filter(|(_, act)| matches!(act, LifecycleAct::MarkMoved { .. })).count();
                    if self.start == Start::Published && mark_attempts == 1 {
                        return Err(Anomaly::from_code(UNAVAILABLE, "Control stopped before marking the source"));
                    }
                    if let Some(name) = name {
                        let cell = Cell::new("c1");
                        let guard = rtdb_cell_records::records::MoveGuard::new(
                            &self.records, &cell, db, pool, &to_pool, &authority, rtdb_cell_records::records::MovePhase::MarkSource,
                        );
                        self.records.mark_name_moved(name.as_str(), &guard).await?;
                    }
                    Ok(LifecycleOutcome::MoveMarked { database: db, to_pool })
                }
                other => panic!("unexpected act {other:?}"),
            }
        }
        async fn arm_birth(&self, _: &Pool, _: Db, _: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<()> { Ok(()) }
        async fn ended_unborn(&self, _: &Pool, _: Db) -> Result<bool> { Ok(false) }
    }

    for start in [Start::Fresh, Start::Selected, Start::Published] {
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let cell = Cell::new("c1");
        let (source, destination) = (Pool::new("p1"), Pool::new("p2"));
        let db = Db(Uuid::from_u128(5));
        let name = DatabaseName::parse("orders").unwrap();
        let key = ReceiptKey { issued_at_millis: 3_000, principal: "op".into(), key: "move-1".into() };
        let request = LifecycleRequest::MovePool {
            name: Some(name.clone()), from_pool: source.clone(), to_pool: destination.clone(), db,
            route_generation: RouteGeneration::FIRST,
        };
        let dispatcher = Arc::new(MoveDispatcher {
            calls: parking_lot::Mutex::default(), records: records.clone(), start, through_millis: key.issued_at_millis,
        });
        let desk = LifecycleDesk::new(&rtdb_effects::system::effects(), cell.clone(), records.clone(), HistoryPolicy::default(), 30_000, dispatcher.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
        records.bind_name(&cell, &source, name.as_str(), db, rtdb_cell_records::records::RouteClaim::Claim).await.unwrap();
        for pool in [&source, &destination] {
            records.bind_pool_domain(pool, &rtdb_identity::issuer_records::StorageBinding::in_memory("one")).await.unwrap();
        }
        let receipt_register = records.receipt_key(&source, &key).unwrap();
        let relocation = Relocation::Lifecycle(key.clone());
        let caller = CallerScope::Control { principal: key.principal.clone() };
        let outcome = LifecycleOutcome::PoolMoved {
            database: db, to_pool: destination.clone(), end_position: 10, route_generation: RouteGeneration(2),
        };

        if start == Start::Selected {
            records.begin_receipt(&source, &key, &ReceiptRecord {
                request_fingerprint: request.fingerprint().unwrap(), planned: Some(db),
                fork_expires_at: None, drop_plan: None, loss_plan: None, brought_by: None, ordered_again: false,
                outcome: None, issued_at_millis: key.issued_at_millis,
            }).await.unwrap().unwrap();
            let reservation = records.reserve_route_move(
                &cell, &source, &destination, db, RouteGeneration::FIRST, &relocation,
                MoveAdmission::Order { name: Some(name.as_str()) },
            ).await.unwrap();
            assert!(matches!(reservation, MoveReservation::Selected(_)));
            crate::lifecycle::seed_receipt_watermark(&records, &source, key.issued_at_millis).await.unwrap();
        }

        if start == Start::Published {
            let error = desk.admit(&caller, &key, 3_000, request.clone()).await.unwrap_err();
            assert_eq!(error.code, UNAVAILABLE);
            assert_eq!(error.effect(), OutcomeEffect::MayHaveApplied);
            let record = records.receipts().read(&receipt_register).await.unwrap().unwrap();
            assert_eq!(record.value.outcome.as_ref(), Some(&outcome));
            assert_eq!(desk.move_named(&caller, name.clone(), destination.clone(), 3_001, &DispatchBudget::standard(&rtdb_effects::system::monotonic())).await.unwrap(),
                (destination.clone(), RouteGeneration(2)));
        } else {
            assert_eq!(desk.admit(&caller, &key, 3_001, request.clone()).await.unwrap(), outcome);
        }
        let watermark = records.receipt_watermarks().read(&records.receipt_watermark_key(&source).unwrap())
            .await.unwrap().unwrap();
        assert_eq!(watermark.value, key.issued_at_millis);
        let stored = records.receipts().read(&receipt_register).await.unwrap().unwrap();
        assert_eq!(stored.value.outcome.as_ref(), Some(&outcome));
        assert_eq!(desk.admit(&caller, &key, 3_002, request.clone()).await.unwrap(), outcome);

        let conflicting_request = LifecycleRequest::MovePool {
            name: None, from_pool: source.clone(), to_pool: destination.clone(), db,
            route_generation: RouteGeneration::FIRST,
        };
        assert_indeterminate_expiry(&desk.admit(&caller, &key, 3_003, conflicting_request).await.unwrap_err());
        assert!(records.receipts().delete_tagged(&stored.tag).await.unwrap().is_deleted());
        assert_indeterminate_expiry(&desk.admit(&caller, &key, 3_004, request).await.unwrap_err());
        assert_eq!(desk.move_named(&caller, name, destination.clone(), 3_005, &DispatchBudget::standard(&rtdb_effects::system::monotonic())).await.unwrap(),
            (destination.clone(), RouteGeneration(2)));

        let sent = dispatcher.calls.lock().clone();
        assert_eq!(sent.len(), if start == Start::Published { 4 } else { 3 });
        assert_eq!(sent[0].0, source);
        assert!(matches!(&sent[0].1, LifecycleAct::MovePool { to_pool, .. } if to_pool == &destination));
        assert_eq!(sent[1].0, destination);
        assert!(matches!(&sent[1].1, LifecycleAct::Adopt { from_pool, .. } if from_pool == &source));
        for (pool, act) in &sent[2..] {
            assert_eq!(pool, &source);
            assert!(matches!(act, LifecycleAct::MarkMoved { to_pool, .. } if to_pool == &destination));
        }
        assert_eq!(records.read_named_route(&cell, "orders").await.unwrap().unwrap().value.pool, destination);
        assert_eq!(records.name(&source, "orders").await.unwrap().unwrap().value,
            rtdb_cell_records::records::NameRecord::Moved { db, pool: destination });
    }
}

#[tokio::test]
async fn a_pending_move_loser_records_its_conflict_after_the_route_returns() {
    use rtdb_cell_records::records::{MoveAdmission, MoveReservation, RouteClaim};

    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let cell = Cell::new("c1");
    let (source, winner, other) = (Pool::new("p1"), Pool::new("p2"), Pool::new("p3"));
    let db = Db(Uuid::from_u128(12));
    let name = DatabaseName::parse("orders").unwrap();
    records.bind_name(&cell, &source, name.as_str(), db, RouteClaim::Claim).await.unwrap();
    records.bind_name(&cell, &winner, name.as_str(), db, RouteClaim::Keep).await.unwrap();

    let caller = CallerScope::Control { principal: "op".into() };
    let retry = ReceiptKey { issued_at_millis: 3_000, principal: "op".into(), key: "loser".into() };
    let request = LifecycleRequest::MovePool {
        name: Some(name.clone()), from_pool: source.clone(), to_pool: other, db,
        route_generation: RouteGeneration::FIRST,
    };
    records.begin_receipt(&source, &retry, &ReceiptRecord {
        request_fingerprint: request.fingerprint().unwrap(), planned: Some(db),
        fork_expires_at: None, drop_plan: None, loss_plan: None, brought_by: None, ordered_again: false,
        outcome: None, issued_at_millis: retry.issued_at_millis,
    }).await.unwrap().unwrap();
    let winning_intent = Relocation::Balance(Uuid::from_u128(13));
    let MoveReservation::Selected(winner_admission) = records.reserve_route_move(
        &cell, &source, &winner, db, RouteGeneration::FIRST, &winning_intent, MoveAdmission::Order { name: None },
    ).await.unwrap() else { panic!("expected a selected move"); };
    use rtdb_cell_records::records::{MoveAuthority, MoveGuard, MovePhase};
    let authority = MoveAuthority::Route(winner_admission);
    MoveGuard::new(&records, &cell, db, &source, &winner, &authority, MovePhase::Adopt).check().await.unwrap();
    assert_eq!(records.reserve_route_move(
        &cell, &source, &Pool::new("p3"), db, RouteGeneration::FIRST,
        &Relocation::Lifecycle(retry.clone()), MoveAdmission::Order { name: Some(name.as_str()) },
    ).await.unwrap(), MoveReservation::Lost);
    assert!(records.publish_route_move(&cell, &source, db, &winning_intent).await.unwrap().is_some());
    records.release_route_move(&cell, &source, db, &winning_intent).await.unwrap();
    records.move_route(&cell, name.as_str(), &winner, &source, db).await.unwrap();

    let dispatcher = Arc::new(CountingDispatcher(AtomicUsize::new(0)));
    let desk = LifecycleDesk::new(&rtdb_effects::system::effects(), cell, records.clone(), HistoryPolicy::default(), 30_000, dispatcher.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
    let loss = desk.admit(&caller, &retry, 3_001, request.clone()).await.unwrap();
    assert!(matches!(&loss, LifecycleOutcome::Refused { code, .. } if code == rtdb_cell_records::errors::MOVE_CONFLICT.name));
    let stored = records.receipts().read(&records.receipt_key(&source, &retry).unwrap()).await.unwrap().unwrap().value;
    assert_eq!(stored.outcome.as_ref(), Some(&loss));
    assert_eq!(desk.admit(&caller, &retry, 3_002, request).await.unwrap(), loss);
    assert_eq!(dispatcher.0.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_keyless_move_from_another_pool_learns_nothing_of_a_route_at_its_target() {
    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let cell = Cell::new("c1");
    let pool = Pool::new("p1");
    let name = DatabaseName::parse("orders").unwrap();
    records.bind_name(&cell, &pool, name.as_str(), Db(Uuid::from_u128(14)), rtdb_cell_records::records::RouteClaim::Claim).await.unwrap();
    let desk = LifecycleDesk::new(&rtdb_effects::system::effects(), cell, records, HistoryPolicy::default(), 30_000, Arc::new(CountingDispatcher(AtomicUsize::new(0))), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
    let elsewhere = CallerScope::Pool { principal: "op".into(), pool: Pool::new("p2") };
    assert_eq!(desk.move_named(&elsewhere, name, pool, 3_000, &DispatchBudget::standard(&rtdb_effects::system::monotonic())).await.unwrap_err().code, rtdb_cell_records::errors::POOL_SCOPE);
}

#[test]
fn the_request_fingerprint_binds_every_field_that_changes_the_act() {
    let base = LifecycleRequest::Fork {
        custody_edep: None,
        parent: DatabaseName::parse("orders").unwrap(),
        parent_db: Db(Uuid::from_u128(1)),
        cut_position: rtdb_value::coord::Version(10),
        filter: None,
        child: DatabaseName::parse("orders-copy").unwrap(),
        pool: Pool::new("p1"),
        history_window: None,
        planned: Db(Uuid::from_u128(2)),
    };
    let LifecycleRequest::Fork { parent, parent_db, filter, child, pool, history_window, planned, .. } = base.clone() else {
        unreachable!()
    };
    let moved_cut = LifecycleRequest::Fork { custody_edep: None, parent, parent_db, cut_position: rtdb_value::coord::Version(11), filter, child, pool, history_window, planned };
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
fn a_create_fingerprint_binds_its_lineage_policy() {
    let data = LifecycleRequest::Create {
        statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
        founder: FounderProvision::Declare { stale_work_bound_micros: None, id_chosen: false },
        audience: TenantSelectors::for_local("c1".to_owned().try_into().unwrap(), "alice", rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]), None).unwrap(),
        custody_edep: None,
        name: DatabaseName::parse("orders").unwrap(),
        pool: Pool::new("p1"),
        history_window: None,
        planned: Db(Uuid::from_u128(1)),
        custody: rtdb_history::disposal::Custody::Standalone, lineage_policy: LineagePolicy::Mutable,
        census: CensusRegister::ungrouped(), ceilings: Default::default(),
    };
    let LifecycleRequest::Create { name, pool, history_window, planned, census, .. } = data.clone() else {
        unreachable!()
    };
    let ledger = LifecycleRequest::Create {
        statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
        founder: FounderProvision::Declare { stale_work_bound_micros: None, id_chosen: false },
        audience: TenantSelectors::for_local("c1".to_owned().try_into().unwrap(), "alice", rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]), None).unwrap(),
        custody_edep: None,
        name: name.clone(),
        pool: pool.clone(),
        history_window,
        planned,
        custody: rtdb_history::disposal::Custody::Standalone, lineage_policy: LineagePolicy::Immutable,
        census: census.clone(), ceilings: Default::default(),
    };
    assert_ne!(data.fingerprint().unwrap(), ledger.fingerprint().unwrap());
    let mut managed = data.clone();
    let LifecycleRequest::Create { custody, .. } = &mut managed else { unreachable!() };
    *custody = rtdb_history::disposal::Custody::Managed;
    assert_ne!(data.fingerprint().unwrap(), managed.fingerprint().unwrap());
}

#[tokio::test]
async fn a_desk_refuses_a_fork_restore_or_declared_loss_of_an_immutable_lineage_before_any_receipt_or_dispatch() {
    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let cell = Cell::new("c1");
    let ledger = Db(Uuid::from_u128(80));
    let named = rtdb_cell_records::records::NamedRecord { lineage_policy: LineagePolicy::Immutable, ..rtdb_cell_records::records::NamedRecord::new("journal", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap()) };
    records.create_named(&cell, ledger, &named).await.unwrap();
    let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
    let dispatcher = Arc::new(CountingDispatcher(AtomicUsize::new(0)));
    let desk = LifecycleDesk::new(&rtdb_effects::system::effects(), cell, records.clone(), policy, 30_000, dispatcher.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
    let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("p1") };
    let journal = DatabaseName::parse("journal").unwrap();

    let fork = LifecycleRequest::Fork {
        custody_edep: None,
        parent: journal.clone(),
        parent_db: ledger,
        cut_position: rtdb_value::coord::Version(10),
        filter: None,
        child: DatabaseName::parse("journal-copy").unwrap(),
        pool: Pool::new("p1"),
        history_window: None,
        planned: Db(Uuid::from_u128(81)),
    };
    let restore = LifecycleRequest::Restore {
        custody_edep: None,
        name: Some(journal.clone()),
        pool: Pool::new("p1"),
        db: ledger,
        target: TerminalCut { position: 4, time_micros: None },
        statement: standalone(ledger), sender: rtdb_cell_records::standing::SuspensionParty::operator("operator"),
        keep_as: None,
        history_window: None,
    };
    for (index, request) in [fork, restore].into_iter().enumerate() {
        let key = ReceiptKey { issued_at_millis: 1_000, principal: "alice".into(), key: format!("ledger-{index}") };
        let refused = desk.admit(&caller, &key, 1_000, request).await.unwrap_err();
        assert_eq!(refused.code, rtdb_cell_records::errors::IMMUTABLE_LINEAGE);
        assert!(records.receipts().read(&records.receipt_key(&Pool::new("p1"), &key).unwrap()).await.unwrap().is_none());
    }
    let operator = CallerScope::Control { principal: "operator.c1.alice".into() };
    let lost = LossDeclaration { name: journal, evidence: complete_evidence(), custody_edep: None };
    let refused = desk.declare_loss(&operator, &loss_key(1), 1_000, lost, async { Ok(Some((Pool::new("p1"), ledger))) },
        &DispatchBudget::standard(rtdb_effects::system::effects().monotonic())).await.unwrap_err();
    assert_eq!(refused.code, rtdb_cell_records::errors::IMMUTABLE_LINEAGE);
    assert_eq!(dispatcher.0.load(Ordering::SeqCst), 0);
}

struct ReadDispatcher(parking_lot::Mutex<Vec<(Pool, LifecycleRead)>>);
#[async_trait]
impl ActDispatcher for ReadDispatcher {
    async fn dispatch(&self, _pool: &Pool, act: LifecycleAct, _budget: &DispatchBudget) -> Result<LifecycleOutcome> {
        panic!("a read dispatches no act {act:?}")
    }
    async fn read(&self, pool: &Pool, read: LifecycleRead, _budget: &DispatchBudget) -> Result<LifecycleReadAnswer> {
        self.0.lock().push((pool.clone(), read));
        Ok(LifecycleReadAnswer::ForkTime {
            lo_micros: 1,
            hi_micros: 2,
            policy_floor: rtdb_cell_records::timing::ValidatedClockBounds::DEFAULT,
            effective_bounds: rtdb_cell_records::timing::ValidatedClockBounds::DEFAULT,
        })
    }
    async fn arm_birth(&self, _: &Pool, _: Db, _: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<()> { Ok(()) }
    async fn ended_unborn(&self, _: &Pool, _: Db) -> Result<bool> { Ok(false) }
}

#[tokio::test]
async fn a_read_is_scoped_like_an_act_and_dispatched_without_a_receipt() {
    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
    let dispatcher = Arc::new(ReadDispatcher(parking_lot::Mutex::new(Vec::new())));
    let request = LifecycleReadRequest {
        pool: Pool::new("p1"),
        read: LifecycleRead::fork_time(),
    };
    let desk = LifecycleDesk::new(&rtdb_effects::system::effects(), Cell::new("c1"), records.clone(), policy, 30_000, dispatcher.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);

    let elsewhere = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("p2") };
    assert_eq!(desk.read(&elsewhere, request.clone()).await.unwrap_err().code.name, "rtdb.auth/pool-scope");
    assert!(dispatcher.0.lock().is_empty(), "a refused read reaches no node");
    let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("p1") };

    let answer = desk.read(&caller, request).await.unwrap();
    assert_eq!(answer, LifecycleReadAnswer::ForkTime {
        lo_micros: 1,
        hi_micros: 2,
        policy_floor: rtdb_cell_records::timing::ValidatedClockBounds::DEFAULT,
        effective_bounds: rtdb_cell_records::timing::ValidatedClockBounds::DEFAULT,
    });
    assert_eq!(*dispatcher.0.lock(), vec![(Pool::new("p1"), LifecycleRead::fork_time())]);
}

#[tokio::test]
async fn a_retired_lifecycle_order_creates_no_receipt_and_dispatches_no_act() {
    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
    let dispatcher = Arc::new(CountingDispatcher(AtomicUsize::new(0)));
    let desk = LifecycleDesk::new(&rtdb_effects::system::effects(), Cell::new("c1"), records.clone(), policy, 30_000, dispatcher.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
    let pool = Pool::new("p1");
    let caller = CallerScope::Control { principal: "operator".into() };
    let request = LifecycleRequest::Extension {
        name: DatabaseName::parse("orders").unwrap(), pool: pool.clone(), db: Db(Uuid::from_u128(90)),
        order: ExtensionPayload::new("desk-test/v1", b"1".to_vec()),
    };
    let key = ReceiptKey { issued_at_millis: 1_000, principal: "operator".into(), key: "extension".into() };
    assert_eq!(desk.admit(&caller, &key, 1_000, request).await.unwrap_err().code, rtdb_cell_records::errors::EXTENSION_UNSUPPORTED);
    let stored_key = records.receipt_key(&pool, &key).unwrap();
    assert!(records.receipts().read(&stored_key).await.unwrap().is_none());
    assert_eq!(dispatcher.0.load(Ordering::SeqCst), 0);
}

fn hex_digest(hex: &str) -> [u8; 32] {
    std::array::from_fn(|index| u8::from_str_radix(&hex[2 * index..2 * index + 2], 16).unwrap())
}

fn declared_loss(evidence: LossEvidence) -> LossDeclaration {
    LossDeclaration { name: DatabaseName::parse("orders").unwrap(), evidence, custody_edep: None }
}

/// A retry key issued at 1000 ms.
fn loss_key(nonce: u8) -> [u8; 32] {
    let mut key = [nonce; 32];
    key[..8].copy_from_slice(&1_000i64.to_be_bytes());
    key
}

fn complete_evidence() -> LossEvidence {
    LossEvidence {
        keepers: vec![1, 2],
        replaced: Vec::new(),
        terminated: vec!["i-1".into(), "i-2".into()],
        statement: "terminated by the operator".into(),
        confirmed: true,
    }
}

#[test]
fn a_loss_digest_binds_every_part_of_the_statement() {
    let base = declared_loss(complete_evidence());
    assert_eq!(base.digest(), base.clone().digest());
    let evidence = complete_evidence();
    let others = [
        LossDeclaration { name: DatabaseName::parse("other").unwrap(), ..base.clone() },
        LossDeclaration { custody_edep: Some(0), ..base.clone() },
        declared_loss(LossEvidence { statement: "another statement".into(), ..evidence.clone() }),
        declared_loss(LossEvidence { keepers: vec![1, 3], ..evidence.clone() }),
        declared_loss(LossEvidence { replaced: vec![4, 5, 6], ..evidence.clone() }),
        declared_loss(LossEvidence { terminated: vec!["i-1i-2".into()], ..evidence.clone() }),
        declared_loss(LossEvidence { confirmed: false, ..evidence }),
    ];
    for other in others {
        assert_ne!(base.digest(), other.digest(), "{other:?}");
    }
}

/// A pool whose lost head stands at version 7. It records each loss it is asked to declare. The replies to the first
/// `unanswered` of them are lost.
struct LosingPool {
    head: parking_lot::Mutex<HeadView>,
    asked: parking_lot::Mutex<Vec<(Pool, Db, u64)>>,
    unanswered: AtomicUsize,
}

#[async_trait]
impl ActDispatcher for LosingPool {
    async fn dispatch(&self, pool: &Pool, act: LifecycleAct, _budget: &DispatchBudget) -> Result<LifecycleOutcome> {
        let LifecycleAct::DeclareLost { db, successor: (_, successor), expected_version, .. } = act else { panic!("unexpected act {act:?}") };
        self.asked.lock().push((pool.clone(), successor, expected_version));
        tokio::task::yield_now().await;
        if self.unanswered.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| left.checked_sub(1)).is_ok() {
            return Err(Anomaly::from_code(rtdb_store::errors::OUTCOME_UNKNOWN, "the reply was lost"));
        }
        Ok(LifecycleOutcome::Lost {
            database: db, successor, writer_epoch: 5, pool: pool.clone(), end_position: 9, birth_bytes: vec![1],
            cut: None, undone: None, cause: None,
        })
    }
    async fn read(&self, _pool: &Pool, read: LifecycleRead, _budget: &DispatchBudget) -> Result<LifecycleReadAnswer> {
        assert!(matches!(read, LifecycleRead::Basis { .. }));
        Ok(LifecycleReadAnswer::Head(Some(self.head.lock().clone())))
    }
    async fn arm_birth(&self, _: &Pool, _: Db, _: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<()> { Ok(()) }
    async fn ended_unborn(&self, _: &Pool, _: Db) -> Result<bool> { Ok(false) }
}

fn losing_desk(unanswered: usize) -> (Arc<LosingPool>, LifecycleDesk, DispatchBudget) {
    let effects = rtdb_effects::system::effects();
    let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
    let pool = Arc::new(LosingPool { head: parking_lot::Mutex::new(HeadView {
        version: 7, position: rtdb_value::coord::Lsn(9), time_micros: None, writer_epoch: 4, standing: Default::default(),
    }), asked: Default::default(), unanswered: AtomicUsize::new(unanswered) });
    let desk = LifecycleDesk::new(&effects, Cell::new("c1"), ControlRecords::on(rtdb_store::register::RegisterStore::in_memory()), policy, 30_000,
        pool.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
    (pool, desk, DispatchBudget::standard(effects.monotonic()))
}

#[tokio::test]
async fn calls_under_one_loss_key_share_one_successor_and_one_outcome() {
    let (pool, desk, budget) = losing_desk(1);
    let (alice, bob) = (
        CallerScope::Control { principal: "operator.c1.alice".into() },
        CallerScope::Control { principal: "operator.c1.bob".into() },
    );
    let lost = Db(Uuid::from_u128(1));
    let bound = |pool: &'static str| async move { Ok(Some((Pool::new(pool), lost))) };
    let key = loss_key(1);

    // The reply of the first call is lost. The name then leads to another pool, and the plan stays.
    desk.declare_loss(&alice, &key, 1_000, declared_loss(complete_evidence()), bound("p1"), &budget).await.unwrap_err();
    let (first, second) = tokio::join!(
        desk.declare_loss(&alice, &key, 1_000, declared_loss(complete_evidence()), bound("p2"), &budget),
        desk.declare_loss(&bob, &key, 1_000, declared_loss(complete_evidence()), bound("p2"), &budget),
    );
    let outcome = first.unwrap().unwrap();
    assert_eq!(second.unwrap().unwrap(), outcome);
    let asked = pool.asked.lock().clone();
    assert!(asked.iter().all(|ask| *ask == asked[0]), "every dispatch carries the recorded plan: {asked:?}");
    assert_eq!((asked[0].0.clone(), asked[0].2), (Pool::new("p1"), 7));
    assert!(matches!(&outcome, LifecycleOutcome::Lost { successor, .. } if *successor == asked[0].1));

    // Later the name binds nothing the caller would find, and the outcome is still the first one, without an act.
    let replayed = desk.declare_loss(&bob, &key, 9_000, declared_loss(complete_evidence()), async { Ok(None) }, &budget).await.unwrap();
    assert_eq!(replayed, Some(outcome));
    assert_eq!(pool.asked.lock().len(), asked.len());
}

#[tokio::test]
async fn two_calls_that_race_for_a_fresh_loss_key_dispatch_one_plan() {
    let (pool, desk, budget) = losing_desk(0);
    let operator = CallerScope::Control { principal: "operator.c1.alice".into() };
    let key = loss_key(2);
    let bound = || async { Ok(Some((Pool::new("p1"), Db(Uuid::from_u128(1))))) };
    let (first, second) = tokio::join!(
        desk.declare_loss(&operator, &key, 1_000, declared_loss(complete_evidence()), bound(), &budget),
        desk.declare_loss(&operator, &key, 1_000, declared_loss(complete_evidence()), bound(), &budget),
    );
    assert_eq!(first.unwrap(), second.unwrap());
    let asked = pool.asked.lock().clone();
    assert!(asked.iter().all(|ask| *ask == asked[0]), "{asked:?}");
}

/// The name still leads to a database whose loss is sealed. A new key asks the pool to finish that loss, with its
/// successor and version, and never makes a second successor.
#[tokio::test]
async fn a_new_loss_key_for_a_sealed_loss_plans_the_sealed_successor() {
    use rtdb_cell_records::standing::{Standing, TerminalDecision};

    let (pool, desk, budget) = losing_desk(0);
    let operator = CallerScope::Control { principal: "operator.c1.alice".into() };
    let bound = || async { Ok(Some((Pool::new("p1"), Db(Uuid::from_u128(1))))) };
    let successor = Uuid::from_u128(2);
    *pool.head.lock() = HeadView {
        version: 8, position: rtdb_value::coord::Lsn(9), time_micros: None, writer_epoch: 4,
        standing: Standing::Ended(TerminalDecision::Lost { successor, end_position: 9 }),
    };
    desk.declare_loss(&operator, &loss_key(6), 1_000, declared_loss(complete_evidence()), bound(), &budget).await.unwrap();
    assert_eq!(*pool.asked.lock(), vec![(Pool::new("p1"), Db(successor), 7)]);

    pool.head.lock().standing = Standing::Ended(TerminalDecision::Dropped { end_position: 9 });
    let refused = desk.declare_loss(&operator, &loss_key(7), 1_000, declared_loss(complete_evidence()), bound(), &budget).await.unwrap_err();
    assert_eq!(refused.code, rtdb_cell_records::errors::LOSS_NOT_HOT);
}

#[tokio::test]
async fn a_loss_key_refuses_another_statement_and_another_form() {
    let (pool, desk, budget) = losing_desk(0);
    let operator = CallerScope::Control { principal: "operator.c1.alice".into() };
    let bound = || async { Ok(Some((Pool::new("p1"), Db(Uuid::from_u128(1))))) };
    let key = loss_key(3);
    desk.declare_loss(&operator, &key, 1_000, declared_loss(complete_evidence()), bound(), &budget).await.unwrap();
    let other = declared_loss(LossEvidence { statement: "another statement".into(), ..complete_evidence() });
    let refused = desk.declare_loss(&operator, &key, 1_000, other, bound(), &budget).await.unwrap_err();
    assert_eq!(refused.code, rtdb_cell_records::errors::RETRY_CONFLICT);
    // Two digests, one before 1970 and one in the far future, and a key without a time.
    for unstamped in [[0xff; 32], [0x5a; 32], [0; 32]] {
        let refused = desk.declare_loss(&operator, &unstamped, 1_000, declared_loss(complete_evidence()), bound(), &budget).await.unwrap_err();
        assert_eq!(refused.code, rtdb_cell_records::errors::LOSS_RETRY_KEY);
    }
    let years_later = desk.declare_loss(&operator, &key, 100_000_000_000, declared_loss(complete_evidence()), bound(), &budget).await;
    assert!(years_later.is_ok(), "no key of a loss expires");
    let tenant = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("p1") };
    let refused = desk.declare_loss(&tenant, &loss_key(4), 1_000, declared_loss(complete_evidence()), bound(), &budget).await.unwrap_err();
    assert_eq!(refused.code, rtdb_cell_records::errors::ACCESS_DENIED);
    assert_eq!(pool.asked.lock().len(), 1);
}

#[tokio::test]
async fn a_declared_loss_without_complete_evidence_is_refused_before_any_dispatch() {
    let (pool, desk, budget) = losing_desk(0);
    let operator = CallerScope::Control { principal: "operator.c1.alice".into() };
    let unconfirmed = declared_loss(LossEvidence { confirmed: false, ..complete_evidence() });
    let locate = async { Err(Anomaly::from_code(UNAVAILABLE, "the evidence is judged before the name is read")) };
    let refused = desk.declare_loss(&operator, &loss_key(5), 1_000, unconfirmed, locate, &budget).await.unwrap_err();
    assert_eq!(refused.code.name, "rtdb.multi/loss-unconfirmed");
    assert!(pool.asked.lock().is_empty());
}

#[test]
fn pure_receipt_step_functions_enforce_watermark_conflict_replay_and_race_winner() {
    let winner = LifecycleOutcome::Dropped { database: Db(Uuid::from_u128(1)), end_position: 5, record: rtdb_cell_records::records::DropRecord::stamp(0, std::time::Duration::ZERO, Default::default(), rtdb_cell_records::records::DropBasis::Unbound).unwrap() };
    let loser = LifecycleOutcome::Dropped { database: Db(Uuid::from_u128(1)), end_position: 6, record: rtdb_cell_records::records::DropRecord::stamp(0, std::time::Duration::ZERO, Default::default(), rtdb_cell_records::records::DropBasis::Unbound).unwrap() };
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
    assert_eq!(finish_receipt_step(LifecycleOutcome::Dropped { database: Db(Uuid::from_u128(1)), end_position: 7, record: rtdb_cell_records::records::DropRecord::stamp(0, std::time::Duration::ZERO, Default::default(), rtdb_cell_records::records::DropBasis::Unbound).unwrap() }, false, Some(&other)), FinishReceiptStep::Conflict);
    assert_eq!(finish_receipt_step(LifecycleOutcome::Dropped { database: Db(Uuid::from_u128(1)), end_position: 7, record: rtdb_cell_records::records::DropRecord::stamp(0, std::time::Duration::ZERO, Default::default(), rtdb_cell_records::records::DropBasis::Unbound).unwrap() }, false, Some(&pending)), FinishReceiptStep::Unavailable);
}

fn standalone(restored: Db) -> RestoreStatement {
    RestoreStatement { restored, basis: rtdb_cell_records::records::RestoreBasis::Standalone { last_commit: 15 } }
}

/// Two orders for the same cut are two restores. The record of the first must not answer the second.
#[test]
fn a_restore_order_is_known_by_its_key_and_not_by_its_pool() {
    let db = Db(Uuid::from_u128(72));
    let order = |pool: &str, time_micros| LifecycleRequest::Restore {
        custody_edep: None, name: None, pool: Pool::new(pool), db, target: TerminalCut { position: 15, time_micros },
        statement: standalone(db), sender: rtdb_cell_records::standing::SuspensionParty::operator("operator"), keep_as: None, history_window: None,
    };
    let key = |key: &str| ReceiptKey { issued_at_millis: 10, principal: "alice".into(), key: key.into() };
    let first = order("p1", None).restore_digest(&key("first")).unwrap();
    assert_ne!(first, order("p1", None).restore_digest(&key("second")).unwrap());
    assert_eq!(first, order("p2", None).restore_digest(&key("first")).unwrap(), "a repeat finds its record after a pool move");
    assert_ne!(first, order("p1", Some(5)).restore_digest(&key("first")).unwrap());
    assert_ne!(order("p1", None).fingerprint().unwrap(), order("p1", Some(5)).fingerprint().unwrap());
    let elsewhere = LifecycleRequest::Restore {
        custody_edep: None, name: None, pool: Pool::new("p1"), db, target: TerminalCut { position: 15, time_micros: None },
        statement: standalone(Db(Uuid::from_u128(73))), sender: rtdb_cell_records::standing::SuspensionParty::operator("operator"), keep_as: None, history_window: None,
    };
    assert_ne!(order("p1", None).fingerprint().unwrap(), elsewhere.fingerprint().unwrap());
}

#[tokio::test]
async fn restore_and_prepare_fork_reuse_the_durable_plan_after_an_unsettled_dispatch() {
    #[derive(Default)]
    struct Plans {
        restores: parking_lot::Mutex<Vec<Db>>,
        forks: parking_lot::Mutex<Vec<i64>>,
        clock_reads: AtomicUsize,
    }

    #[async_trait]
    impl ActDispatcher for Plans {
        async fn read(&self, _: &Pool, read: LifecycleRead, _budget: &DispatchBudget) -> Result<LifecycleReadAnswer> {
            assert!(matches!(read, LifecycleRead::ForkTime { .. }));
            let lo_micros = 10_000 + 20_000 * self.clock_reads.fetch_add(1, Ordering::SeqCst) as i64;
            Ok(LifecycleReadAnswer::ForkTime {
                lo_micros,
                hi_micros: lo_micros + 100,
                policy_floor: rtdb_cell_records::timing::ValidatedClockBounds::DEFAULT,
                effective_bounds: rtdb_cell_records::timing::ValidatedClockBounds::DEFAULT,
            })
        }

        async fn dispatch(&self, pool: &Pool, act: LifecycleAct, _budget: &DispatchBudget) -> Result<LifecycleOutcome> {
            match act {
                LifecycleAct::Restore { db, keep_as: Some((_, child)), window, .. } => {
                    assert_eq!(window, None, "the copy a restore keeps takes the window of the restored database");
                    let mut restores = self.restores.lock();
                    restores.push(child);
                    if restores.len() == 1 { return Err(Anomaly::from_code(UNAVAILABLE, "restore reply lost")); }
                    Ok(LifecycleOutcome::Restored { database: db, writer_epoch: 7, kept: Some(child), marker_position: 20, receipt: None })
                }
                LifecycleAct::PrepareFork { parent, child, expires_at, window, .. } => {
                    assert_eq!(window, None, "a hosted fork takes its parent's window");
                    let mut forks = self.forks.lock();
                    forks.push(expires_at);
                    if forks.len() == 1 { return Err(Anomaly::from_code(UNAVAILABLE, "fork reply lost")); }
                    Ok(LifecycleOutcome::Forked { parent, child, writer_epoch: 1, pool: pool.clone(), birth_bytes: vec![1] })
                }
                other => panic!("unexpected dispatch {other:?}"),
            }
        }
        async fn arm_birth(&self, _: &Pool, _: Db, _: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<()> { Ok(()) }
        async fn ended_unborn(&self, _: &Pool, _: Db) -> Result<bool> { Ok(false) }
    }

    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let dispatcher = Arc::new(Plans::default());
    let pool = Pool::new("p1");
    let caller = CallerScope::Pool { principal: "alice".into(), pool: pool.clone() };
    let desk = LifecycleDesk::new(
        &rtdb_effects::system::effects(),
        Cell::new("c1"), records.clone(), HistoryPolicy::default(), 60_000,
        dispatcher.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
    );
    let parent = Db(Uuid::from_u128(70));
    let restore = LifecycleRequest::Restore {
        custody_edep: None, name: None, pool: pool.clone(), db: parent, target: TerminalCut { position: 15, time_micros: None },
        statement: standalone(parent), sender: rtdb_cell_records::standing::SuspensionParty::operator("operator"),
        keep_as: Some(DatabaseName::parse("before-restore").unwrap()), history_window: None,
    };
    let restore_key = ReceiptKey { issued_at_millis: 10, principal: "alice".into(), key: "restore".into() };
    assert!(desk.admit(&caller, &restore_key, 10, restore.clone()).await.is_err());
    let selected = records.receipts().read(&records.receipt_key(&pool, &restore_key).unwrap()).await.unwrap().unwrap().value.planned.unwrap();
    assert!(matches!(desk.admit(&caller, &restore_key, 30, restore).await.unwrap(), LifecycleOutcome::Restored { kept: Some(child), .. } if child == selected));
    assert_eq!(*dispatcher.restores.lock(), [selected, selected]);

    let child = Db(Uuid::from_u128(71));
    records.create_named(&Cell::new("c1"), parent, &rtdb_cell_records::records::NamedRecord::new("parent", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())).await.unwrap();
    records.publish_unnamed_route(&Cell::new("c1"), &pool, parent).await.unwrap();
    let fork = LifecycleRequest::PrepareFork {
        reservation: [3; 32],
        purpose: rtdb_history::lineage::ForkPurpose::Branch, custody_edep: None, statement: None, audience: None, parent: None, parent_db: parent, child, pool: pool.clone(),
        cut: TerminalCut { position: 15, time_micros: None },
        evidence: vec![2], filter: None, feed_key: vec![3],
        history_window: None,
    };
    let fork_key = ReceiptKey { issued_at_millis: 10, principal: "alice".into(), key: "prepare".into() };
    assert!(desk.admit(&caller, &fork_key, 10, fork.clone()).await.is_err());
    let expiry = records.receipts().read(&records.receipt_key(&pool, &fork_key).unwrap()).await.unwrap().unwrap().value.fork_expires_at.unwrap();
    assert!(desk.admit(&caller, &fork_key, 30, fork.clone()).await.unwrap().admits_fork(child));
    assert!(desk.admit(&caller, &fork_key, 50, fork).await.unwrap().admits_fork(child));
    assert_eq!(*dispatcher.forks.lock(), [expiry, expiry]);
    assert_eq!(dispatcher.clock_reads.load(Ordering::SeqCst), 1);
}

fn refused() -> LifecycleOutcome {
    LifecycleOutcome::Refused { code: rtdb_cell_records::errors::MOVE_CONFLICT.name.into(), message: "The source refused the Move".into() }
}

#[tokio::test]
async fn a_terminal_source_settles_the_move_loser_and_releases_its_admission() {
    struct EndedSource(Db);

    #[async_trait]
    impl ActDispatcher for EndedSource {
        async fn read(&self, _: &Pool, read: LifecycleRead, _budget: &DispatchBudget) -> Result<LifecycleReadAnswer> {
            panic!("unexpected read {read:?}")
        }

        async fn dispatch(&self, _: &Pool, act: LifecycleAct, _budget: &DispatchBudget) -> Result<LifecycleOutcome> {
            match act {
                LifecycleAct::MovePool { db, .. } if db == self.0 => Err(Anomaly::ended()),
                LifecycleAct::RefuseMove { db, .. } if db == self.0 => Ok(refused()),
                other => panic!("unexpected act {other:?}"),
            }
        }
        async fn arm_birth(&self, _: &Pool, _: Db, _: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<()> { Ok(()) }
        async fn ended_unborn(&self, _: &Pool, _: Db) -> Result<bool> { Ok(false) }
    }

    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let (source, destination) = (Pool::new("p1"), Pool::new("p2"));
    let cell = Cell::new("c1");
    let db = Db(Uuid::from_u128(77));
    let domain = rtdb_identity::issuer_records::StorageBinding::in_memory("one");
    records.bind_pool_domain(&source, &domain).await.unwrap();
    records.bind_pool_domain(&destination, &domain).await.unwrap();
    records.publish_unnamed_route(&cell, &source, db).await.unwrap();
    let desk = LifecycleDesk::new(&rtdb_effects::system::effects(), cell.clone(), records.clone(), HistoryPolicy::default(), 30_000,
        Arc::new(EndedSource(db)), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
    let caller = CallerScope::Control { principal: "operator".into() };
    let key = ReceiptKey { issued_at_millis: 10, principal: "operator".into(), key: "terminal-race".into() };
    let request = LifecycleRequest::MovePool {
        name: None, from_pool: source.clone(), to_pool: destination, db, route_generation: RouteGeneration::FIRST,
    };
    let first = desk.admit(&caller, &key, 10, request.clone()).await.unwrap();
    assert!(matches!(&first, LifecycleOutcome::Refused { code, .. } if code == rtdb_cell_records::errors::MOVE_CONFLICT.name));
    let recorded = records.receipts().read(&records.receipt_key(&source, &key).unwrap()).await.unwrap().unwrap();
    assert_eq!(recorded.value.outcome, Some(first.clone()));
    assert!(!records.holds_move_reservation(&cell, db, &Relocation::Lifecycle(key.clone())).await.unwrap());
    assert_eq!(desk.admit(&caller, &key, 15, request).await.unwrap(), first);
}

#[tokio::test]
async fn quarantine_winning_the_adoption_race_settles_the_move_receipt() {
    struct QuarantinedSource { source: Pool, destination: Pool, database: Db, asked: AtomicUsize }

    #[async_trait]
    impl ActDispatcher for QuarantinedSource {
        async fn read(&self, _: &Pool, read: LifecycleRead, _budget: &DispatchBudget) -> Result<LifecycleReadAnswer> {
            panic!("unexpected read {read:?}")
        }

        async fn dispatch(&self, pool: &Pool, act: LifecycleAct, _budget: &DispatchBudget) -> Result<LifecycleOutcome> {
            match act {
                LifecycleAct::MovePool { db, to_pool, .. } if pool == &self.source && db == self.database => {
                    Ok(LifecycleOutcome::Moved { database: db, to_pool, end_position: 9 })
                }
                LifecycleAct::Adopt { db, .. } if pool == &self.destination && db == self.database => {
                    Err(Anomaly::from_code(rtdb_log::errors::HEAD_MOVED, "The prepared Move was cancelled"))
                }
                // The first question finds the quarantine cleared: the move can still be made, and its route must stay.
                LifecycleAct::RefuseMove { db, .. } if pool == &self.source && db == self.database => {
                    if self.asked.fetch_add(1, Ordering::SeqCst) == 0 {
                        return Err(Anomaly::from_code(rtdb_cell_records::errors::MOVE_CONFLICT, "The Move can still be made"));
                    }
                    Ok(refused())
                }
                other => panic!("unexpected dispatch {other:?}"),
            }
        }
        async fn arm_birth(&self, _: &Pool, _: Db, _: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<()> { Ok(()) }
        async fn ended_unborn(&self, _: &Pool, _: Db) -> Result<bool> { Ok(false) }
    }

    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let (source, destination) = (Pool::new("p1"), Pool::new("p2"));
    let domain = rtdb_identity::issuer_records::StorageBinding::in_memory("storage");
    records.bind_pool_domain(&source, &domain).await.unwrap();
    records.bind_pool_domain(&destination, &domain).await.unwrap();
    let cell = Cell::new("c1");
    let db = Db(Uuid::from_u128(78));
    records.publish_unnamed_route(&cell, &source, db).await.unwrap();
    let desk = LifecycleDesk::new(&rtdb_effects::system::effects(), cell.clone(), records.clone(), HistoryPolicy::default(), 30_000,
        Arc::new(QuarantinedSource { source: source.clone(), destination: destination.clone(), database: db, asked: AtomicUsize::new(0) }),
        rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
    let caller = CallerScope::Control { principal: "operator".into() };
    let key = ReceiptKey { issued_at_millis: 10, principal: "operator".into(), key: "quarantine-race".into() };
    let request = LifecycleRequest::MovePool {
        name: None, from_pool: source.clone(), to_pool: destination.clone(), db, route_generation: RouteGeneration::FIRST,
    };
    assert_eq!(desk.admit(&caller, &key, 10, request.clone()).await.unwrap_err().code, rtdb_log::errors::HEAD_MOVED);
    assert!(records.holds_move_reservation(&cell, db, &Relocation::Lifecycle(key.clone())).await.unwrap());
    assert_eq!(records.receipts().read(&records.receipt_key(&source, &key).unwrap()).await.unwrap().unwrap().value.outcome, None);
    let refused = desk.admit(&caller, &key, 11, request).await.unwrap();
    assert!(matches!(&refused, LifecycleOutcome::Refused { code, .. } if code == rtdb_cell_records::errors::MOVE_CONFLICT.name));
    let receipt = records.receipt_key(&source, &key).unwrap();
    assert_eq!(records.receipts().read(&receipt).await.unwrap().unwrap().value.outcome, Some(refused));
    records.retire_route_pool(&cell, &destination).await.unwrap();
}

#[test]
fn an_operators_drop_names_the_quarantine_that_stands_and_a_repetition_names_what_it_likes() {
    use rtdb_cell_records::standing::{Quarantine, Standing, StandingEvent, TerminalDecision};

    let db = Db(Uuid::from_u128(61));
    let view = |standing| HeadView { version: 4, position: rtdb_value::coord::Lsn(10), time_micros: None, writer_epoch: 2, standing };
    let marked = Standing::default()
        .step(StandingEvent::RecordQuarantine(Quarantine { evidence_digest: [9; 32], verified_through: None })).unwrap();
    let ended = view(marked.step(StandingEvent::End(TerminalDecision::Dropped { end_position: 10 })).unwrap());
    let (quarantined, serving) = (view(marked), view(Standing::default()));

    assert_eq!(DropScope::ordered(db, &quarantined, Some([9; 32])).unwrap(), DropScope::Quarantined { version: 4, evidence_digest: [9; 32] });
    assert_eq!(DropScope::ordered(db, &serving, None).unwrap(), DropScope::Ordinary);
    for named in [None, Some([8; 32])] {
        let refused = DropScope::ordered(db, &quarantined, named).unwrap_err();
        assert_eq!(refused.code, rtdb_cell_records::errors::DROP_QUARANTINE);
        let told = refused.message.unwrap();
        assert!(told.contains("read_quarantine") && told.contains("legal holds"), "{told}");
        assert!(!told.contains(&rtdb_value::ordered_hex::hex_bytes(&[9; 32])), "the operator reads the digest, and the refusal does not hand it over");
    }
    assert_eq!(DropScope::ordered(db, &serving, Some([9; 32])).unwrap_err().code, rtdb_cell_records::errors::DROP_QUARANTINE);
    for named in [None, Some([9; 32])] {
        assert_eq!(DropScope::ordered(db, &ended, named).unwrap(), DropScope::Ordinary, "the first drop ended it");
    }
}

#[test]
fn a_view_of_a_suspension_carries_exactly_the_seal_that_its_standing_names() {
    use rtdb_cell_records::standing::{Standing, SuspensionCut, SuspensionId, SuspensionParty};

    let seal = |byte| KeptSeal { seal: vec![byte; 40], frame: vec![byte; 8] };
    let suspended = |named| {
        let identity = SuspensionId {
            database_id: Uuid::from_u128(1), writer_epoch: 2, retry_key: vec![1; 16], began_by: SuspensionParty::caller("owner"),
        };
        let cut = SuspensionCut {
            head_position: 10, cut_version: Version(10), head_version: 4, time_micros: Some(10), frame_digest: Some([3; 32]),
        };
        Standing::default().suspend_at(identity, cut, named).unwrap()
    };
    let view = |standing| HeadView { version: 4, position: Lsn(10), time_micros: None, writer_epoch: 2, standing };
    let named = view(suspended(Some(seal(1).digest().unwrap())));
    let refused = |view: &HeadView, given: Option<KeptSeal>| {
        let refused = SealedView::of(view.clone(), given.clone()).unwrap_err();
        assert_eq!(refused.code, rtdb_cell_records::errors::READ_ANSWER);
        // The receiver of an answer refuses the same as the node that built it.
        let wire = serde_json::to_vec(&SealedParts { view: view.clone(), fence_seal: given }).unwrap();
        assert!(serde_json::from_slice::<SealedView>(&wire).is_err());
        refused.message.unwrap().to_string()
    };

    assert!(refused(&named, None).contains("none was given"));
    assert!(refused(&named, Some(seal(2))).contains("not the one"));
    assert!(refused(&view(Standing::default()), Some(seal(1))).contains("names none"));

    let sealed = SealedView::of(named.clone(), Some(seal(1))).unwrap();
    assert_eq!((sealed.view(), sealed.fence_seal()), (&named, Some(&seal(1))));
    let wire = serde_json::to_vec(&LifecycleReadAnswer::Suspension(Some(sealed.clone()))).unwrap();
    assert_eq!(serde_json::from_slice::<LifecycleReadAnswer>(&wire).unwrap(), LifecycleReadAnswer::Suspension(Some(sealed)));
    assert_eq!(SealedView::of(view(Standing::default()), None).unwrap().fence_seal(), None);
}
