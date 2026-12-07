//! The phase 3 gate tests: one winning seal, the crash between an acknowledgement and its timer, the `awake` timer
//! before the wake's CAS, a pool move through `End{successor}`, a stale ring answered by a redirect, and a declared
//! loss's successor refused service until `D`'s lost `End` names it. Then the r4 writer seam: an orphan timer that fences a
//! silent writer's segment and fails it over, a self-seal after `Fenced`, a planned move's takeover, and an adapter
//! handoff's successor seal (won, lost to a concurrent seal, and abandoned before its seal).

use rtdb_store::ObjectStore as _;
use rtdb_store::ObjectRead;
use super::*;

use logkeeper_contract::{EndCause, Ending, Refusal, WriteError};
use rtdb_store::ObjectStore;
use rtdb_store::directory::registers::terminal::{TerminalCut, TerminalDecision};

use rtdb_cell::wire::{self, Act, TerminalAnswer};

/// Logkeeper's id of `db`.
fn log_db(db: Db) -> logkeeper_contract::DbId { logkeeper_contract::DbId(db.0.as_u128()) }

fn disposal_marker(pool: &Pool, db: Db) -> DueMarker {
    DueMarker::of_db(pool.clone(), 0, DueKind::Dispose, db)
}

fn drop_expiry_marker(pool: &Pool, db: Db, record: &rtdb_store::directory::registers::dropped::DropRecord) -> DueMarker {
    let retry_micros = i64::try_from(rtdb_cell::control::RETRY_FOR.as_micros()).unwrap_or(i64::MAX);
    let at = record.unreadable_by_micros.saturating_add(retry_micros).div_euclid(1_000).saturating_add(1);
    DueMarker::of_db(pool.clone(), at, DueKind::Dispose, db)
}

#[tokio::test]
async fn a_cold_source_timer_reinstalls_the_watch_at_the_observed_epoch() {
    use rtdb_cell::seam::SourceWatch;
    use rtdb_format::source::{SourceBinding, SourceCursor};

    #[derive(Default)]
    struct Watch(Mutex<Vec<(Db, u64)>>);

    impl SourceWatch for Watch {
        fn watch_source(&self, _: Db, _: u64, _: SourceBinding, _: Option<SourceCursor>) -> Fut<'_, ()> {
            panic!("source restoration must read the cold root through its port")
        }

        fn restore_source_watch(&self, db: Db, epoch: u64) -> Fut<'_, ()> {
            self.0.lock().push((db, epoch));
            ok(())
        }
    }

    let storage = Arc::new(FakeStorage::default());
    let pool = pool("p");
    let me = key(1);
    let log = SharedLog::default().as_writer(me).pool_log(&pool, &storage);
    let logs = LifecycleLogs {
        pools: Arc::new(Pools { logs: HashMap::from([(pool.clone(), log)]) }),
        head_feed: None,
        parent_roots: None,
    };
    let watch = Arc::new(Watch::default());
    let mut ports = storage.lifecycle_ports();
    ports.source_watch = Some(watch.clone());
    let lifecycle = CellLifecycle::new(registers(), logs, ports, Options {
        cell: Cell::new("c"), pool, node: NodeId::new("x"), me, timing: Timing::default(),
    }, &crate::TestHostClock).unwrap();
    let Outcome::Created { db } = lifecycle.create("source", rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).await.unwrap()
        else { panic!("expected birth") };
    let (_, epoch) = lifecycle.log().database(db.0).head_with_epoch().await.unwrap();

    lifecycle.source_due(db, None).await.unwrap();

    assert_eq!(*watch.0.lock(), vec![(db, epoch)]);
    assert!(lifecycle.writer(db).is_none());
}

// -------------------------------------------------------------------------------------------------
// Gate 1: one winning seal

/// Two nodes wake one database from the same observed head: the CAS lets exactly one install `Hot`, the loser re-reads
/// the head and redirects to the winner, and only the winner holds a writer (T1 at the control-plane level).
#[tokio::test]
async fn two_wakes_from_one_head_install_one_writer() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = SharedLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(1)))], "x", key(1));
    let hooked = shared.as_writer(key(2));
    let y = node(&registers, &storage, vec![(p.clone(), hooked.clone())], "y", key(2));
    let db = created(&x, "n").await;
    // y reads `Cold` at version 1, and before its CAS lands x wakes the database.
    let rival = Arc::clone(&x.lifecycle);
    hooked.before_seal(move || Box::pin(async move {
        assert_eq!(rival.wake(db, false).await.expect("x wakes"), Outcome::Writing { db });
    }));
    assert_eq!(y.lifecycle.wake(db, false).await.expect("y wakes"), Outcome::Redirect { writer: key(1) });
    let current = head(&x.log, db).await;
    assert!(matches!(current.value, Head::Hot { writer, .. } if writer == key(1)));
    assert_eq!(current.version, HeadVersion(2), "exactly one seal won");
    assert_eq!(x.lifecycle.writing(), vec![db]);
    assert!(y.lifecycle.writing().is_empty());
}

// -------------------------------------------------------------------------------------------------
// Gate 2: the awake timer exists before the wake's CAS

#[tokio::test]
async fn a_quarantined_head_is_never_sealed_by_an_ordinary_failover() {
    use rtdb_store::directory::registers::quarantine::{QuarantineRecord, QuarantineStatus};

    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = SharedLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(1)))], "x", key(1));
    let y = node(&registers, &storage, vec![(p, shared.as_writer(key(2)))], "y", key(2));
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.unwrap(), Outcome::Writing { db });
    let before = head(&x.log, db).await;
    let incident = QuarantineRecord {
        genesis: before.value.segment().unwrap().genesis.bytes(), held: None, sent: vec![],
        status: QuarantineStatus::Pending,
    };
    registers.shared().quarantines().record(x.lifecycle.cell(), db, &incident).await.unwrap();

    let refused = y.lifecycle.wake(db, true).await.unwrap_err();
    assert_eq!(refused.code, rtdb_value::error::WRITER_QUARANTINED);
    assert_eq!(head(&x.log, db).await, before);
    assert!(y.lifecycle.writing().is_empty());
}

#[tokio::test]
async fn quarantine_accepts_an_exact_fence_and_refuses_a_fence_past_the_held_chain() {
    use rtdb_store::directory::registers::quarantine::{QuarantineRecord, QuarantineStatus};

    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let x = node(&registers, &storage, vec![(pool("p"), SharedLog::default().as_writer(key(1)))], "x", key(1));
    for (name, suffix) in [("exact", false), ("forked", true)] {
        let db = created(&x, name).await;
        assert_eq!(x.lifecycle.wake(db, false).await.unwrap(), Outcome::Writing { db });
        let before = head(&x.log, db).await;
        let writer = x.writer_of(db);
        let segment = writer.segment().clone();
        let at = segment.genesis.base;
        writer.append(at, vec![Record::plain(Bytes::from_static(b"held"), [0; 32])]).await.unwrap();
        let mut seal = Vec::new();
        writer.committed_seal(at).unwrap().put(&mut seal);
        if suffix {
            writer.append(Lsn(at.0 + 1), vec![Record::plain(Bytes::from_static(b"past bound"), [0; 32])]).await.unwrap();
        }
        let record = QuarantineRecord {
            genesis: segment.genesis.bytes(), held: Some(seal.clone()), sent: Vec::new(),
            status: QuarantineStatus::Pending,
        };
        let quarantines = registers.shared().quarantines();
        quarantines.record(x.lifecycle.cell(), db, &record).await.unwrap();

        let accepted = x.lifecycle.accept_quarantine(name, db, &seal).await;
        if suffix {
            assert_eq!(accepted.unwrap_err().code, "rtdb.multi/quarantine-head-outside-bound");
            assert_eq!(head(&x.log, db).await, before);
            assert!(quarantines.quarantine(x.lifecycle.cell(), db).await.unwrap().unwrap().active());
            assert_eq!(x.lifecycle.drop_name(name).await.unwrap_err().code, rtdb_value::error::WRITER_QUARANTINED);
            assert_eq!(x.lifecycle.drop_quarantined(name, db).await.unwrap(), Outcome::Done);
            assert!(matches!(head(&x.log, db).await.value, Head::End { root: None, .. }));
        } else {
            assert_eq!(accepted.unwrap(), Outcome::Done);
            assert_eq!(head(&x.log, db).await.value.recorded(), at);
            assert_eq!(x.lifecycle.accept_quarantine(name, db, &seal).await.unwrap(), Outcome::Done);
            quarantines.require_clear(x.lifecycle.cell(), db).await.unwrap();
        }
    }
}

#[tokio::test]
async fn a_wake_creates_its_awake_timer_before_its_cas() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let hooked = SharedLog::default().as_writer(key(1));
    let x = node(&registers, &storage, vec![(p.clone(), hooked.clone())], "x", key(1));
    let db = created(&x, "n").await;
    let observed = Arc::new(AtomicBool::new(false));
    let (seen, at_cas, pool_at_cas) = (Arc::clone(&observed), registers.clone(), p.clone());
    hooked.before_seal(move || Box::pin(async move {
        let armed = markers(&at_cas, &pool_at_cas, db, DueKind::Awake).await;
        seen.store(!armed.is_empty(), Ordering::SeqCst);
    }));
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    assert!(observed.load(Ordering::SeqCst), "the awake timer was durable when the CAS was issued");
}

// -------------------------------------------------------------------------------------------------
// Gate 3: a crash between an acknowledgement and its timer

/// A commit folded an erasure obligation and was acknowledged, and the node crashed before the commit-time marker was
/// put. The awake timer armed before the wake's CAS fires, another node fails the silent writer over, and its open
/// re-arms every obligation the fold holds: the erasure timer exists again before anything else is served.
#[tokio::test]
async fn an_obligation_whose_marker_was_lost_is_rearmed_by_the_failover_the_awake_timer_drives() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = SharedLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(1)))], "x", key(1));
    let y = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(2)))], "y", key(2));
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    // The commit: its obligation is folded, its acknowledgement sent, and its marker never put.
    let erase_by = SystemClock.unix_millis() + 60_000;
    storage.owed.lock().push(Owed { kind: DueKind::Erasure, at: erase_by });
    assert!(markers(&registers, &p, db, DueKind::Erasure).await.is_empty());
    // x crashes: the keepers stop hearing from it.
    shared.silence(key(1));
    drop(x);
    let later = SystemClock.unix_millis() + 3_600_000;
    let runner = y.lifecycle.due_timers(100);
    let awake = markers(&registers, &p, db, DueKind::Awake).await;
    assert!(!awake.is_empty(), "the wake left its awake timer");
    runner.pass_prefix(awake[0].prefix(), later).await.expect("pass");
    assert!(matches!(head(&y.log, db).await.value, Head::Hot { writer, .. } if writer == key(2)), "y failed x over");
    let rearmed = markers(&registers, &p, db, DueKind::Erasure).await;
    assert_eq!(rearmed.iter().map(|marker| marker.at).collect::<Vec<_>>(), vec![erase_by]);
}

// -------------------------------------------------------------------------------------------------
// Gate 4: a pool move through End{successor}

/// Two pools' logs whose keepers one cell CA issued, as in a cell: each log's verifier trusts the other's keepers, so
/// `B` admits the fence certificate of `A`'s `End` it adopts. Each memory log issues its keepers from their ids.
fn one_cell_ca() -> (SharedLog, SharedLog) {
    let a = SharedLog::default();
    let b = a.sharing();
    (a, b)
}

#[tokio::test]
async fn a_pool_move_ends_the_old_head_with_its_successor_and_the_new_pool_adopts_it() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let (a, b) = (pool("a"), pool("b"));
    let (log_a, log_b) = one_cell_ca();
    let x = node(&registers, &storage, vec![
        (a.clone(), log_a.as_writer(key(1))), (b.clone(), log_b.as_writer(key(1))),
    ], "x", key(1));
    let y = node(&registers, &storage, vec![
        (b.clone(), log_b.as_writer(key(2))), (a.clone(), log_a.as_writer(key(2))),
    ], "y", key(2));
    let control = Control { registers: registers.clone(), cell: Cell::new("c") };
    control.registers.routes().claim_route(&control.cell, "n", &a, Tier::Standard).await.expect("route");
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });

    assert_eq!(x.lifecycle.move_out("n", &b).await.expect("move out"), Outcome::Elsewhere { pool: b.clone() });
    let adopt = Act::AdoptMoved { name: "n".to_owned(), from: a.clone(), db };
    assert_eq!(wire::run(&y.lifecycle, adopt).await.expect("adopt").outcome.outcome().unwrap(), Outcome::Done);
    assert_eq!(control.route_record("n").await.unwrap().value.pool, a);

    control.pool_move("n", &x.lifecycle, &y.lifecycle).await.expect("move");

    let ended = head(&x.log, db).await;
    let Head::End { end, root: Some(root), chain, basis, cause: EndCause::Moved { to }, last_masking } = ended.value else {
        panic!("A's head is not End with a successor");
    };
    assert_eq!(log_address::successor(&to), (pool_id(&b).expect("pool"), db.0));
    let adopted = head(&y.log, db).await;
    assert_eq!(adopted.value, Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through: end, chain, last_masking }, root, basis }),
        "the adopted head carries the chain and root basis of the end it continues");
    assert_eq!(adopted.version, HeadVersion(ended.version.0 + 1), "B's versions continue A's");
    assert_eq!(registers.routes().route(&Cell::new("c"), "n").await.expect("route").map(|route| route.value.pool), Some(b.clone()));
    assert!(matches!(registers.names().name(&a, "n").await.expect("name").map(|name| name.value), Some(NameRecord::Moved { pool, .. }) if pool == b));
    assert_eq!(registers.names().name(&b, "n").await.expect("name").and_then(|name| name.value.serving()), Some(db));
    // A answers Elsewhere; B wakes it. A repeat of the move is a no-op.
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake in A"), Outcome::Elsewhere { pool: b.clone() });
    assert_eq!(y.lifecycle.wake(db, false).await.expect("wake in B"), Outcome::Writing { db });
}

/// Pool `A` ended with a successor in `B`, read back by `B` through a register that `forge` alters: the setup of the
/// forged-`End` tests. Answers the database, `B`'s node, a node of `A` reading through the forgery, and both logs.
async fn moved_out_and_forged(forge: fn(Head) -> Head) -> (Registers, Control, Db, Node, Node, Node, PoolLog) {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let (a, b) = (pool("a"), pool("b"));
    let (log_a, log_b) = (SharedLog::default(), SharedLog::default());
    let x = node(&registers, &storage, vec![
        (a.clone(), log_a.as_writer(key(1))), (b.clone(), log_b.as_writer(key(1))),
    ], "x", key(1));
    let forged_a = log_a.as_writer(key(2));
    let y = node(&registers, &storage, vec![
        (b.clone(), log_b.as_writer(key(2))), (a.clone(), forged_a.clone()),
    ], "y", key(2));
    let forged_a3 = log_a.as_writer(key(3));
    let w = node(&registers, &storage, vec![(a.clone(), forged_a3.clone())], "w", key(3));
    let control = Control { registers: registers.clone(), cell: Cell::new("c") };
    control.registers.routes().claim_route(&control.cell, "n", &a, Tier::Standard).await.expect("route");
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    assert_eq!(x.lifecycle.move_out("n", &b).await.expect("move out"), Outcome::Elsewhere { pool: b.clone() });
    let Head::End { basis: RootBasis::Checkpoint(_), .. } = head(&x.log, db).await.value else { panic!("A's End carries no certificate to forge") };
    forged_a.forge(forge);
    forged_a3.forge(forge);
    let log_a = log_a.as_writer(key(4)).pool_log(&a, &storage);
    (registers, control, db, x, y, w, log_a)
}

/// A moved `End` whose certificate is forged is refused `rtdb/fence-certificate` by every reader of `A`'s head before
/// it acts: `B` adopts nothing and binds nothing, the route stays in `A`, and a node of `A` neither follows the
/// successor nor seals.
#[tokio::test]
async fn a_moved_end_with_a_forged_certificate_is_refused_before_anything_is_adopted_or_routed() {
    let (registers, control, db, x, y, w, log_a) = moved_out_and_forged(forged_signature).await;
    let (a, b) = (pool("a"), pool("b"));
    let ended = head(&log_a, db).await;

    let refused = control.pool_move("n", &x.lifecycle, &y.lifecycle).await.unwrap_err();
    assert_eq!(refused.code, "rtdb/fence-certificate");
    assert!(matches!(y.db(db).head().await, Err(Refusal::NotFound)), "B adopted nothing");
    assert!(registers.names().name(&b, "n").await.expect("name").is_none(), "B bound nothing");
    assert_eq!(registers.routes().route(&Cell::new("c"), "n").await.expect("route").map(|route| route.value.pool), Some(a.clone()), "the route stays in A");
    assert_eq!(y.lifecycle.adopt_moved("n", &a, db).await.unwrap_err().code, "rtdb/fence-certificate");

    // A node of A reading the forged End refuses to follow its successor, to move it again, or to drop it.
    assert_eq!(w.lifecycle.wake(db, false).await.unwrap_err().code, "rtdb/fence-certificate");
    assert_eq!(w.lifecycle.move_db_out(db, &b).await.unwrap_err().code, "rtdb/fence-certificate");
    assert_eq!(w.lifecycle.end(db).await.unwrap_err().code, "rtdb/fence-certificate");
    assert_eq!(head(&log_a, db).await, ended, "A's head is as the move left it");
}

/// A certificate cut to one reply is what only a declared loss's basis may carry. On an `End` that declares no loss it
/// is a forgery, and the adopt refuses it.
#[tokio::test]
async fn a_moved_end_on_a_minority_certificate_that_declares_no_loss_is_refused() {
    let (registers, control, db, x, y, _, log_a) = moved_out_and_forged(forged_minority).await;
    let forged = forged_minority(head(&log_a, db).await.value);
    assert!(matches!(forged, Head::End { cause: EndCause::Moved { .. }, .. }));
    assert!(forged.check_basis(&log_a.database(db.0).db, log_a.verifier.as_ref(), None).is_err(), "a one-reply certificate on an End that declares no loss");
    assert_eq!(control.pool_move("n", &x.lifecycle, &y.lifecycle).await.unwrap_err().code, "rtdb/fence-certificate");
    assert!(matches!(y.db(db).head().await, Err(Refusal::NotFound)), "B adopted nothing");
    assert!(registers.names().name(&pool("b"), "n").await.expect("name").is_none());
}

/// A parked head whose certificate is forged is refused before the wake's CAS, and a timer that reads it leaves its
/// marker to fire again.
#[tokio::test]
async fn a_wake_from_a_cold_head_with_a_forged_certificate_is_refused_before_its_cas() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = SharedLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(1)))], "x", key(1));
    let forged = shared.as_writer(key(2));
    let y = node(&registers, &storage, vec![(p.clone(), forged.clone())], "y", key(2));
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    assert_eq!(x.lifecycle.park(db).await.expect("park"), Outcome::Done);
    let parked = head(&x.log, db).await;
    assert!(matches!(parked.value, Head::Cold(logkeeper_contract::ColdImage { basis: RootBasis::Checkpoint(_), .. })), "a park from Hot records its certificate");
    forged.forge(forged_signature);

    assert_eq!(y.lifecycle.wake(db, false).await.unwrap_err().code, "rtdb/fence-certificate");
    assert_eq!(head(&x.log, db).await, parked, "no CAS");
    assert!(y.lifecycle.writing().is_empty());

    // A sweep timer read through the forgery acts on nothing, and stays.
    let marker = DueMarker::of_db(p.clone(), SystemClock.unix_millis(), DueKind::Sweep, db);
    registers.timers().arm(&marker, "y").await.expect("arm");
    let runner = y.lifecycle.due_timers(100);
    assert_eq!(runner.fire(&marker, SystemClock.unix_millis()).await.unwrap_err().code, "rtdb/fence-certificate");
    assert_eq!(markers(&registers, &p, db, DueKind::Sweep).await.len(), 1, "the marker fires again");
    assert_eq!(head(&x.log, db).await, parked);
}

/// A `dispose` marker read through an `End` on a certificate short of a quorum disposes nothing and stays; read
/// through the `End` the drop sealed, it disposes the database.
#[tokio::test]
async fn a_dispose_timer_reading_an_end_on_a_minority_certificate_disposes_nothing() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = SharedLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(1)))], "x", key(1));
    let forged = shared.as_writer(key(2));
    let y = node(&registers, &storage, vec![(p.clone(), forged.clone())], "y", key(2));
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    assert_eq!(x.lifecycle.end(db).await.expect("end"), Outcome::Done);
    let ended = head(&x.log, db).await;
    assert!(matches!(ended.value, Head::End { basis: RootBasis::Checkpoint(_), cause: EndCause::Terminal { .. }, .. }), "an end from Hot records its certificate");
    forged.forge(forged_minority);
    let runner = |node: &Node| node.lifecycle.due_timers(100);
    let record = registers.shared().drops().dropped(&p, db).await.unwrap().expect("drop record");
    let expiry = drop_expiry_marker(&p, db, &record);
    let armed = markers(&registers, &p, db, DueKind::Dispose).await;
    assert_eq!(armed, vec![disposal_marker(&p, db), expiry.clone()], "the drop armed its immediate and expiry dispose timers");

    assert_eq!(runner(&y).fire(&armed[0], SystemClock.unix_millis()).await.unwrap_err().code, "rtdb/fence-certificate");
    assert!(storage.disposed.lock().is_empty(), "nothing was disposed");
    assert_eq!(markers(&registers, &p, db, DueKind::Dispose).await, armed, "the marker fires again");
    assert_eq!(head(&x.log, db).await, ended);

    runner(&x).fire(&armed[0], SystemClock.unix_millis()).await.expect("dispose");
    assert_eq!(*storage.disposed.lock(), vec![db]);
    assert_eq!(markers(&registers, &p, db, DueKind::Dispose).await, vec![expiry]);
}

/// A drop sent to a node that does not write the database arms its `dispose` marker and redirects: the head stays
/// `Hot`. The marker fires, disposes nothing, and goes. The writer's drop seals `End` and leaves one marker of its own,
/// armed after the seal; read through a forged certificate it disposes nothing and stays, and read through the checked
/// `End` it disposes the database.
#[tokio::test]
async fn a_dispose_timer_disposes_only_a_checked_end_of_a_drop() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = SharedLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(1)))], "x", key(1));
    let forged = shared.as_writer(key(2));
    let y = node(&registers, &storage, vec![(p.clone(), forged.clone())], "y", key(2));
    let runner = |node: &Node| node.lifecycle.due_timers(100);
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });

    // The drop reaches y, which arms the marker and redirects to x: nothing is sealed.
    assert_eq!(y.lifecycle.drop_name("n").await.expect("drop at y"), Outcome::Redirect { writer: key(1) });
    let early = markers(&registers, &p, db, DueKind::Dispose).await;
    assert_eq!(early.len(), 1, "the drop armed its marker before the decision");
    runner(&x).fire(&early[0], SystemClock.unix_millis()).await.expect("fire on Hot");
    assert!(storage.disposed.lock().is_empty(), "a Hot database is never disposed");
    assert!(markers(&registers, &p, db, DueKind::Dispose).await.is_empty(), "the marker of an unsealed drop goes");
    assert!(matches!(head(&x.log, db).await.value, Head::Hot { writer, .. } if writer == key(1)));
    assert_eq!(x.lifecycle.writing(), vec![db], "the writer still writes");

    // The drop at the writer seals End and leaves one marker, armed after the seal.
    assert_eq!(x.lifecycle.drop_name("n").await.expect("drop at x"), Outcome::Done);
    let ended = head(&x.log, db).await;
    assert!(matches!(ended.value, Head::End { basis: RootBasis::Checkpoint(_), cause: EndCause::Terminal { .. }, .. }));
    let record = registers.shared().drops().dropped(&p, db).await.unwrap().expect("drop record");
    let expiry = drop_expiry_marker(&p, db, &record);
    let armed = markers(&registers, &p, db, DueKind::Dispose).await;
    assert_eq!(armed, vec![disposal_marker(&p, db), expiry.clone()], "the post-seal disposal marker and durable expiry marker replace the pre-seal one");

    forged.forge(forged_signature);
    assert_eq!(runner(&y).fire(&armed[0], SystemClock.unix_millis()).await.unwrap_err().code, "rtdb/fence-certificate");
    assert!(storage.disposed.lock().is_empty(), "a forged End disposes nothing");
    assert_eq!(markers(&registers, &p, db, DueKind::Dispose).await, armed, "the marker fires again");

    runner(&x).fire(&armed[0], SystemClock.unix_millis()).await.expect("dispose");
    assert_eq!(*storage.disposed.lock(), vec![db]);
    assert_eq!(markers(&registers, &p, db, DueKind::Dispose).await, vec![expiry]);
}

#[tokio::test]
async fn a_drop_arms_its_durable_expiry_dispose_marker_with_the_drop_record_and_repairs_an_interrupted_arm() {
    use rtdb_store::directory::registers::dropped::DropRecord;

    let store = Arc::new(MemoryStore::default());
    let registers = Registers::new(store.clone());
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let other_pool = pool("other");
    let shared = SharedLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(1)))], "x", key(1));

    let fresh = created(&x, "fresh").await;
    assert_eq!(x.lifecycle.drop_name("fresh").await.expect("drop"), Outcome::Done);
    let fresh_record = registers.shared().drops().dropped(&p, fresh).await.unwrap().expect("drop record");
    let fresh_expiry = drop_expiry_marker(&p, fresh, &fresh_record);

    let interrupted = created(&x, "interrupted").await;
    let prior = DropRecord { unreadable_by_micros: 10_000, origin: Default::default() };
    registers.shared().drops().record_drop(&p, interrupted, &prior).await.unwrap();
    assert!(markers(&registers, &p, interrupted, DueKind::Dispose).await.is_empty());
    assert_eq!(x.lifecycle.end(interrupted).await.expect("retry end"), Outcome::Done);
    assert_eq!(registers.shared().drops().dropped(&p, interrupted).await.unwrap(), Some(prior.clone()));
    let prior_expiry = drop_expiry_marker(&p, interrupted, &prior);

    let restarted = Registers::new(store);
    for (db, expiry) in [(fresh, fresh_expiry), (interrupted, prior_expiry)] {
        assert_eq!(markers(&restarted, &p, db, DueKind::Dispose).await, vec![disposal_marker(&p, db), expiry.clone()]);
        assert!(restarted.timers().armed(&expiry).await.unwrap());
        let due_at_expiry = restarted.timers().due(&p, &expiry.prefix(), expiry.at, 10).await.unwrap();
        assert!(due_at_expiry.iter().any(|work| work.marker == expiry));
        assert!(markers(&restarted, &other_pool, db, DueKind::Dispose).await.is_empty());
    }
}

/// A pool move's `End` keeps the database's id alive in the successor pool, so a `dispose` marker beside it disposes
/// nothing and goes.
#[tokio::test]
async fn a_dispose_timer_beside_a_moved_end_disposes_nothing() {
    let (registers, _, db, x, _, _, _) = moved_out_and_forged(|head| head).await;
    let a = pool("a");
    let marker = DueMarker::of_db(a.clone(), SystemClock.unix_millis(), DueKind::Dispose, db);
    registers.timers().arm(&marker, "x").await.expect("arm");
    let storage = Arc::new(FakeStorage::default());
    let runner = x.lifecycle.due_timers(100);
    runner.fire(&marker, SystemClock.unix_millis()).await.expect("fire");
    assert!(storage.disposed.lock().is_empty());
    assert!(markers(&registers, &a, db, DueKind::Dispose).await.is_empty());
}

/// A database moved while it owes a sweep and a pin expiry in `A` owes both in `B` from the adopt, at the times they were
/// due; a wake-cover timer stays behind.
#[tokio::test]
async fn a_pool_move_owes_the_databases_pending_sweeps_in_the_successor_pool() {
    let (registers, _, db, _, y, _, _) = moved_out_and_forged(|head| head).await;
    let (a, b) = (pool("a"), pool("b"));
    for kind in [DueKind::Sweep, DueKind::PinExpiry, DueKind::Awake] {
        registers.timers().arm(&DueMarker::of_db(a.clone(), 1_000, kind, db), "x").await.expect("arm in A");
    }
    assert_eq!(y.lifecycle.adopt_moved("n", &a, db).await.expect("adopt"), Outcome::Done);
    for kind in [DueKind::Sweep, DueKind::PinExpiry] {
        let owed = markers(&registers, &b, db, kind).await;
        assert_eq!(owed.iter().map(|marker| marker.at).collect::<Vec<_>>(), [1_000], "{kind:?} is owed in B");
    }
    assert!(markers(&registers, &b, db, DueKind::Awake).await.is_empty());
}

/// A create abandoned before its name bound: the `unbound` timer ends the head and arms its disposal marker, and the
/// database is disposed. If that marker is lost, a sweep reading the `End` arms it again.
#[tokio::test]
async fn an_unbound_end_is_disposed_and_the_sweep_rearms_a_lost_disposal_marker() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let x = node(&registers, &storage, vec![(p.clone(), SharedLog::default().as_writer(key(1)))], "x", key(1));
    let runner = x.lifecycle.due_timers(100);
    let db = Db(uuid::Uuid::new_v4());
    x.log.heads.birth(&x.db(db).db, logkeeper_contract::Birth::empty(x.db(db).db.db, Bytes::from_static(b"empty"))).await.expect("head");
    assert_eq!(x.lifecycle.end_unbound(db, None).await.expect("end unbound"), Outcome::Gone);
    assert!(matches!(head(&x.log, db).await.value, Head::End { cause: EndCause::Terminal { .. }, .. }));
    let record = registers.shared().drops().dropped(&p, db).await.unwrap().expect("drop record");
    let expiry = drop_expiry_marker(&p, db, &record);
    let armed = markers(&registers, &p, db, DueKind::Dispose).await;
    assert_eq!(armed, vec![disposal_marker(&p, db), expiry], "the unbound End armed its immediate and expiry disposal markers");

    // The marker is lost; a sweep reading the End arms it again, and it disposes.
    registers.timers().clear(&armed[0]).await.expect("lose the marker");
    let sweep = DueMarker::of_db(p.clone(), SystemClock.unix_millis(), DueKind::Sweep, db);
    registers.timers().arm(&sweep, "x").await.expect("arm");
    runner.fire(&sweep, SystemClock.unix_millis()).await.expect("sweep");
    assert_eq!(markers(&registers, &p, db, DueKind::Dispose).await, armed, "the sweep armed the disposal marker");
    fire_disposals(&registers, &runner, &p, db).await;
    assert_eq!(*storage.disposed.lock(), vec![db]);
}

/// A drop that sealed `End` and crashed before its disposal marker, after a runner cleared the marker armed before the
/// seal: no `dispose` marker is left. The `awake` timer the wake left, or a sweep, reads the `End` and arms it again.
#[tokio::test]
async fn a_drop_that_crashed_between_its_seal_and_its_marker_is_disposed_through_the_backstop() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let x = node(&registers, &storage, vec![(p.clone(), SharedLog::default().as_writer(key(1)))], "x", key(1));
    let runner = x.lifecycle.due_timers(100);
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    // The drop's seal, with no marker after it (the one before it was cleared by a runner that read Hot).
    let current = head(&x.log, db).await;
    let through = current.value.recorded();
    x.log.heads.seal(&x.db(db).db, current.version, Next::End(Ending::Terminal { expected_end: through, memo: Bytes::new() })).await.expect("seal");
    assert!(markers(&registers, &p, db, DueKind::Dispose).await.is_empty());

    let awake = markers(&registers, &p, db, DueKind::Awake).await;
    assert!(!awake.is_empty(), "the wake left its awake timer");
    runner.fire(&awake[0], SystemClock.unix_millis()).await.expect("awake");
    assert_eq!(markers(&registers, &p, db, DueKind::Dispose).await.len(), 1, "the awake timer armed the disposal marker");
    // A sweep arms the same create-only marker: still one.
    let sweep = DueMarker::of_db(p.clone(), SystemClock.unix_millis(), DueKind::Sweep, db);
    registers.timers().arm(&sweep, "x").await.expect("arm");
    runner.fire(&sweep, SystemClock.unix_millis()).await.expect("sweep");
    assert_eq!(markers(&registers, &p, db, DueKind::Dispose).await.len(), 1);
    fire_disposals(&registers, &runner, &p, db).await;
    assert_eq!(*storage.disposed.lock(), vec![db]);
}

/// A parked database's drop that sealed `End` and crashed before its disposal marker, after a runner cleared the
/// marker armed before the seal, and was never retried: the `awake` marker the drop armed before its seal reads the
/// `End` and arms the disposal marker, and the database is disposed.
#[tokio::test]
async fn a_cold_drop_that_crashed_after_its_seal_is_disposed_through_its_awake_backstop() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let x = node(&registers, &storage, vec![(p.clone(), SharedLog::default().as_writer(key(1)))], "x", key(1));
    let runner = x.lifecycle.due_timers(100);
    let db = created(&x, "n").await;
    assert!(markers(&registers, &p, db, DueKind::Awake).await.is_empty(), "a parked database has no awake marker");
    assert_eq!(x.lifecycle.end(db).await.expect("end"), Outcome::Done);
    assert!(matches!(head(&x.log, db).await.value, Head::End { cause: EndCause::Terminal { .. }, .. }));
    // The crash: no disposal marker survives the seal.
    for marker in markers(&registers, &p, db, DueKind::Dispose).await {
        registers.timers().clear(&marker).await.expect("lose the marker");
    }
    let backstop = markers(&registers, &p, db, DueKind::Awake).await;
    assert_eq!(backstop.len(), 1, "the drop armed an awake backstop before its seal");
    runner.fire(&backstop[0], backstop[0].at).await.expect("backstop");
    assert_eq!(markers(&registers, &p, db, DueKind::Dispose).await.len(), 1, "the backstop armed the disposal marker");
    fire_disposals(&registers, &runner, &p, db).await;
    assert_eq!(*storage.disposed.lock(), vec![db]);
}

/// An `awake` marker on a parked head settles without waking it: what the Cold drop's backstop does when the drop
/// never sealed.
#[tokio::test]
async fn an_awake_marker_on_a_cold_head_settles_without_waking_it() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let x = node(&registers, &storage, vec![(p.clone(), SharedLog::default().as_writer(key(1)))], "x", key(1));
    let runner = x.lifecycle.due_timers(100);
    let db = created(&x, "n").await;
    let parked = head(&x.log, db).await;
    let marker = DueMarker::of_db(p.clone(), SystemClock.unix_millis(), DueKind::Awake, db);
    registers.timers().arm(&marker, "x").await.expect("arm");
    runner.fire(&marker, marker.at).await.expect("fire");
    assert_eq!(head(&x.log, db).await, parked, "nothing woke it");
    assert!(x.lifecycle.writing().is_empty());
    assert!(markers(&registers, &p, db, DueKind::Awake).await.is_empty(), "the marker settled");
    assert!(markers(&registers, &p, db, DueKind::Dispose).await.is_empty());
}

/// A pin expiry judged on a fresh keeper witness (IDEAL §0): re-armed at the gap until its `lo` passes the expiry, then
/// one collection pass, on a `Cold` or a `Hot` head, never waking or writing.
#[tokio::test]
async fn a_pin_expiry_collects_by_witnessed_time_without_waking_or_writing() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = SharedLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(1)))], "x", key(1));
    let runner = x.lifecycle.due_timers(100);
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    assert_eq!(x.lifecycle.park(db).await.expect("park"), Outcome::Done);
    let parked = head(&x.log, db).await;
    assert!(matches!(parked.value, Head::Cold(logkeeper_contract::ColdImage { basis: RootBasis::Checkpoint(_), .. })), "parked on its checkpoint");
    let expires: Millis = 1_000_000;
    let expiry = DueMarker::of_db(p.clone(), expires, DueKind::PinExpiry, db);
    registers.timers().arm(&expiry, "x").await.expect("arm");

    // The keepers' clocks stand 100 ms short of the expiry, whatever this node's clock says.
    shared.set_time((expires - 100) * 1_000);
    runner.fire(&expiry, expires + 60_000).await.expect("a pin not yet expired by witnessed time");
    assert!(storage.collected.lock().is_empty(), "nothing is collected before the witness passes the expiry");
    let later = markers(&registers, &p, db, DueKind::PinExpiry).await;
    assert_eq!(later.len(), 1, "re-armed once");
    assert_eq!(later[0].at, expires + 60_000 + 101, "at the witness's gap to the expiry");

    // One keeper's clock lags: the witness's `lo` is its, still short of the expiry, though the others are past it.
    shared.set_time((expires + 1) * 1_000);
    shared.skew(logkeeper_contract::KeeperId(1), -2_000);
    runner.fire(&later[0], later[0].at).await.expect("a lagging keeper holds the pin");
    assert!(storage.collected.lock().is_empty(), "judged on the witness's lo, not its hi");
    let again = markers(&registers, &p, db, DueKind::PinExpiry).await;
    assert_eq!(again.len(), 1, "re-armed again");
    assert_eq!(registers.timers().marker_name(&again[0]).await.expect("name").as_deref(), Some("expires:1000000"), "the expiry rides along");

    shared.skew(logkeeper_contract::KeeperId(1), 0);
    runner.fire(&again[0], again[0].at).await.expect("pin expiry");
    assert_eq!(*storage.collected.lock(), vec![db], "one collection pass, which may take the pinned root");
    assert_eq!(head(&x.log, db).await, parked, "nothing woke it or wrote to its head");
    assert!(x.lifecycle.writing().is_empty(), "no writer opened");
    assert!(markers(&registers, &p, db, DueKind::PinExpiry).await.is_empty(), "the marker settled and nothing re-armed it");

    // A `Hot` head is judged the same way: one collection pass, and its writer and head are left alone.
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    let awake = head(&x.log, db).await;
    let hot = DueMarker::of_db(p.clone(), expires, DueKind::PinExpiry, db);
    registers.timers().arm(&hot, "x").await.expect("arm");
    runner.fire(&hot, expires).await.expect("pin expiry on a Hot head");
    assert_eq!(*storage.collected.lock(), vec![db, db]);
    assert_eq!(head(&x.log, db).await, awake, "nothing sealed");
    assert!(markers(&registers, &p, db, DueKind::PinExpiry).await.is_empty());

    // A witness the keepers cannot give leaves the marker for the next pass.
    let failing = shared.as_writer(key(1));
    failing.inject(LogCall::Witness, WriteError::unknown(logkeeper_contract::UnknownCause::Keepers));
    let blind = node(&registers, &storage, vec![(p.clone(), failing)], "x", key(1));
    registers.timers().arm(&hot, "x").await.expect("arm");
    assert!(blind.lifecycle.due_timers(100).fire(&hot, expires).await.is_err(), "no witness, no judgement");
    assert_eq!(markers(&registers, &p, db, DueKind::PinExpiry).await.len(), 1, "the marker stays");
    assert_eq!(storage.collected.lock().len(), 2, "nothing more collected");
}

#[tokio::test]
async fn a_source_timer_wakes_only_its_observed_parked_epoch() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let pool = pool("p");
    let node = node(&registers, &storage, vec![(pool.clone(), SharedLog::default().as_writer(key(1)))], "x", key(1));
    let db = created(&node, "source").await;
    assert_eq!(node.lifecycle.wake(db, false).await.unwrap(), Outcome::Writing { db });
    assert_eq!(node.lifecycle.park(db).await.unwrap(), Outcome::Done);
    let (parked, epoch) = node.db(db).head_with_epoch().await.unwrap();
    let timers = registers.timers();
    let runner = node.lifecycle.due_timers(100);

    let stale = DueMarker::of_db(pool.clone(), epoch as i64 - 1, DueKind::Source, db);
    timers.arm_named(&stale, "source-watch", Some(&format!("source-epoch:{}", epoch - 1))).await.unwrap();
    runner.fire(&stale, stale.at).await.unwrap();
    assert_eq!(head(&node.log, db).await, parked);

    let ready = DueMarker::of_db(pool.clone(), epoch as i64, DueKind::Source, db);
    timers.arm_named(&ready, "source-watch", Some(&format!("source-epoch:{epoch}"))).await.unwrap();
    runner.fire(&ready, ready.at).await.unwrap();
    assert!(matches!(head(&node.log, db).await.value, Head::Hot { .. }));
    assert!(markers(&registers, &pool, db, DueKind::Source).await.is_empty());
}

/// A dropped database storage already tombstoned: a sweep reading its `End` arms nothing.
#[tokio::test]
async fn a_sweep_beside_a_disposed_drop_arms_nothing() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let x = node(&registers, &storage, vec![(p.clone(), SharedLog::default().as_writer(key(1)))], "x", key(1));
    let runner = x.lifecycle.due_timers(100);
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.drop_name("n").await.expect("drop"), Outcome::Done);
    let record = registers.shared().drops().dropped(&p, db).await.unwrap().expect("drop record");
    let expiry = drop_expiry_marker(&p, db, &record);
    fire_disposals(&registers, &runner, &p, db).await;
    assert_eq!(*storage.disposed.lock(), vec![db]);
    assert_eq!(markers(&registers, &p, db, DueKind::Dispose).await, vec![expiry.clone()]);

    let sweep = DueMarker::of_db(p.clone(), SystemClock.unix_millis(), DueKind::Sweep, db);
    registers.timers().arm(&sweep, "x").await.expect("arm");
    runner.fire(&sweep, SystemClock.unix_millis()).await.expect("sweep");
    assert_eq!(markers(&registers, &p, db, DueKind::Dispose).await, vec![expiry], "a disposed database gets no new marker");
    assert!(markers(&registers, &p, db, DueKind::Sweep).await.is_empty(), "the sweep settled");
}

// -------------------------------------------------------------------------------------------------
// Gate 5: a stale ring gives a redirect

#[tokio::test]
async fn another_pool_cannot_replace_an_unfinished_lifecycle_route() {
    let registers = registers();
    let cell = Cell::new("c");
    let routes = Control { registers: registers.clone(), cell: cell.clone() };
    let (a, b) = (pool("a"), pool("b"));
    routes.registers.routes().claim_route(&routes.cell, "orders", &a, Tier::Standard).await.unwrap();
    assert_eq!(routes.registers.routes().claim_route(&routes.cell, "orders", &b, Tier::Standard).await.unwrap_err().code, "rtdb/name-taken");
    assert_eq!(registers.routes().route(&cell, "orders").await.unwrap().unwrap().value.pool, a);
}

#[tokio::test]
async fn a_request_sent_by_a_stale_ring_is_redirected_to_the_writer() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = SharedLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(1)))], "x", key(1));
    let y = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(2)))], "y", key(2));
    advertise(&registers, &p, "x", key(1)).await;
    let control = Control { registers: registers.clone(), cell: Cell::new("c") };
    control.registers.routes().claim_route(&control.cell, "n", &p, Tier::Standard).await.expect("route");
    let db = created(&x, "n").await;
    let edge = Edge::new(registers.clone(), Cell::new("c"), Duration::from_secs(60), None, &crate::TestHostClock);
    let authority = crate::identity::FakeAuthority::new(Arc::new(SystemClock), Duration::from_secs(60), rtdb_identity::UrnSubjectCodec::rtdb()).unwrap();
    let client = rtdb_cell::membership::MembershipClient::new("c", authority.trust()).unwrap();
    edge.membership().refresh_node(&registers, &client, &p, &NodeId::new("x"), &SystemClock, Duration::from_secs(10), false).await.unwrap();
    // The edge caches a ring in which only x exists.
    let resolved = edge.resolve("n").await.expect("resolve");
    assert_eq!(resolved.candidates.iter().map(|candidate| candidate.key.node.as_str()).collect::<Vec<_>>(), vec!["x"]);
    // y joins and becomes the writer; the cached ring does not know it.
    advertise(&registers, &p, "y", key(2)).await;
    assert_eq!(y.lifecycle.wake(db, false).await.expect("y wakes"), Outcome::Writing { db });
    // The request goes to x, which re-reads the head and redirects; the edge maps the key to y's address.
    let answer = x.lifecycle.wake(db, false).await.expect("x answers");
    assert_eq!(answer, Outcome::Redirect { writer: key(2) });
    let EdgeNext::To(writer) = edge.follow("n", &p, db, &answer).await.expect("follow") else { panic!("no redirect") };
    assert_eq!(writer.key.node.as_str(), "y");
    assert_eq!(writer.record.addr, "y:7000");
    assert_eq!(edge.ring(&p, db)[0].key.node.as_str(), "y", "the cache now leads with the writer");
    assert!(x.lifecycle.writing().is_empty());
}

// -------------------------------------------------------------------------------------------------
// Declared loss

#[tokio::test]
async fn a_declared_loss_needs_confirmed_termination() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let o = node(&registers, &storage, vec![(p.clone(), SharedLog::default().as_writer(key(3)))], "o", key(3));
    let refused = o.lifecycle.declare_lost("n", &LossEvidence { confirmed: false, ..evidence() }).await.unwrap_err();
    assert_eq!(refused.code, "rtdb.multi/loss-unconfirmed");
    let one_keeper = o.lifecycle.declare_lost("n", &LossEvidence { keepers: vec![1, 1], ..evidence() }).await.unwrap_err();
    assert_eq!(one_keeper.code, "rtdb.multi/loss-unconfirmed", "two distinct keepers are named");
    assert_eq!(refused.code, "rtdb.multi/loss-unconfirmed");
}

/// A declaration Logkeeper refused leaves its successor `D′` forked while `D` stays `Hot`: no lost `End` names `D′`, so
/// it is refused service. A declaration that seals `End{successor: D″, lost}` and moves the name lets `D″` serve.
#[tokio::test]
async fn a_loss_successor_serves_only_once_its_parents_lost_end_names_it() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = SharedLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(1)))], "x", key(1));
    let o = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(3)))], "o", key(3));
    let db = created(&x, "n").await;
    // Flushed once: its newest checkpoint, the parked root a later wake continues, is what survives the loss.
    let durable = parked_checkpoint(&x, db).await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    let before = head(&o.log, db).await;
    let Head::Hot { genesis, .. } = &before.value else { panic!("awake") };
    // The keepers holding the segment are gone; the operator terminated them.
    shared.silence(key(1));
    shared.lose_quorum(genesis.id());
    let evidence = || LossEvidence { keepers: genesis.members[..2].iter().map(|member| member.keeper.0).collect(), ..evidence() };

    let orphan = Db(uuid::Uuid::new_v4());
    let point = storage.loss_successor_root(db, DurablePoint::Checkpoint(Box::new(durable.clone())), orphan).await.expect("successor root");
    o.log.heads.birth(&o.db(orphan).db, logkeeper_contract::Birth::empty(o.db(orphan).db.db, point.fork_root)).await.expect("create");
    assert_eq!(head(&o.log, db).await, before, "the refused declaration sealed nothing");
    assert_eq!(o.lifecycle.wake(orphan, false).await.unwrap_err().code, LOSS_UNDECLARED);
    assert_eq!(registers.names().name(&p, "n").await.expect("name").and_then(|name| name.value.serving()), Some(db));

    let (Outcome::Created { db: successor }, surviving) = o.lifecycle.declare_lost_surviving("n", &evidence()).await.expect("declare") else {
        panic!("no successor")
    };
    assert_eq!(surviving, Some(ROOT_CUT), "the prefix D and D′ share is D′'s root's cut");
    let Head::End { cause: EndCause::Lost { successor: Some((_, named)) }, .. } = head(&o.log, db).await.value else { panic!("D did not end lost") };
    assert_eq!(named, log_db(successor), "the head records the successor link");
    let Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through, .. }, basis: RootBasis::Fork { parent, cap }, .. }) = head(&o.log, successor).await.value else {
        panic!("D′ is adopted on a `RootBasis::Fork`")
    };
    let Predecessor::Checkpoint(continued) = &genesis.predecessor else { panic!("D was woken from its parked checkpoint") };
    assert_eq!(*parent, durable, "D′ forks from D's newest checkpoint");
    assert_eq!(**continued, durable, "the one D's awake head continues");
    assert_eq!((cap, through), (durable.through, durable.through));
    assert_eq!(registers.names().name(&p, "n").await.expect("name").and_then(|name| name.value.serving()), Some(successor));
    // The lost head carries the minority's certificate, which every reader accepts for a declared loss: it answers
    // Gone (the name binds the successor), not Elsewhere in its own pool.
    assert_eq!(o.lifecycle.wake(db, false).await.expect("the lost head reads back"), Outcome::Gone);
    assert_eq!(o.lifecycle.wake(successor, false).await.expect("serves"), Outcome::Writing { db: successor });
    assert_eq!(o.lifecycle.wake(orphan, false).await.unwrap_err().code, LOSS_UNDECLARED, "the End names another successor");
}

/// The newest revision of `db`'s lineage manifest in the storage double's objects, as storage frames it: one format
/// byte, then JSON.
async fn lineage_manifest(objects: &crate::memory_store::MemoryStore, db: Db) -> serde_json::Value {
    use rtdb_unit_store::ObjectStore;
    let prefix = rtdb_store::key::ObjectKey::new(format!("lineage/{}", db.0.simple())).unwrap();
    let newest = objects.list(Some(&prefix)).await.unwrap().into_iter().map(|object| object.key).max_by(|a, b| a.as_str().cmp(b.as_str()))
        .expect("a lineage manifest");
    serde_json::from_slice(&objects.read_object(&newest, ObjectRead::Fresh).await.unwrap()[1..]).expect("a lineage manifest body")
}

/// `db`, awake on `x` and never flushed, whose segment's keepers the operator terminated: declared lost from `o`.
async fn lose_unflushed(shared: &SharedLog, x: &Node, o: &Node, name: &str, db: Db) -> Db {
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    let Head::Hot { genesis, .. } = head(&o.log, db).await.value else { panic!("awake") };
    assert!(matches!(genesis.predecessor, Predecessor::Empty | Predecessor::Root { .. }), "woken from its birth, never flushed");
    shared.silence(key(1));
    shared.lose_quorum(genesis.id());
    let evidence = LossEvidence { keepers: genesis.members[..2].iter().map(|member| member.keeper.0).collect(), ..evidence() };
    let Outcome::Created { db: successor } = o.lifecycle.declare_lost(name, &evidence).await.expect("declare") else { panic!("no successor") };
    successor
}

/// A database created and lost before any flush: what survives is its birth, `Empty`. The keepers record the loss as
/// `Lost{durable: Empty}` from `End{durable: None}`, the successor is created empty in the lost database's family, and
/// the name binds it, which serves.
#[tokio::test]
async fn a_never_flushed_created_databases_loss_creates_an_empty_successor() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = SharedLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(1)))], "x", key(1));
    let o = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(3)))], "o", key(3));
    let db = created(&x, "n").await;
    let successor = lose_unflushed(&shared, &x, &o, "n", db).await;

    let ended = head(&o.log, db).await.value;
    assert!(matches!(&ended, Head::End { basis: RootBasis::Lost { durable: DurablePoint::Empty, .. }, end: Lsn(0),
        cause: EndCause::Lost { successor: Some((_, named)) }, .. } if *named == log_db(successor)), "lost on its empty birth, naming the successor: {ended:?}");
    assert!(matches!(head(&o.log, successor).await.value, Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through: Lsn(0), .. }, basis: RootBasis::Empty, .. })), "created empty");
    assert_eq!(registers.names().name(&p, "n").await.expect("name").and_then(|name| name.value.serving()), Some(successor));
    assert_eq!(rtdb_unit_store::crypt::lineage_secrets::lineage_of(storage.objects.as_ref(), successor.0).await.expect("family"), db.0, "it joins the lost database's family");
    assert_eq!(o.lifecycle.wake(successor, false).await.expect("serves"), Outcome::Writing { db: successor });
}

/// A fork child lost before any flush of its own: what survives is its birth, `Fork{parent, cap}`. The keepers record
/// `Lost{durable: Fork}`; the successor adopts that same basis, the fork edge to it is in the parent's lineage manifest,
/// and it joins the parent's family; the name binds it.
#[tokio::test]
async fn a_never_flushed_fork_childs_loss_adopts_its_fork_root_basis_with_the_parents_edge() {
    let (registers, storage, o, parent, child, born, successor) = lost_fork_child().await;
    let p = pool("p");
    let ended = head(&o.log, child).await.value;
    let Head::End { basis: RootBasis::Lost { durable: DurablePoint::Fork { parent: from, cap }, .. }, cause: EndCause::Lost { successor: Some((_, named)) }, .. } = &ended
    else { panic!("lost on its fork birth: {ended:?}") };
    assert_eq!(RootBasis::Fork { parent: from.clone(), cap: *cap }, born, "the durable point is the child's birth basis");
    assert_eq!(*named, log_db(successor));
    let Head::Cold(logkeeper_contract::ColdImage { basis, .. }) = head(&o.log, successor).await.value else { panic!("the successor is born parked") };
    assert_eq!(basis, born, "the successor adopts the lost child's `RootBasis::Fork`");
    assert_eq!(registers.names().name(&p, "c").await.expect("name").and_then(|name| name.value.serving()), Some(successor));
    assert!(lineage_manifest(&storage.objects, parent).await["edges"].get(successor.to_string()).is_some(),
        "the fork edge to the successor is in the parent's lineage manifest");
    assert_eq!(rtdb_unit_store::crypt::lineage_secrets::lineage_of(storage.objects.as_ref(), successor.0).await.expect("family"), parent.0, "it joins the parent's family");
}

/// The successor of a never-flushed fork child serves once the child's lost `End` names it.
#[tokio::test]
async fn a_never_flushed_fork_childs_loss_successor_serves() {
    let (_, _, o, _, _, _, successor) = lost_fork_child().await;
    assert_eq!(o.lifecycle.wake(successor, false).await.expect("serves"), Outcome::Writing { db: successor });
}

/// The fork edge to a never-flushed fork child's successor is named as every other fork edge is, by the child's
/// `Db` name, so `ForkStorage::close_fork_edge(parent, successor)` (its `fork_edge` timer) closes it.
#[tokio::test]
async fn a_never_flushed_fork_childs_loss_successor_edge_is_named_as_close_fork_edge_closes_it() {
    let (_, storage, _, parent, _, _, successor) = lost_fork_child().await;
    assert!(lineage_manifest(&storage.objects, parent).await["edges"].get(successor.to_string()).is_some());
}

/// A parent parked on a root of its own, its fork child `c`, and that child lost before any flush of its own: the
/// registers, the storage double, the declaring node, the parent, the child, the child's birth basis and the successor.
async fn lost_fork_child() -> (Registers, Arc<FakeStorage>, Node, Db, Db, RootBasis, Db) {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = SharedLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(1)))], "x", key(1));
    let o = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(3)))], "o", key(3));
    let parent = created(&x, "n").await;
    parked_checkpoint(&x, parent).await;
    let Outcome::Created { db: child } = x.lifecycle.fork("n", "c", None, ChildWindow { asked: None, cap: rtdb_fold_persisted::meta::MAX_HISTORY_WINDOW })
        .await.expect("fork") else { panic!("no child") };
    let Head::Cold(logkeeper_contract::ColdImage { basis: born, .. }) = head(&x.log, child).await.value else { panic!("a fork child is born parked") };
    let successor = lose_unflushed(&shared, &x, &o, "c", child).await;
    (registers, storage, o, parent, child, born, successor)
}

/// A declaration whose keepers' quorum still answers: the writer died, but the keepers did not. Logkeeper refuses the
/// lost seal `NotLost` and writes nothing; the declaration answers not-lost, disposes of the `D′` it made, keeps the
/// name on `D`, and fails `D` over to the declaring node. A retry finds `D` failed over and makes no second `D′`.
#[tokio::test]
async fn a_declared_loss_with_a_reachable_quorum_fails_over_and_disposes_of_its_successor() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = SharedLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(1)))], "x", key(1));
    let o = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(3)))], "o", key(3));
    let runner = o.lifecycle.due_timers(100);
    let db = created(&x, "n").await;
    parked_checkpoint(&x, db).await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    let Head::Hot { genesis, .. } = head(&o.log, db).await.value else { panic!("awake") };
    // The writer died; the operator wrongly believes the keepers did too.
    shared.silence(key(1));
    let evidence = || LossEvidence { keepers: genesis.members[..2].iter().map(|member| member.keeper.0).collect(), ..evidence() };

    let refused = o.lifecycle.declare_lost("n", &evidence()).await.unwrap_err();
    assert_eq!(refused.code, NOT_LOST);
    let after = head(&o.log, db).await;
    let Head::Hot { writer, genesis: next, .. } = &after.value else { panic!("D is not served: {:?}", after.value) };
    assert_eq!(*writer, key(3), "D failed over to the declaring node");
    assert!(matches!(&next.predecessor, Predecessor::Segment { id, .. } if *id == genesis.id()), "sealed onward from the fenced segment");
    assert_eq!(o.lifecycle.writing(), vec![db], "served at the same id");
    assert_eq!(registers.names().name(&p, "n").await.expect("name").and_then(|name| name.value.serving()), Some(db), "the name still binds D");

    let successors = storage.successors.lock().clone();
    assert_eq!(successors.len(), 1, "one D′ was made before the seal");
    let orphan = successors[0];
    assert!(matches!(head(&o.log, orphan).await.value, Head::End { cause: EndCause::Terminal { .. }, .. }), "D′ was ended");
    assert!(markers(&registers, &p, orphan, DueKind::Fork).await.is_empty(), "its fork timer settled");
    let orphan_record = registers.shared().drops().dropped(&p, orphan).await.unwrap().expect("orphan drop record");
    assert_eq!(
        markers(&registers, &p, orphan, DueKind::Dispose).await,
        vec![disposal_marker(&p, orphan), drop_expiry_marker(&p, orphan, &orphan_record)],
        "D′ carries its immediate and expiry disposal markers",
    );
    fire_disposals(&registers, &runner, &p, orphan).await;
    assert_eq!(*storage.disposed.lock(), vec![orphan], "no D′ is left undisposed");

    // The retry: D is Hot on a segment sealed onward by a quorum from the one the evidence names.
    let retried = o.lifecycle.declare_lost("n", &evidence()).await.unwrap_err();
    assert_eq!(retried.code, NOT_LOST);
    assert_eq!(storage.successors.lock().len(), 1, "the retry made no second D′");
    assert_eq!(head(&o.log, db).await, after, "the retry sealed nothing");
    assert_eq!(registers.names().name(&p, "n").await.expect("name").and_then(|name| name.value.serving()), Some(db));

    // Parked since: still not lost, and still no D′.
    assert_eq!(o.lifecycle.park(db).await.expect("park"), Outcome::Done);
    assert_eq!(o.lifecycle.declare_lost("n", &evidence()).await.unwrap_err().code, NOT_LOST);
    assert_eq!(storage.successors.lock().len(), 1);
}

// -------------------------------------------------------------------------------------------------
// Root retirement

#[tokio::test]
async fn a_collect_timer_collects_its_database_without_waking_it() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = SharedLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(1)))], "x", key(1));
    let db = created(&x, "n").await;
    x.lifecycle.park(db).await.expect("park");
    let parked = head(&x.log, db).await;
    let at = SystemClock.unix_millis();
    registers.timers().arm(&DueMarker::of_db(p.clone(), at, DueKind::Collect, db), "x").await.expect("arm");

    let runner = x.lifecycle.due_timers(100);
    let armed = markers(&registers, &p, db, DueKind::Collect).await;
    runner.pass_prefix(armed[0].prefix(), armed[0].at).await.expect("pass");

    assert_eq!(*storage.collected.lock(), vec![db]);
    assert_eq!(head(&x.log, db).await.version, parked.version, "the database stayed parked");
    assert!(markers(&registers, &p, db, DueKind::Collect).await.is_empty());
}

// -------------------------------------------------------------------------------------------------
// Abandoned fork edges

#[tokio::test]
async fn a_fork_whose_edge_close_failed_has_it_closed_by_its_fork_edge_timer() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = SharedLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(1)))], "x", key(1));
    let parent = created(&x, "n").await;
    // Parked on a root of its own: a database forks once it has one.
    parked_checkpoint(&x, parent).await;

    storage.refuse_close.store(true, Ordering::SeqCst);
    let Outcome::Created { db: child } = x.lifecycle.fork("n", "c", None, ChildWindow { asked: None, cap: rtdb_fold_persisted::meta::MAX_HISTORY_WINDOW }).await.expect("fork") else { panic!("no child") };
    assert!(storage.closed_edges.lock().is_empty());
    let armed = markers(&registers, &p, child, DueKind::ForkEdge).await;
    assert_eq!(armed.len(), 1, "the edge's timer stays armed while the edge is open");

    storage.refuse_close.store(false, Ordering::SeqCst);
    let runner = x.lifecycle.due_timers(100);
    runner.pass_prefix(armed[0].prefix(), armed[0].at).await.expect("pass");
    assert_eq!(*storage.closed_edges.lock(), vec![(parent, child)], "the timer closes the edge");
    assert!(matches!(head(&x.log, parent).await.value, Head::Cold(..)), "closing the edge left the parent parked");
    assert!(x.lifecycle.writing().is_empty(), "nothing woke the parent");
    assert!(markers(&registers, &p, child, DueKind::ForkEdge).await.is_empty());
}

#[tokio::test]
async fn an_awake_parent_forks_without_parking_and_its_child_names_the_checkpoint_the_parent_flushed() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = SharedLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(1)))], "x", key(1));
    let parent = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(parent, false).await.expect("wake"), Outcome::Writing { db: parent });
    let awake = head(&x.log, parent).await;
    let Head::Hot { genesis, .. } = &awake.value else { panic!("awake") };

    let Outcome::Created { db: child } = x.lifecycle.fork("n", "c", None, ChildWindow { asked: None, cap: rtdb_fold_persisted::meta::MAX_HISTORY_WINDOW }).await.expect("fork") else { panic!("no child") };
    assert_eq!(head(&x.log, parent).await, awake, "the parent kept its segment: nothing parked it");
    assert_eq!(x.lifecycle.writing(), vec![parent]);
    let born = head(&x.log, child).await;
    let Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through: cut, .. }, basis: RootBasis::Fork { parent: named, cap }, .. }) = &born.value else { panic!("on a `RootBasis::Fork`") };
    assert_eq!(named.db.db.0, parent.0.as_u128());
    let CheckpointEvidence::Committed { genesis: flushed, .. } = &named.evidence else { panic!("a flush's checkpoint") };
    assert_eq!(flushed.id(), genesis.id(), "cut by the parent's own writer on the segment it keeps writing");
    assert_eq!(*cap, named.through);
    assert_eq!(cut, cap, "the child's log continues from that checkpoint");
    assert_eq!(born.version, HeadVersion(1));
}

#[tokio::test]
async fn a_fork_that_closes_its_own_edge_clears_its_fork_edge_timer() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = SharedLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(1)))], "x", key(1));
    let parent = created(&x, "n").await;
    // Parked on a root of its own: a database forks once it has one.
    parked_checkpoint(&x, parent).await;

    let Outcome::Created { db: child } = x.lifecycle.fork("n", "c", None, ChildWindow { asked: None, cap: rtdb_fold_persisted::meta::MAX_HISTORY_WINDOW }).await.expect("fork") else { panic!("no child") };
    assert_eq!(*storage.closed_edges.lock(), vec![(parent, child)]);
    assert!(markers(&registers, &p, child, DueKind::ForkEdge).await.is_empty());
}

// -------------------------------------------------------------------------------------------------
// History window (O7)

/// Setting the window and reading restore points run on the writer: a parked database wakes on the node asked, a
/// second node redirects to it, and a window past 35 days refuses before anything is touched.
#[tokio::test]
async fn history_window_and_restore_points_run_on_the_writer() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = SharedLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(1)))], "x", key(1));
    let y = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(2)))], "y", key(2));
    let db = created(&x, "n").await;
    let day = Duration::from_secs(86_400);
    assert_eq!(x.lifecycle.set_history_window("n", day).await.expect("set"), Outcome::Done);
    assert_eq!(x.lifecycle.writing(), vec![db], "the parked database woke on x");
    assert_eq!(y.lifecycle.set_history_window("n", day).await.expect("set on y"), Outcome::Redirect { writer: key(1) });
    let (outcome, points) = x.lifecycle.restore_points("n").await.expect("restore points");
    assert_eq!(outcome, Outcome::Done);
    assert_eq!(points.expect("points").readable_floor.history_window_secs, 86_400);
    let (outcome, points) = y.lifecycle.restore_points("n").await.expect("restore points on y");
    assert_eq!((outcome, points), (Outcome::Redirect { writer: key(1) }, None));
    let refused = x.lifecycle.set_history_window("n", rtdb_fold_persisted::meta::MAX_HISTORY_WINDOW + Duration::from_secs(1)).await.unwrap_err();
    assert_eq!(refused.code, "rtdb.multi/history-window");
    assert_eq!(*storage.window.lock(), day);
}

// -------------------------------------------------------------------------------------------------
// The tier on the route (O7)

const DAY: Duration = Duration::from_secs(86_400);

/// A `free` create is born keeping 1 day, with no second step; a create asking 2 days is refused and nothing exists;
/// the node refuses a wider window at set and at fork too.
#[tokio::test]
async fn a_free_database_is_born_at_one_day_and_the_node_refuses_more() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let x = node(&registers, &storage, vec![(p.clone(), SharedLog::default().as_writer(key(1)))], "x", key(1));
    let log = x.log.clone();
    let control = Control { registers: registers.clone(), cell: Cell::new("c") };
    control.registers.routes().claim_route(&control.cell, "n", &p, Tier::Free).await.expect("route");
    assert_eq!(x.lifecycle.tier("n").await.expect("tier"), Tier::Free);
    let Outcome::Created { db } = x.lifecycle.create_windowed("n", None).await.expect("create") else { panic!("not created") };
    assert_eq!(storage.born.lock().get(&db), Some(&DAY), "a free create is born at 1 d");
    assert!(x.lifecycle.writing().is_empty(), "nothing woke to set the window after the create");
    assert!(matches!(head(&log, db).await.value, Head::Cold(..)), "the new database is still cold");
    // The control process checks too, but the node re-reads the route and refuses on its own.
    let refused = x.lifecycle.set_history_window("n", 2 * DAY).await.unwrap_err();
    assert_eq!(refused.code, "rtdb.multi/history-window");

    control.registers.routes().claim_route(&control.cell, "m", &p, Tier::Free).await.expect("route");
    let before = storage.born.lock().len();
    assert_eq!(x.lifecycle.create_windowed("m", Some(2 * DAY)).await.unwrap_err().code, "rtdb.multi/history-window");
    assert!(registers.names().name(&p, "m").await.expect("name").is_none(), "no name");
    assert_eq!(storage.born.lock().len(), before, "no root was written: nothing exists");

    control.registers.routes().claim_route(&control.cell, "c", &p, Tier::Free).await.expect("route");
    assert_eq!(x.lifecycle.fork_windowed("n", "c", None, Some(2 * DAY)).await.unwrap_err().code, "rtdb.multi/history-window");
    assert!(registers.names().name(&p, "c").await.expect("name").is_none());
    assert_eq!(storage.born.lock().len(), before, "the refused fork wrote no root");
}

/// A fork with no window is born keeping the parent's, capped by the child's tier: a `standard` child of a 3 d parent
/// keeps 3 d, a `free` one 1 d. Neither wakes anything to narrow it afterwards.
#[tokio::test]
async fn a_fork_inherits_the_parents_window_capped_by_the_childs_tier() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let x = node(&registers, &storage, vec![(p.clone(), SharedLog::default().as_writer(key(1)))], "x", key(1));
    let control = Control { registers: registers.clone(), cell: Cell::new("c") };
    control.registers.routes().claim_route(&control.cell, "n", &p, Tier::Standard).await.expect("route");
    let Outcome::Created { db: parent } = x.lifecycle.create_windowed("n", Some(3 * DAY)).await.expect("create") else { panic!("not created") };
    assert_eq!(storage.born.lock().get(&parent), Some(&(3 * DAY)));
    parked_checkpoint(&x, parent).await;

    control.registers.routes().claim_route(&control.cell, "s", &p, Tier::Standard).await.expect("route");
    let Outcome::Created { db: standard } = x.lifecycle.fork_windowed("n", "s", None, None).await.expect("fork") else { panic!("no child") };
    assert_eq!(storage.born.lock().get(&standard), Some(&(3 * DAY)), "a standard child keeps the parent's window");

    control.registers.routes().claim_route(&control.cell, "f", &p, Tier::Free).await.expect("route");
    let Outcome::Created { db: free } = x.lifecycle.fork_windowed("n", "f", None, None).await.expect("fork") else { panic!("no child") };
    assert_eq!(storage.born.lock().get(&free), Some(&DAY), "a free child is born at its tier's cap");
    assert!(x.lifecycle.writing().is_empty(), "no child woke for a second step");

    control.registers.routes().claim_route(&control.cell, "k", &p, Tier::Free).await.expect("route");
    let Outcome::Created { db: asked } = x.lifecycle.fork_windowed("n", "k", None, Some(DAY / 2)).await.expect("fork") else { panic!("no child") };
    assert_eq!(storage.born.lock().get(&asked), Some(&(DAY / 2)), "an asked window within the cap is the child's");
}

/// `set_tier`: a downgrade rewrites the route and then narrows a 7 d window to the 1 d cap; an upgrade rewrites only
/// the route, after which 35 d is allowed.
#[tokio::test]
async fn a_downgrade_narrows_the_window_and_an_upgrade_allows_35_days() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let x = node(&registers, &storage, vec![(p.clone(), SharedLog::default().as_writer(key(1)))], "x", key(1));
    let control = Control { registers: registers.clone(), cell: Cell::new("c") };
    control.registers.routes().claim_route(&control.cell, "n", &p, Tier::Standard).await.expect("route");
    created(&x, "n").await;
    assert_eq!(x.lifecycle.set_history_window("n", 7 * DAY).await.expect("set"), Outcome::Done);

    assert_eq!(control.set_tier("n", Tier::Free, x.lifecycle.as_ref()).await.expect("downgrade"), Outcome::Done);
    let route = registers.routes().route(&Cell::new("c"), "n").await.expect("route").expect("routed").value;
    assert_eq!((route.pool, route.tier), (p.clone(), Tier::Free));
    assert_eq!(*storage.window.lock(), DAY, "the 7 d window was narrowed to the free cap");
    // A repeat finds nothing left to do.
    assert_eq!(control.set_tier("n", Tier::Free, x.lifecycle.as_ref()).await.expect("repeat"), Outcome::Done);

    assert_eq!(control.set_tier("n", Tier::Standard, x.lifecycle.as_ref()).await.expect("upgrade"), Outcome::Done);
    assert_eq!(*storage.window.lock(), DAY, "an upgrade leaves the window until it is set");
    assert_eq!(x.lifecycle.set_history_window("n", rtdb_fold_persisted::meta::MAX_HISTORY_WINDOW).await.expect("35 d"), Outcome::Done);
    assert_eq!(*storage.window.lock(), rtdb_fold_persisted::meta::MAX_HISTORY_WINDOW);
}

/// A route written without a tier reads as `standard`, and a repair or move keeps the tier it has.
#[tokio::test]
async fn a_route_without_a_tier_reads_as_standard_and_route_writes_keep_the_tier() {
    let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
    let registers = Registers::new(Arc::clone(&store));
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let x = node(&registers, &storage, vec![(p.clone(), SharedLog::default().as_writer(key(1)))], "x", key(1));
    let untiered = rtdb_cell::registers::route::RouteRegisters::route_key(&Cell::new("c"), "old").expect("key");
    rtdb_store::directory::RegisterObjects::new(store).put_if(&untiered, br#"{"format":2,"value":{"pool":"p"}}"#.as_slice(), rtdb_store::Condition::Absent).await.expect("untiered route");
    assert_eq!(x.lifecycle.tier("old").await.expect("tier"), Tier::Standard);
    let control = Control { registers: registers.clone(), cell: Cell::new("c") };
    assert_eq!(control.route_record("old").await.expect("route").value.tier, Tier::Standard);

    control.registers.routes().claim_route(&control.cell, "n", &p, Tier::Free).await.expect("route");
    created(&x, "n").await;
    assert_eq!(control.registers.routes().claim_route(&control.cell, "n", &p, Tier::Standard).await.unwrap_err().code, "rtdb/name-taken", "a bound name keeps its tier");
    control.route_to("n", &p).await.expect("repair");
    assert_eq!(x.lifecycle.tier("n").await.expect("tier"), Tier::Free);
}

// -------------------------------------------------------------------------------------------------
// The r4 writer seam: segment timers, self-seal, planned move, loss service

/// y tries to fail x over while x is alive: the keepers refuse the fence and y redirects, but the `orphan` timer it
/// armed before its CAS stays, carrying x's segment's members. x then dies. The timer fences the segment through the
/// log (addressed by the genesis its members return), finds the head still naming it, and fails the database over.
#[tokio::test]
async fn an_orphan_timer_fences_a_silent_writers_segment_and_fails_it_over() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = SharedLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(1)))], "x", key(1));
    let y = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(2)))], "y", key(2));
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    let Head::Hot { genesis, .. } = head(&y.log, db).await.value else { panic!("awake") };
    let segment = SegmentRef::new(genesis.clone());

    assert_eq!(y.lifecycle.wake(db, true).await.expect("y"), Outcome::Redirect { writer: key(1) }, "x is alive");
    let orphans: Vec<DueMarker> = registers.timers().markers_of(&p, &format!("{:032x}", segment.id.0)).await.expect("markers")
        .into_iter().filter(|marker| marker.kind == DueKind::Orphan).collect();
    assert_eq!(orphans.len(), 1, "the orphan timer was armed before the CAS");
    let subject = registers.timers().marker_segment(&orphans[0]).await.expect("subject").expect("the marker carries its subject");
    assert_eq!(subject.db, db);
    assert_eq!(subject.members.len(), genesis.members.len());
    assert!(!y.log.segments.query(&segment).await.expect("query").fenced);

    // x crashes: the keepers stop hearing from it.
    shared.silence(key(1));
    y.lifecycle.due_timers(100).pass_prefix(orphans[0].prefix(), orphans[0].at).await.expect("pass");

    assert!(y.log.segments.query(&segment).await.expect("query").fenced, "the timer fenced the segment");
    let after = head(&y.log, db).await;
    let Head::Hot { writer, genesis: next, .. } = &after.value else { panic!("not awake") };
    assert_eq!(*writer, key(2), "y failed x over");
    assert!(matches!(&next.predecessor, Predecessor::Segment { id, .. } if *id == segment.id), "the new segment continues x's");
    assert_eq!(y.lifecycle.writing(), vec![db]);
    assert!(registers.timers().marker_segment(&orphans[0]).await.expect("read").is_none(), "the fired timer settled");
}

/// A failed fencer fenced x's segment while x was briefly silent to the keepers: x's next append is refused `Fenced`.
/// x withdraws, reseals the head onto fresh members with itself as writer, opens a fresh writer on it, and keeps
/// serving there.
#[tokio::test]
async fn a_writer_that_sees_fenced_reseals_and_keeps_serving() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = SharedLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(1)))], "x", key(1));
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    assert!(!x.lifecycle.reseal(db).await.expect("nothing to reseal"), "a healthy writer does not reseal");
    let before = head(&x.log, db).await;
    let old = before.value.segment().expect("awake");

    shared.silence(key(1));
    shared.handle(key(2), &p).fence(&old).await.expect("a failed fencer's fence");
    let record = || vec![Record::plain(Bytes::from_static(b"r"), [0; 32])];
    assert_eq!(x.writer_of(db).append(old.genesis.base, record()).await.map(|appended| appended.end), Err(WriteError::Definite(Refusal::Fenced)));
    assert!(x.lifecycle.writer(db).expect("writer").seat.needs_reseal());

    assert!(x.lifecycle.reseal(db).await.expect("reseal"));
    let after = head(&x.log, db).await;
    let new = after.value.segment().expect("still awake");
    assert!(matches!(after.value, Head::Hot { writer, .. } if writer == key(1)), "x is still the writer");
    assert_ne!(new.id, old.id, "on a fresh segment");
    assert_eq!(after.version, HeadVersion(before.version.0 + 1));
    assert_eq!(x.lifecycle.version(db), Some(after.version), "the fresh writer holds the new head version");
    assert_eq!(x.lifecycle.writing(), vec![db]);
    assert_eq!(x.writer_of(db).append(new.genesis.base, record()).await.map(|appended| appended.end), Ok(new.genesis.base), "x keeps serving");
    assert!(!x.lifecycle.reseal(db).await.expect("once"), "the fresh segment needs no reseal");
}

/// IDEAL §0.1's roll: once its segment is within `ROLL_LEAD` of `D_SEG` by the keepers' clocks (`roll_due`), the writer
/// rolls in place onto a fresh segment, a fresh `K_S` and fresh members, from the writer tick's `reseal`, and keeps
/// serving as the same writer. Logkeeper never rolls on its own: it only turns `needs_reseal`. The roll drops nothing,
/// so the old segment's key stays.
#[tokio::test]
async fn a_writer_whose_segment_nears_d_seg_rolls_onto_a_fresh_segment() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = SharedLog::default();
    shared.set_time(0);
    let x = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(1)))], "x", key(1));
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    let before = head(&x.log, db).await;
    let old = before.value.segment().expect("awake");
    let rolls_at = i64::try_from((logkeeper_contract::D_SEG - rtdb_log::ROLL_LEAD).as_micros()).unwrap();

    shared.set_time(rolls_at - 1);
    assert!(!x.lifecycle.reseal(db).await.expect("not yet"), "a segment short of the roll lead does not roll");
    shared.set_time(rolls_at);
    let writer = x.lifecycle.writer(db).expect("writer");
    assert!(writer.seat.needs_reseal(), "within the roll lead of D_SEG: the writer must roll");
    assert!(x.lifecycle.reseal(db).await.expect("roll"));
    assert!(Arc::ptr_eq(&writer, &x.lifecycle.writer(db).expect("still writing")), "the roll kept the writer: no teardown");
    assert_eq!(x.lifecycle.version(db), Some(before.version), "no wake installed another writer");
    let after = head(&x.log, db).await;
    let new = after.value.segment().expect("still awake");
    assert!(matches!(after.value, Head::Hot { writer, .. } if writer == key(1)), "x is still the writer");
    assert_ne!(new.id, old.id, "on a fresh segment");
    assert_eq!(new.genesis.base, old.genesis.base, "nothing was appended, so the fresh segment starts where the old one did");
    assert_eq!(after.version, HeadVersion(before.version.0 + 1));
    assert!(shared.holds_key(old.id), "a roll drops nothing: the old segment's key stays until a covered drop");
    let record = || vec![Record::plain(Bytes::from_static(b"r"), [0; 32])];
    assert_eq!(x.writer_of(db).append(new.genesis.base, record()).await.map(|appended| appended.end), Ok(new.genesis.base), "x keeps serving");
    assert!(!x.lifecycle.reseal(db).await.expect("once"), "the fresh segment is young");
}

/// The writer tick rolls a segment up to a tick after it is `D_SEG` old: a park in that window rolls first and parks from
/// the fresh segment.
#[tokio::test]
async fn a_park_of_a_segment_past_d_seg_rolls_first_and_parks() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = SharedLog::default();
    shared.set_time(0);
    let x = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(1)))], "x", key(1));
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    let before = head(&x.log, db).await;

    shared.set_time(i64::try_from(logkeeper_contract::D_SEG.as_micros()).unwrap());
    assert_eq!(x.lifecycle.park(db).await.expect("park"), Outcome::Done);
    let parked = head(&x.log, db).await;
    assert!(matches!(parked.value, Head::Cold(..)), "{parked:?}");
    assert_eq!(parked.version, HeadVersion(before.version.0 + 2), "a roll, then the park");
    assert!(x.lifecycle.writing().is_empty());
}

/// IDEAL §0.1's drop rule, on the segment a roll leaves behind: it is dropped only under a checkpoint whose `through`
/// reaches its end `E(S)`. An older checkpoint is refused `Needed` and leaves the segment and its key; a later park's
/// checkpoint covers it, and the drop deletes `K_S`.
#[tokio::test]
async fn a_rolled_segment_is_dropped_only_under_a_checkpoint_that_covers_its_end() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = SharedLog::default();
    shared.set_time(0);
    let x = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(1)))], "x", key(1));
    let db = created(&x, "n").await;
    let older = parked_checkpoint(&x, db).await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    let segment = head(&x.log, db).await.value.segment().expect("awake");
    x.writer_of(db).append(segment.genesis.base, vec![Record::plain(Bytes::from_static(b"r"), [0; 32])]).await.expect("append");
    // The roll fences the segment and leaves it behind, dropping nothing.
    shared.set_time(i64::try_from(logkeeper_contract::D_SEG.as_micros()).unwrap());
    assert!(x.lifecycle.reseal(db).await.expect("roll"));
    assert_eq!(x.lifecycle.park(db).await.expect("park"), Outcome::Done);
    let covering = head(&x.log, db).await.value.checkpoint().cloned().expect("the park's checkpoint");
    assert!(older.through < segment.genesis.base && covering.through >= segment.genesis.base);

    assert_eq!(x.log.maintenance.drop_segment(&segment, &older).await, Err(WriteError::Definite(Refusal::Needed { through: segment.genesis.base })),
        "a checkpoint short of E(S) drops nothing");
    assert!(shared.holds_key(segment.id), "the refused drop left the segment's key");
    assert_eq!(x.log.segments.read(&segment, segment.genesis.base, 10).await.expect("still readable").records.len(), 1);
    x.log.maintenance.drop_segment(&segment, &covering).await.expect("a covered drop");
    assert!(!shared.holds_key(segment.id), "the covered drop deleted K_S");
    assert_eq!(x.log.segments.read(&segment, segment.genesis.base, 10).await.map(|page| page.records.len()), Err(Refusal::Punctured));
}

/// The parker drops the segment its park leaves behind, under the park's own checkpoint: its `K_S` and keeper bytes are
/// gone once the `Cold` head is confirmed. A wake continues from the checkpoint's end and chain, never from those
/// bytes, and serves on.
#[tokio::test]
async fn a_park_drops_the_segment_it_leaves_behind_and_a_wake_continues_its_chain() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = SharedLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(1)))], "x", key(1));
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    let segment = head(&x.log, db).await.value.segment().expect("awake");
    let record = |bytes: &'static [u8]| vec![Record::plain(Bytes::from_static(bytes), [0; 32])];
    x.writer_of(db).append(segment.genesis.base, record(b"a")).await.expect("append");
    x.writer_of(db).append(Lsn(segment.genesis.base.0 + 1), record(b"b")).await.expect("append");

    assert_eq!(x.lifecycle.park(db).await.expect("park"), Outcome::Done);
    let parked = head(&x.log, db).await;
    let Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through, chain, .. }, .. }) = &parked.value else { panic!("parked") };
    assert_eq!(*through, Lsn(segment.genesis.base.0 + 1), "the park's checkpoint reaches the segment's end");
    assert!(!shared.holds_key(segment.id), "the park deleted the segment's K_S");
    assert_eq!(x.log.segments.read(&segment, segment.genesis.base, 10).await.map(|page| page.records.len()), Err(Refusal::Punctured),
        "and its keeper bytes are unreadable");

    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    let woken = head(&x.log, db).await.value.segment().expect("awake");
    let Predecessor::Checkpoint(continued) = &woken.genesis.predecessor else { panic!("woken from the parked checkpoint") };
    assert_eq!((continued.through, continued.chain), (*through, *chain), "the wake continues the parked end and chain");
    assert_eq!(woken.genesis.base, Lsn(through.0 + 1));
    assert_eq!(x.writer_of(db).append(woken.genesis.base, record(b"c")).await.map(|appended| appended.end), Ok(woken.genesis.base),
        "it serves on");
}

#[tokio::test]
async fn a_prepared_park_installs_cold_only_when_its_seal_runs() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = SharedLog::default();
    let node = node(&registers, &storage, vec![(p, shared.as_writer(key(1)))], "x", key(1));
    let db = created(&node, "n").await;
    assert_eq!(node.lifecycle.wake(db, false).await.unwrap(), Outcome::Writing { db });
    let writer = node.lifecycle.writer(db).unwrap();

    let prepared = writer.park.prepare_park().await.unwrap();
    assert!(matches!(head(&node.log, db).await.value, Head::Hot { .. }));
    let _ = prepared.settled_head.await.unwrap();
    assert!(matches!(head(&node.log, db).await.value, Head::Hot { .. }));
    assert!(matches!(prepared.seal.await.unwrap().value, Head::Cold(..)));
}

/// A park whose seal is refused, or whose outcome is unknown, confirms no `Cold` head, so the parker drops nothing:
/// the segment and its key stay for the next writer or the collector.
#[tokio::test]
async fn a_park_whose_seal_fails_drops_nothing() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = SharedLog::default();
    let faults = shared.as_writer(key(1));
    let x = node(&registers, &storage, vec![(p.clone(), faults.clone())], "x", key(1));
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    let segment = head(&x.log, db).await.value.segment().expect("awake");

    faults.inject(LogCall::Seal, WriteError::unknown(logkeeper_contract::UnknownCause::Register));
    assert!(x.lifecycle.park(db).await.is_err(), "the seal's outcome is unknown");
    assert!(matches!(head(&x.log, db).await.value, Head::Hot { .. }), "nothing was sealed");
    assert!(shared.holds_key(segment.id), "no Cold head is confirmed, so the segment keeps its key");
}

/// The old writer fences its own segment (`fence_for_move`) and withdraws; the target's `Takeover` seals
/// `Hot{itself}` at once, since keepers let anyone fence a fenced segment, and continues the fenced segment. Before
/// the old writer's fence, the same takeover is refused: the writer is alive.
#[tokio::test]
async fn a_planned_moves_takeover_succeeds_without_waiting_out_q() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = SharedLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(1)))], "x", key(1));
    let y = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(2)))], "y", key(2));
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    let old = head(&x.log, db).await.value.segment().expect("awake");
    assert_eq!(y.lifecycle.wake(db, true).await.expect("early takeover"), Outcome::Redirect { writer: key(1) });

    assert_eq!(x.lifecycle.move_writer(db, key(2)).await.expect("move"), Outcome::Redirect { writer: key(2) });
    assert!(x.lifecycle.writing().is_empty(), "the old writer withdrew");
    assert!(x.log.segments.query(&old).await.expect("query").fenced, "the old writer fenced its own segment");

    assert_eq!(y.lifecycle.wake(db, true).await.expect("takeover"), Outcome::Writing { db });
    let Head::Hot { writer, genesis, .. } = head(&y.log, db).await.value else { panic!("not awake") };
    assert_eq!(writer, key(2), "the target sealed Hot{{itself}}");
    assert!(matches!(genesis.predecessor, Predecessor::Segment { id, .. } if id == old.id));
    assert_eq!(y.lifecycle.writing(), vec![db]);
}

// -------------------------------------------------------------------------------------------------
// The adapter handoff: the successor's seal

/// Storage's `adapter_handoff` on `node`, the writer of `db`: it fences its own segment, withdraws the writer and
/// replies the head version its seat stands at and its key (the successor's epoch is that version + 1).
async fn hand_off(storage: &FakeStorage, node: &Node, db: Db) -> (HeadVersion, KeyDigest, SegmentRef) {
    let current = head(&node.log, db).await;
    let Head::Hot { writer, .. } = &current.value else { panic!("not awake") };
    let segment = current.value.segment().expect("awake");
    storage.withdrawn.lock().push(segment.id);
    node.log.maintenance.fence(&segment).await.expect("the old writer fences its own segment");
    (current.version, *writer, segment)
}

/// x hands off; its writer tick drops the withdrawn writer rather than reseal over the fenced segment. y seals over
/// with the handed-off version: its seal installs `Hot{y}` at that version + 1, the epoch the handoff replied, and its
/// writer opens on the head that CAS returned. A repeat seals nothing.
#[tokio::test]
async fn a_handoffs_successor_seals_the_next_version() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = SharedLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(1)))], "x", key(1));
    let y = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(2)))], "y", key(2));
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    let (handed, last_writer, old) = hand_off(&storage, &x, db).await;
    assert_eq!(last_writer, key(1));

    assert!(!x.lifecycle.reseal(db).await.expect("tick"), "a withdrawn writer is dropped, not resealed");
    assert!(x.lifecycle.writing().is_empty());
    assert_eq!(head(&x.log, db).await.version, handed, "the head still names the old writer");

    assert_eq!(y.lifecycle.seal_handoff(db, handed, last_writer).await.expect("seal"), Outcome::Writing { db });
    let won = head(&y.log, db).await;
    assert_eq!(won.version, HeadVersion(handed.0 + 1), "the seal installed the epoch the handoff replied");
    let Head::Hot { writer, genesis, .. } = &won.value else { panic!("not awake") };
    assert_eq!(*writer, key(2), "the successor sealed Hot{{itself}}");
    assert!(matches!(&genesis.predecessor, Predecessor::Segment { id, .. } if *id == old.id), "and continues x's segment");
    assert_eq!(y.lifecycle.version(db), Some(won.version), "its writer opened on the head its own CAS installed");
    assert_eq!(y.lifecycle.writing(), vec![db]);

    assert_eq!(y.lifecycle.seal_handoff(db, handed, last_writer).await.expect("repeat"), Outcome::Writing { db });
    assert_eq!(head(&y.log, db).await.version, won.version, "a repeat seals nothing");
}

/// z seals over the same handoff between y's read of the head and y's CAS. y's seal loses; y does not seal again but
/// re-reads the head and redirects to z. Exactly one seal landed.
#[tokio::test]
async fn a_concurrent_seal_wins_and_the_successor_redirects() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = SharedLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(1)))], "x", key(1));
    let hooked = shared.as_writer(key(2));
    let y = node(&registers, &storage, vec![(p.clone(), hooked.clone())], "y", key(2));
    let z = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(3)))], "z", key(3));
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    let (handed, last_writer, _) = hand_off(&storage, &x, db).await;

    let rival = Arc::clone(&z.lifecycle);
    hooked.before_seal(move || Box::pin(async move {
        assert_eq!(rival.seal_handoff(db, handed, last_writer).await.expect("z seals"), Outcome::Writing { db });
    }));
    assert_eq!(y.lifecycle.seal_handoff(db, handed, last_writer).await.expect("y seals"), Outcome::Redirect { writer: key(3) });

    let current = head(&y.log, db).await;
    assert!(matches!(current.value, Head::Hot { writer, .. } if writer == key(3)), "z's seal won");
    assert_eq!(current.version, HeadVersion(handed.0 + 1), "exactly one seal landed");
    assert!(y.lifecycle.writing().is_empty(), "the losing successor holds no writer");
    assert_eq!(z.lifecycle.writing(), vec![db]);
}

/// y arms its seal's timers and dies before its seal. The head still names x, whose writer storage withdrew. The
/// `awake` timer x's wake armed fires on x: the withdrawn writer is dropped and x seals the head onward to a fresh
/// segment of its own, so the database serves again. y's seal, retried late, follows the head.
#[tokio::test]
async fn a_successor_that_dies_before_its_seal_leaves_the_database_to_the_awake_timer() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = SharedLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(1)))], "x", key(1));
    let hooked = shared.as_writer(key(2));
    let y = node(&registers, &storage, vec![(p.clone(), hooked.clone())], "y", key(2));
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    let (handed, last_writer, old) = hand_off(&storage, &x, db).await;

    let (reached, at_seal) = tokio::sync::oneshot::channel();
    hooked.before_seal(move || Box::pin(async move {
        let _ = reached.send(());
        std::future::pending::<()>().await;
    }));
    let sealer = Arc::clone(&y.lifecycle);
    let seal = tokio::spawn(async move { sealer.seal_handoff(db, handed, last_writer).await });
    at_seal.await.expect("the handoff seal reached its CAS");
    seal.abort();
    let _ = seal.await;
    assert!(y.lifecycle.writing().is_empty());
    assert_eq!(head(&x.log, db).await.version, handed, "nothing sealed");

    let awake = markers(&registers, &p, db, DueKind::Awake).await;
    assert!(!awake.is_empty(), "x's wake left its awake timer");
    x.lifecycle.due_timers(100).pass_prefix(awake[0].prefix(), SystemClock.unix_millis() + 3_600_000).await.expect("pass");

    let after = head(&x.log, db).await;
    let Head::Hot { writer, segment, .. } = &after.value else { panic!("not awake") };
    assert_eq!(*writer, key(1), "x sealed the head onward");
    assert_ne!(*segment, old.id, "onto a fresh segment");
    assert_eq!(after.version, HeadVersion(handed.0 + 1));
    assert_eq!(x.lifecycle.writing(), vec![db]);
    assert!(!x.lifecycle.writer(db).expect("writer").seat.withdrawn(), "a fresh writer serves");

    assert_eq!(y.lifecycle.seal_handoff(db, handed, last_writer).await.expect("late seal"), Outcome::Redirect { writer: key(1) });
    assert_eq!(head(&y.log, db).await.version, after.version, "a late handoff seal seals nothing");
}

#[tokio::test]
async fn may_serve_refuses_a_loss_successor_its_parents_head_does_not_name() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let o = node(&registers, &storage, vec![(p.clone(), SharedLog::default().as_writer(key(3)))], "o", key(3));
    let lost = created(&o, "n").await;
    let durable = parked_checkpoint(&o, lost).await;
    for parent in [lost, Db(uuid::Uuid::new_v4())] {
        let successor = Db(uuid::Uuid::new_v4());
        let point = storage.loss_successor_root(parent, DurablePoint::Checkpoint(Box::new(durable.clone())), successor).await.expect("successor root");
        o.log.heads.birth(&o.db(successor).db, logkeeper_contract::Birth::empty(o.db(successor).db.db, point.fork_root.clone())).await.expect("create");
        assert!(!storage.may_serve(successor, &point.fork_root).await.expect("may serve"), "a parent with no lost End, or no head");
        assert_eq!(o.lifecycle.wake(successor, false).await.unwrap_err().code, LOSS_UNDECLARED);
        assert!(matches!(head(&o.log, successor).await.value, Head::Cold(..)), "a refused wake seals nothing");
    }
}

/// A declared loss is never disposed of through `dispose` (VERIFY-DEBT, API-v1 re-pin): nothing arms a `dispose`
/// marker for the lost database, a stray one settles once without disposing or re-arming, and the disposal backstop
/// (an `awake` or `sweep` marker reading its `End`) arms none either.
#[tokio::test]
async fn a_declared_loss_arms_no_disposal_and_a_stray_dispose_marker_settles_once() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = SharedLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(1)))], "x", key(1));
    let o = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(3)))], "o", key(3));
    let runner = o.lifecycle.due_timers(100);
    let db = created(&x, "n").await;
    let successor = lose_unflushed(&shared, &x, &o, "n", db).await;
    assert!(matches!(head(&o.log, db).await.value, Head::End { cause: EndCause::Lost { .. }, .. }), "D is lost");
    assert!(markers(&registers, &p, db, DueKind::Dispose).await.is_empty(), "nothing armed D's disposal");

    let stray = DueMarker::of_db(p.clone(), SystemClock.unix_millis(), DueKind::Dispose, db);
    registers.timers().arm(&stray, "o").await.expect("arm");
    runner.fire(&stray, SystemClock.unix_millis()).await.expect("a stray dispose marker on a lost End");
    assert!(markers(&registers, &p, db, DueKind::Dispose).await.is_empty(), "it settled once and nothing re-armed it");
    assert!(storage.disposed.lock().is_empty(), "the lost database is not disposed");

    for kind in [DueKind::Awake, DueKind::Sweep] {
        let backstop = DueMarker::of_db(p.clone(), SystemClock.unix_millis(), kind, db);
        registers.timers().arm(&backstop, "o").await.expect("arm");
        runner.fire(&backstop, SystemClock.unix_millis()).await.expect("a backstop reading the lost End");
    }
    assert!(markers(&registers, &p, db, DueKind::Dispose).await.is_empty(), "the backstop arms no disposal for a loss");
    assert!(storage.disposed.lock().is_empty());
    assert_eq!(o.lifecycle.wake(successor, false).await.expect("the successor serves"), Outcome::Writing { db: successor });
}

/// A `seal_terminal` decision's `End` is disposed of only after its drop (TERM-v1 §4.6): before it, a `dispose` marker
/// settles without disposing and the backstop arms none; the drop moves the terminal register to `Dropped`, and then
/// the database is disposed.
#[tokio::test]
async fn a_terminal_seals_database_is_disposed_only_after_its_drop() {
    use TerminalDecision;
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let x = node(&registers, &storage, vec![(p.clone(), SharedLog::default().as_writer(key(1)))], "x", key(1));
    let runner = x.lifecycle.due_timers(100);
    let db = created(&x, "n").await;
    parked_checkpoint(&x, db).await;
    let successor = forked(&x, "n", "s").await;
    let decision = TerminalDecision::successor(successor, parked_cut(&x, db).await, [5; 32]);
    let (_, answer) = x.lifecycle.seal_terminal("n", decision.clone(), false).await.expect("seal_terminal");
    assert!(matches!(&answer, Some(TerminalAnswer::Sealed { decision: sealed, .. }) if *sealed == decision));
    let (_, replayed) = x.lifecycle.seal_terminal("n", decision.clone(), true).await.expect("replay");
    assert_eq!(replayed, answer, "a replay answers the decision that stands");
    assert!(matches!(head(&x.log, db).await.value, Head::End { cause: EndCause::Terminal { memo, .. }, .. } if !memo.is_empty()));

    let early = DueMarker::of_db(p.clone(), SystemClock.unix_millis(), DueKind::Dispose, db);
    registers.timers().arm(&early, "x").await.expect("arm");
    assert!(runner.fire(&early, SystemClock.unix_millis()).await.is_err(), "an undropped decision is not a disposal witness");
    assert!(storage.disposed.lock().is_empty(), "nothing is disposed before the drop");
    registers.timers().clear(&early).await.expect("clear");

    assert_eq!(x.lifecycle.drop_name("n").await.expect("drop"), Outcome::Done);
    assert!(registers.shared().terminals().terminal_dropped(&Cell::new("c"), db).await.expect("register").is_some(), "the drop moved the register");
    fire_disposals(&registers, &runner, &p, db).await;
    assert_eq!(*storage.disposed.lock(), vec![db], "disposed after its drop");
}

// -------------------------------------------------------------------------------------------------
// TERM-v1: the successor and expected-time checks

/// `parent`'s fork `child` at its head, born parked in the parent's pool.
async fn forked(node: &Node, parent: &str, child: &str) -> Db {
    match node.lifecycle.fork(parent, child, None, ChildWindow { asked: None, cap: rtdb_fold_persisted::meta::MAX_HISTORY_WINDOW }).await.expect("fork") {
        Outcome::Created { db } => db,
        other => panic!("the fork answered {other:?}"),
    }
}

/// `db`'s parked cut: its position and the time this node reads there.
async fn parked_cut(node: &Node, db: Db) -> TerminalCut {
    let Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through, .. }, .. }) = head(&node.log, db).await.value else { panic!("parked") };
    TerminalCut { position: through.0, time_micros: cut_time_at(through.0) }
}

/// A parent `n` in pool `a`, forked `early` at its first root, then written and parked again and forked `exact` at
/// that cut; a node `y` of pool `b` under the same cell CA.
struct Forks {
    x: Node,
    y: Node,
    parent: Db,
    early: Db,
    exact: Db,
    early_cut: TerminalCut,
    cut: TerminalCut,
}

async fn forks() -> Forks {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let (a, b) = (pool("a"), pool("b"));
    let (log_a, log_b) = one_cell_ca();
    let x = node(&registers, &storage, vec![(a.clone(), log_a.as_writer(key(1))), (b.clone(), log_b.as_writer(key(1)))], "x", key(1));
    let y = node(&registers, &storage, vec![(b.clone(), log_b.as_writer(key(2))), (a.clone(), log_a.as_writer(key(2)))], "y", key(2));
    let parent = created(&x, "n").await;
    parked_checkpoint(&x, parent).await;
    let early_cut = parked_cut(&x, parent).await;
    let early = forked(&x, "n", "early").await;
    assert_eq!(x.lifecycle.wake(parent, false).await.expect("wake"), Outcome::Writing { db: parent });
    let segment = head(&x.log, parent).await.value.segment().expect("awake");
    let record = |bytes: &'static [u8]| vec![Record::plain(Bytes::from_static(bytes), [0; 32])];
    x.writer_of(parent).append(segment.genesis.base, record(b"a")).await.expect("append");
    x.writer_of(parent).append(Lsn(segment.genesis.base.0 + 1), record(b"b")).await.expect("append");
    assert_eq!(x.lifecycle.park(parent).await.expect("park"), Outcome::Done);
    let cut = parked_cut(&x, parent).await;
    assert!(early_cut.position < cut.position);
    let exact = forked(&x, "n", "exact").await;
    Forks { x, y, parent, early, exact, early_cut, cut }
}

impl Forks {
    fn decision(&self, successor: Db) -> TerminalDecision {
        TerminalDecision::successor(successor, self.cut, [5; 32])
    }

    /// Moves `child` from pool `a` to pool `b`: `a` ends its head moved, `b` adopts it.
    async fn moved(&self, child: &str, db: Db) {
        assert_eq!(self.x.lifecycle.move_out(child, &pool("b")).await.expect("move out"), Outcome::Elsewhere { pool: pool("b") });
        assert_eq!(self.y.lifecycle.adopt_moved(child, &pool("a"), db).await.expect("adopt"), Outcome::Done);
    }

    /// The fork taken before the expected cut, and a database that is no fork of the parent at all, are refused
    /// `NotForkedAt` with nothing decided; the fork at the expected cut seals.
    async fn only_the_exact_fork_seals(&self) {
        let (_, early) = self.x.lifecycle.seal_terminal("n", self.decision(self.early), false).await.expect("seal_terminal");
        assert_eq!(early, Some(TerminalAnswer::NotForkedAt { fork_cut: Some(self.early_cut) }), "a fork before the cut");
        let stranger = Db(uuid::Uuid::new_v4());
        let (_, none) = self.x.lifecycle.seal_terminal("n", self.decision(stranger), false).await.expect("seal_terminal");
        assert_eq!(none, Some(TerminalAnswer::NotForkedAt { fork_cut: None }), "no fork of the parent");
        assert!(matches!(head(&self.x.log, self.parent).await.value, Head::Cold(..)), "nothing was sealed");

        let decision = self.decision(self.exact);
        let (_, sealed) = self.x.lifecycle.seal_terminal("n", decision.clone(), false).await.expect("seal_terminal");
        assert!(matches!(sealed, Some(TerminalAnswer::Sealed { decision: kept, .. }) if kept == decision));
        assert!(matches!(head(&self.x.log, self.parent).await.value, Head::End { cause: EndCause::Terminal { .. }, .. }));
    }
}

#[tokio::test]
async fn a_terminal_seal_checks_a_successor_parked_in_the_same_pool() {
    let forks = forks().await;
    forks.only_the_exact_fork_seals().await;
}

#[tokio::test]
async fn a_terminal_seal_checks_a_successor_moved_to_another_pool() {
    let forks = forks().await;
    forks.moved("early", forks.early).await;
    forks.moved("exact", forks.exact).await;
    assert!(matches!(head(&forks.x.log, forks.early).await.value, Head::End { cause: EndCause::Moved { .. }, .. }),
        "this pool reads the successor's head ended");
    forks.only_the_exact_fork_seals().await;
}

#[tokio::test]
async fn a_terminal_seal_checks_an_awake_successor() {
    let forks = forks().await;
    for successor in [forks.early, forks.exact] {
        assert_eq!(forks.x.lifecycle.wake(successor, false).await.expect("wake"), Outcome::Writing { db: successor });
    }
    forks.only_the_exact_fork_seals().await;
}

/// The expected head's time is checked at every head: one at which no batch assigned a time expects none, and one at
/// which a batch did expects that batch's. Either mismatch answers `HeadMoved` with the time read, deciding nothing.
#[tokio::test]
async fn a_terminal_seal_checks_the_expected_time_whether_or_not_a_batch_assigned_one() {
    let forks = forks().await;
    let x = &forks.x;
    let empty = created(x, "e").await;
    let stranger = Db(uuid::Uuid::new_v4());
    let at_empty = |time_micros| TerminalDecision::successor(stranger, TerminalCut { position: 0, time_micros }, [5; 32]);
    let (_, timed) = x.lifecycle.seal_terminal("e", at_empty(Some(5)), false).await.expect("seal_terminal");
    assert_eq!(timed, Some(TerminalAnswer::HeadMoved { position: 0, time_micros: None }), "an empty log recorded no time");
    let (_, untimed) = x.lifecycle.seal_terminal("e", at_empty(None), false).await.expect("seal_terminal");
    assert_eq!(untimed, Some(TerminalAnswer::NotForkedAt { fork_cut: None }), "no time expected, none read: on to the successor");
    assert!(matches!(head(&x.log, empty).await.value, Head::Cold(..)));

    let cut = forks.cut;
    assert!(cut.time_micros.is_some(), "a batch assigned the parent's cut a time");
    let decision = |time_micros| TerminalDecision::successor(forks.exact, TerminalCut { time_micros, ..cut }, [5; 32]);
    for wrong in [None, cut.time_micros.map(|time| time + 1)] {
        let (_, moved) = x.lifecycle.seal_terminal("n", decision(wrong), false).await.expect("seal_terminal");
        assert_eq!(moved, Some(TerminalAnswer::HeadMoved { position: cut.position, time_micros: cut.time_micros }), "expected {wrong:?}");
    }
    let (_, sealed) = x.lifecycle.seal_terminal("n", decision(cut.time_micros), false).await.expect("seal_terminal");
    assert!(matches!(sealed, Some(TerminalAnswer::Sealed { decision: kept, .. }) if kept == decision(cut.time_micros)));
}

/// An awake database is parked before its seal, so the expected cut is checked against an exact head: a cut it has
/// not reached answers `HeadMoved` with the parked head, and its own cut seals.
#[tokio::test]
async fn a_terminal_seal_of_an_awake_database_parks_it_and_checks_the_exact_head() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let x = node(&registers, &storage, vec![(p.clone(), SharedLog::default().as_writer(key(1)))], "x", key(1));
    let parent = created(&x, "n").await;
    parked_checkpoint(&x, parent).await;
    let successor = forked(&x, "n", "s").await;
    let cut = parked_cut(&x, parent).await;
    assert_eq!(x.lifecycle.wake(parent, false).await.expect("wake"), Outcome::Writing { db: parent });

    let ahead = TerminalCut { position: cut.position + 1, time_micros: cut_time_at(cut.position + 1) };
    let (_, moved) = x.lifecycle.seal_terminal("n", TerminalDecision::successor(successor, ahead, [5; 32]), false)
        .await.expect("seal_terminal");
    assert_eq!(moved, Some(TerminalAnswer::HeadMoved { position: cut.position, time_micros: cut.time_micros }));
    assert!(x.lifecycle.writing().is_empty(), "the seal parked it");

    assert_eq!(x.lifecycle.wake(parent, false).await.expect("wake"), Outcome::Writing { db: parent });
    let decision = TerminalDecision::successor(successor, cut, [5; 32]);
    let (_, sealed) = x.lifecycle.seal_terminal("n", decision.clone(), false).await.expect("seal_terminal");
    assert!(matches!(sealed, Some(TerminalAnswer::Sealed { decision: kept, .. }) if kept == decision));
}

// -------------------------------------------------------------------------------------------------
// Hard suspension

mod suspension {
    use rtdb_store::directory::registers::suspension::{ScopeRef, SuspensionRecord, WriterAdmission};

    use super::*;
    use rtdb_cell::lifecycle::SUSPENSION_UNREAD;
    use rtdb_cell::wire::{SuspensionAnswer, SuspensionRefusal};

    struct Suspended {
        storage: Arc<FakeStorage>,
        registers: Registers,
        shared: SharedLog,
        x_log: TestLog,
        x: Node,
        y: Node,
        db: Db,
        epoch: u64,
        answer: SuspensionAnswer,
    }

    /// `n` on two nodes of one pool, written by `x` under `epoch` and suspended there.
    async fn suspended() -> Suspended { suspended_over(registers()).await }

    /// The registers over a store that loses one write to a suspension register when armed, as a CAS another writer won
    /// or a crash between a park's seal and its write would.
    struct LosesASuspensionWrite {
        inner: MemoryStore,
        /// Suspension writes still to apply before the one lost; negative while disarmed.
        before_lost: std::sync::atomic::AtomicI64,
    }

    impl LosesASuspensionWrite {
        fn new() -> Arc<Self> { Arc::new(Self { inner: MemoryStore::default(), before_lost: std::sync::atomic::AtomicI64::new(-1) }) }

        fn lose_after(&self, applied: i64) { self.before_lost.store(applied, Ordering::SeqCst); }
    }

    #[async_trait::async_trait]
    impl ObjectStore for LosesASuspensionWrite {
        async fn get_tagged(&self, key: &rtdb_store::key::ObjectKey) -> rtdb_store::error::Result<Option<(bytes::Bytes, rtdb_store::Tag)>> { self.inner.get_tagged(key).await }

        async fn put_if(&self, key: &rtdb_store::key::ObjectKey, bytes: bytes::Bytes, condition: rtdb_store::Condition) -> rtdb_store::error::Result<rtdb_store::PutOutcome> {
            if key.as_str().starts_with("suspension/") {
                let left = self.before_lost.load(Ordering::SeqCst);
                if left == 0 {
                    self.before_lost.store(-1, Ordering::SeqCst);
                    return Ok(rtdb_store::PutOutcome::Conflict);
                }
                if left > 0 { self.before_lost.store(left - 1, Ordering::SeqCst); }
            }
            self.inner.put_if(key, bytes, condition).await
        }

        async fn delete(&self, key: &rtdb_store::key::ObjectKey) -> rtdb_store::error::Result<()> { self.inner.delete(key).await }

        async fn list(&self, prefix: Option<&rtdb_store::key::ObjectKey>) -> rtdb_store::error::Result<Vec<rtdb_store::StoredObject>> {
            self.inner.list(prefix).await
        }
        async fn head(&self, key: &rtdb_store::key::ObjectKey) -> rtdb_store::error::Result<rtdb_store::StoredObject> { self.inner.head(key).await }
        async fn read_object(&self, key: &rtdb_store::key::ObjectKey, read: rtdb_store::ObjectRead<'_>) -> rtdb_store::error::Result<bytes::Bytes> { self.inner.read_object(key, read).await }
        async fn put_file(&self, key: &rtdb_store::key::ObjectKey, file: &std::path::Path) -> rtdb_store::error::Result<()> { self.inner.put_file(key, file).await }
    }

    async fn suspended_over(registers: Registers) -> Suspended {
        let storage = Arc::new(FakeStorage::default());
        let p = pool("p");
        let shared = SharedLog::default();
        shared.set_time(0);
        let x_log = shared.as_writer(key(1));
        let x = node(&registers, &storage, vec![(p.clone(), x_log.clone())], "x", key(1));
        let y = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(2)))], "y", key(2));
        let db = created(&x, "n").await;
        assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
        let epoch = x.lifecycle.version(db).expect("x writes it").0;
        let (outcome, answer) = x.lifecycle.suspend("n", ScopeRef { database_id: db, writer_epoch: epoch }, vec![9; 16]).await.expect("suspend");
        assert_eq!(outcome, Outcome::Done);
        Suspended { storage, registers, shared, x_log, x, y, db, epoch, answer: answer.expect("the suspend reached its register") }
    }

    #[tokio::test]
    async fn a_suspend_parks_the_database_and_a_wake_on_another_node_installs_no_serving_writer() {
        let Suspended { storage, x, y, db, epoch, answer, .. } = suspended().await;
        let SuspensionAnswer::Suspended { suspension } = answer else { panic!("{answer:?}") };
        assert_eq!(suspension.scope, ScopeRef { database_id: db, writer_epoch: epoch });
        let parked = head(&x.log, db).await;
        assert!(matches!(parked.value, Head::Cold(..)), "the suspension parked the database");
        assert!(x.lifecycle.writing().is_empty());

        let missing = y.lifecycle.check_parked_erase(db, None).await.unwrap_err();
        assert_eq!(missing.code, rtdb_value::error::SUSPENDED, "missing expected_head while suspended is refused without waking");
        let stale = rtdb_tx::adapter_erase::ExpectedHead { position: 99, time_micros: Some(9_900) };
        let moved = y.lifecycle.check_parked_erase(db, Some(stale)).await.unwrap_err();
        assert_eq!(moved.code, rtdb_value::error::HEAD_MOVED, "stale expected_head on a parked suspended erase gives HeadMoved");
        assert_eq!(moved.context.get("head-position").and_then(|v| v.as_u64()), Some(suspension.fence.position));
        assert_eq!(moved.context.get("head-version").and_then(|v| v.as_u64()), Some(parked.version.0));
        assert_eq!(moved.context.get("writer-epoch").and_then(|v| v.as_u64()), Some(suspension.scope.writer_epoch));
        let expected_key_hex: String = suspension.retry_key.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(moved.context.get("suspension-retry-key").and_then(|v| v.as_str()), Some(expected_key_hex.as_str()));
        assert_eq!(head(&x.log, db).await, parked, "neither missing nor stale expected_head wakes a parked suspended head");
        let matching = rtdb_tx::adapter_erase::ExpectedHead {
            position: suspension.fence.position, time_micros: suspension.fence.time_micros,
        };
        y.lifecycle.check_parked_erase(db, Some(matching)).await.expect("matching expected_head admits the erase wake");
        assert_eq!(head(&x.log, db).await, parked);

        assert_eq!(y.lifecycle.wake(db, false).await.unwrap_err().code, rtdb_value::error::SUSPENDED);
        assert_eq!(head(&x.log, db).await, parked, "an ordinary wake never advances a suspended parked head");

        assert_eq!(y.lifecycle.wake_for_erasure(db, false).await.expect("y wakes for erasure"), Outcome::Writing { db });
        assert!(y.lifecycle.version(db).expect("y writes it").0 > epoch, "no seal is ever under the suspended epoch");
        assert_eq!(storage.admissions.lock().get(&db).copied(), Some(WriterAdmission::Suspended {
            scope: suspension.scope, fence: Some(suspension.fence), retired_through: 0,
        }), "the writer the wake installed commits nothing but an erase");
    }

    #[tokio::test]
    async fn a_suspended_parked_head_advances_only_for_erases_and_floor_raises_never_for_wakes_or_resume() {
        let Suspended { registers, x, y, db, epoch, .. } = suspended().await;
        let parked = head(&x.log, db).await;
        assert!(matches!(parked.value, Head::Cold(..)));

        assert_eq!(x.lifecycle.wake(db, false).await.unwrap_err().code, rtdb_value::error::SUSPENDED);
        assert_eq!(x.lifecycle.wake(db, true).await.unwrap_err().code, rtdb_value::error::SUSPENDED);
        assert_eq!(y.lifecycle.wake(db, false).await.unwrap_err().code, rtdb_value::error::SUSPENDED);
        assert_eq!(x.lifecycle.set_history_window("n", Duration::from_secs(60)).await.unwrap_err().code, rtdb_value::error::SUSPENDED);
        assert_eq!(x.lifecycle.source_due(db, Some(parked.version.0)).await.unwrap_err().code, rtdb_value::error::SUSPENDED);
        let sweep = DueMarker::of_db(pool("p"), SystemClock.unix_millis(), DueKind::Sweep, db);
        assert_eq!(x.lifecycle.due_timers(4).fire(&sweep, SystemClock.unix_millis()).await.unwrap_err().code, rtdb_value::error::SUSPENDED);
        assert_eq!(head(&x.log, db).await, parked);

        let fence = TerminalCut { position: 0, time_micros: None };
        let (_, resumed) = x.lifecycle.resume("n", ScopeRef { database_id: db, writer_epoch: epoch }, vec![8; 16], fence).await.expect("resume");
        let Some(SuspensionAnswer::Resumed { successor_epoch, .. }) = resumed else { panic!("{resumed:?}") };
        let SuspensionRecord::Resumed { retired_through, .. } = verified(&registers, &x, db).await else { panic!("resumed") };
        assert_eq!(retired_through, parked.version.0, "resume transitions to Resuming at the parked head without waking or re-parking while suspended");
        assert_eq!(successor_epoch, parked.version.0 + 1, "the first head advance after suspend is the post-Resuming wake");
    }

    #[tokio::test]
    async fn a_suspended_database_moves_pools_without_waking_and_resumes_in_the_destination() {
        let registers = registers();
        let storage = Arc::new(FakeStorage::default());
        let (a, b) = (pool("a"), pool("b"));
        let (log_a, log_b) = (SharedLog::default(), SharedLog::default());
        log_a.set_time(0);
        log_b.set_time(0);
        let x = node(&registers, &storage, vec![(a.clone(), log_a.as_writer(key(1))), (b.clone(), log_b.as_writer(key(1)))], "x", key(1));
        let y = node(&registers, &storage, vec![(b.clone(), log_b.as_writer(key(2))), (a.clone(), log_a.as_writer(key(2)))], "y", key(2));
        let control = Control { registers: registers.clone(), cell: Cell::new("c") };
        control.registers.routes().claim_route(&control.cell, "n", &a, Tier::Standard).await.expect("route");

        let db = created(&x, "n").await;
        assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
        let epoch = x.lifecycle.version(db).expect("x writes it").0;
        let (outcome, answer) = x.lifecycle.suspend("n", ScopeRef { database_id: db, writer_epoch: epoch }, vec![9; 16]).await.expect("suspend");
        assert_eq!(outcome, Outcome::Done);
        assert!(matches!(answer, Some(SuspensionAnswer::Suspended { .. })));
        let parked = head(&x.log, db).await;
        assert!(matches!(parked.value, Head::Cold(..)));

        control.pool_move("n", &x.lifecycle, &y.lifecycle).await.expect("pool move");
        assert!(matches!(head(&x.log, db).await.value, Head::End { cause: EndCause::Moved { .. }, .. }));
        let adopted = head(&y.log, db).await;
        assert!(matches!(adopted.value, Head::Cold(..)));
        assert!(adopted.version > parked.version);
        assert_eq!(adopted.value.recorded(), parked.value.recorded());
        assert!(y.lifecycle.writing().is_empty());

        assert_eq!(y.lifecycle.wake(db, false).await.unwrap_err().code, rtdb_value::error::SUSPENDED);
        assert_eq!(head(&y.log, db).await, adopted);

        let fence = TerminalCut { position: 0, time_micros: None };
        let (_, resumed) = y.lifecycle.resume("n", ScopeRef { database_id: db, writer_epoch: epoch }, vec![8; 16], fence).await.expect("resume");
        let Some(SuspensionAnswer::Resumed { successor_epoch, .. }) = resumed else { panic!("{resumed:?}") };
        let SuspensionRecord::Resumed { retired_through, .. } = verified(&registers, &y, db).await else { panic!("resumed") };
        assert_eq!(retired_through, adopted.version.0);
        assert_eq!(successor_epoch, adopted.version.0 + 1);
    }

    #[tokio::test]
    async fn a_retried_suspend_answers_the_same_receipt_and_any_other_is_refused() {
        let Suspended { x, db, epoch, answer, .. } = suspended().await;
        let (_, again) = x.lifecycle.suspend("n", ScopeRef { database_id: db, writer_epoch: epoch }, vec![9; 16]).await.expect("suspend again");
        assert_eq!(again, Some(answer.clone()), "a retry under the same key answers the same receipt");
        let SuspensionAnswer::Suspended { suspension } = answer else { panic!("Suspended") };
        let (_, other) = x.lifecycle.suspend("n", ScopeRef { database_id: db, writer_epoch: epoch }, vec![1; 16]).await.expect("suspend under another key");
        assert_eq!(other, Some(SuspensionAnswer::Refused {
            refusal: SuspensionRefusal::Suspended { scope: ScopeRef { database_id: db, writer_epoch: epoch }, fence: Some(suspension.fence) },
        }));
    }

    #[tokio::test]
    async fn a_suspend_naming_an_epoch_the_database_has_not_run_under_is_fenced() {
        let registers = registers();
        let storage = Arc::new(FakeStorage::default());
        let x = node(&registers, &storage, vec![(pool("p"), SharedLog::default().as_writer(key(1)))], "x", key(1));
        let db = created(&x, "n").await;
        assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
        let epoch = x.lifecycle.version(db).expect("x writes it").0;
        let (_, fenced) = x.lifecycle.suspend("n", ScopeRef { database_id: db, writer_epoch: epoch + 1 }, vec![9; 16]).await.expect("suspend");
        assert_eq!(fenced, Some(SuspensionAnswer::Refused { refusal: SuspensionRefusal::Fenced { epoch: Some(epoch) } }));
        assert_eq!(registers.shared().suspensions().suspension(x.lifecycle.cell(), db).await.unwrap(), None, "nothing was recorded");
        assert_eq!(x.lifecycle.writing(), vec![db], "nor parked");
    }

    #[tokio::test]
    async fn a_resume_admits_a_new_epoch_at_the_head_and_retires_the_old_one() {
        let Suspended { storage, x, db, epoch, answer, .. } = suspended().await;
        let SuspensionAnswer::Suspended { suspension } = answer else { panic!("{answer:?}") };
        let parked = head(&x.log, db).await;
        let stale = TerminalCut { position: 99, time_micros: Some(9_900) };
        let (_, moved) = x.lifecycle.resume("n", ScopeRef { database_id: db, writer_epoch: epoch }, vec![4; 16], stale).await.expect("stale resume");
        assert_eq!(moved, Some(SuspensionAnswer::Refused {
            refusal: SuspensionRefusal::HeadMoved {
                db,
                cut: suspension.fence,
                head_version: parked.version.0,
                held: Some(rtdb_store::directory::registers::suspension::HeldSuspension {
                    scope: suspension.scope,
                    retry_key: suspension.retry_key.clone(),
                }),
            },
        }));
        assert_eq!(head(&x.log, db).await, parked, "a stale resume neither wakes nor commits a new epoch");

        let (_, resumed) = x.lifecycle.resume("n", ScopeRef { database_id: db, writer_epoch: epoch }, vec![8; 16], suspension.fence).await.expect("resume");
        let Some(SuspensionAnswer::Resumed { resume, successor_epoch }) = resumed.clone() else { panic!("{resumed:?}") };
        assert!(successor_epoch > epoch);
        assert_eq!(resume.resumed.position, resume.suspension.fence.position, "nothing moved the head while suspended");
        assert_eq!(x.lifecycle.version(db).map(|version| version.0), Some(successor_epoch), "the resume wakes the database under it");
        assert!(matches!(storage.admissions.lock().get(&db), Some(WriterAdmission::Serving { retired_through }) if *retired_through >= epoch));

        let (_, again) = x.lifecycle.resume("n", ScopeRef { database_id: db, writer_epoch: epoch }, vec![8; 16], suspension.fence).await.expect("resume again");
        assert_eq!(again, resumed, "a retry under the same key answers the same receipt");
        let (_, conflict) = x.lifecycle.resume("n", ScopeRef { database_id: db, writer_epoch: epoch }, vec![8; 16], stale).await.expect("resume conflict");
        assert_eq!(conflict, Some(SuspensionAnswer::Refused { refusal: SuspensionRefusal::KeyConflict }));
        let (_, other) = x.lifecycle.resume("n", ScopeRef { database_id: db, writer_epoch: epoch }, vec![7; 16], suspension.fence).await.expect("resume under another key");
        assert_eq!(other, Some(SuspensionAnswer::Refused { refusal: SuspensionRefusal::Retired }));
        let (_, old) = x.lifecycle.suspend("n", ScopeRef { database_id: db, writer_epoch: epoch }, vec![6; 16]).await.expect("suspend the old epoch");
        assert_eq!(old, Some(SuspensionAnswer::Refused { refusal: SuspensionRefusal::Retired }), "the old epoch is gone");
        let (_, next) = x.lifecycle.suspend("n", ScopeRef { database_id: db, writer_epoch: successor_epoch }, vec![5; 16]).await.expect("suspend the new epoch");
        assert!(matches!(next, Some(SuspensionAnswer::Suspended { .. })));
    }

    #[tokio::test]
    async fn a_resume_retires_an_epoch_woken_after_its_park() {
        let Suspended { registers, x_log, x, y, db, epoch, .. } = suspended().await;
        assert_eq!(x.lifecycle.wake_for_erasure(db, false).await.unwrap(), Outcome::Writing { db });
        let competing = Arc::clone(&y.lifecycle);
        x_log.after_seal(move || Box::pin(async move {
            assert_eq!(competing.wake_for_erasure(db, false).await.unwrap(), Outcome::Writing { db });
        }));

        let fence = TerminalCut { position: 0, time_micros: None };
        assert_eq!(x.lifecycle.resume("n", ScopeRef { database_id: db, writer_epoch: epoch }, vec![8; 16], fence).await.unwrap(), (Outcome::Redirect { writer: key(2) }, None));
        let raced_epoch = y.lifecycle.version(db).unwrap().0;
        let SuspensionRecord::Resuming { retired_through, .. } = verified(&registers, &x, db).await else { panic!("resuming") };
        assert_eq!(retired_through, raced_epoch);
        for retry_epoch in [epoch, raced_epoch] {
            let (_, answer) = y.lifecycle.suspend("n", ScopeRef { database_id: db, writer_epoch: retry_epoch }, vec![9; 16]).await.unwrap();
            assert_eq!(answer, Some(SuspensionAnswer::Refused { refusal: SuspensionRefusal::Retired }));
        }

        let (_, answer) = y.lifecycle.resume("n", ScopeRef { database_id: db, writer_epoch: epoch }, vec![8; 16], fence).await.unwrap();
        let Some(SuspensionAnswer::Resumed { successor_epoch, .. }) = answer else { panic!("{answer:?}") };
        assert!(successor_epoch > raced_epoch);
        assert_eq!(y.lifecycle.version(db).unwrap().0, successor_epoch);
    }

    #[tokio::test]
    async fn a_suspended_database_refuses_a_terminal_order_and_a_handoff_seal() {
        let Suspended { x, y, db, answer, .. } = suspended().await;
        let SuspensionAnswer::Suspended { suspension } = answer else { panic!("{answer:?}") };
        let parked = head(&x.log, db).await;
        let decision = TerminalDecision::successor(Db(uuid::Uuid::new_v4()), suspension.fence, [5; 32]);
        let terminal = x.lifecycle.seal_terminal("n", decision.clone(), false).await.unwrap_err();
        assert_eq!(terminal.code, rtdb_value::error::SUSPENDED);
        let handoff = y.lifecycle.seal_handoff(db, parked.version, key(1)).await.unwrap_err();
        assert_eq!(handoff.code, rtdb_value::error::SUSPENDED);
        assert_eq!(head(&x.log, db).await, parked);
    }

    #[tokio::test]
    async fn a_resume_after_writes_under_the_suspension_answers_the_head_they_moved_to_once_each_is_verified() {
        let Suspended { x, db, epoch, answer, .. } = suspended().await;
        let SuspensionAnswer::Suspended { suspension } = answer else { panic!("{answer:?}") };
        assert_eq!(x.lifecycle.wake_for_erasure(db, false).await.expect("wake"), Outcome::Writing { db });
        forked(&x, "n", "s").await;
        let (_, moved) = x.lifecycle.resume("n", ScopeRef { database_id: db, writer_epoch: epoch }, vec![7; 16], suspension.fence).await.expect("stale resume");
        let Some(SuspensionAnswer::Refused { refusal: SuspensionRefusal::HeadMoved { cut: current, head_version, held: Some(held), .. } }) = moved else {
            panic!("expected HeadMoved after head advanced under suspension, got {moved:?}");
        };
        assert!(current.position > suspension.fence.position);
        assert_eq!(head_version, head(&x.log, db).await.version.0);
        assert_eq!((held.scope, held.retry_key), (suspension.scope, suspension.retry_key));
        let (_, resumed) = x.lifecycle.resume("n", ScopeRef { database_id: db, writer_epoch: epoch }, vec![8; 16], current).await.expect("resume");
        let Some(SuspensionAnswer::Resumed { resume, .. }) = resumed else { panic!("{resumed:?}") };
        assert_eq!(resume.resumed, current, "the head moved past the fence");
        assert!(resume.sealed.is_some(), "the resumed head carries its exact seal");
    }

    /// Appends one record to the segment `x` writes `db` on, as its writer: the double reads it as erasure unless planted.
    async fn append_one(x: &Node, db: Db) -> u64 {
        let segment = head(&x.log, db).await.value.segment().expect("awake");
        let at = x.db(db).segments.query(&segment).await.expect("query").commit.0.saturating_add(1).max(segment.genesis.base.0);
        x.writer_of(db).append(Lsn(at), vec![Record::plain(Bytes::from_static(b"erase"), [0; 32])]).await.expect("append").end.0
    }

    /// Rolls `db`'s segment on `x` in place, the `n`th roll since the clock started: it reads the segment it rolled past.
    async fn roll(shared: &SharedLog, x: &Node, db: Db, n: i64) -> u64 {
        let lifetime = i64::try_from((logkeeper_contract::D_SEG - rtdb_log::ROLL_LEAD).as_micros()).unwrap();
        let old = head(&x.log, db).await.value.segment().expect("awake");
        shared.set_time(n * lifetime);
        assert!(x.lifecycle.reseal(db).await.expect("roll"), "roll {n}");
        let new = head(&x.log, db).await.value.segment().expect("awake");
        assert_ne!(new.id, old.id);
        new.genesis.base.0 - 1
    }

    fn verified(registers: &Registers, x: &Node, db: Db) -> impl std::future::Future<Output = SuspensionRecord> {
        let (registers, cell) = (registers.clone(), x.lifecycle.cell().clone());
        async move { registers.shared().suspensions().suspension(&cell, db).await.unwrap().expect("recorded").value }
    }

    fn read_through(storage: &FakeStorage, db: Db) -> u64 { storage.suspended.read_through.lock().get(&db).copied().unwrap_or(0) }

    #[tokio::test]
    async fn a_suspension_across_three_rolls_reads_and_releases_each_segment_and_the_resume_reads_nothing_again() {
        let Suspended { storage, registers, shared, x, db, epoch, .. } = suspended().await;
        assert_eq!(x.lifecycle.wake_for_erasure(db, false).await.expect("wake"), Outcome::Writing { db });
        let mut ends = Vec::new();
        for n in 1..=3 {
            append_one(&x, db).await;
            let end = roll(&shared, &x, db, n).await;
            assert_eq!(read_through(&storage, db), end, "roll {n}'s segment is read, so it drops once a root covers it");
            assert!(matches!(verified(&registers, &x, db).await, SuspensionRecord::Suspended { verified_through, .. } if verified_through == end));
            ends.push(end);
        }
        let readings_before_resume = storage.suspended.readings.lock().get(&db).map_or(0, Vec::len);
        assert_eq!(readings_before_resume, 3, "one reading per segment end");
        let expected = TerminalCut { position: ends[2], time_micros: cut_time_at(ends[2]) };
        let (_, resumed) = x.lifecycle.resume("n", ScopeRef { database_id: db, writer_epoch: epoch }, vec![8; 16], expected).await.expect("resume");
        assert!(matches!(resumed, Some(SuspensionAnswer::Resumed { .. })), "{resumed:?}");
        let readings = storage.suspended.readings.lock().get(&db).cloned().unwrap_or_default();
        assert!(readings[readings_before_resume..].iter().all(|reading| matches!(reading,
            rtdb_writer::SegmentReading::Erasure { from, .. } if *from >= ends[2])), "the resume's park reads only its tail: {readings:?}");
    }

    #[tokio::test]
    async fn a_record_found_not_to_be_erasure_at_a_roll_pages_its_segment_still_drops_and_the_resume_refuses_with_its_position() {
        let Suspended { storage, registers, shared, x, db, epoch, .. } = suspended().await;
        assert_eq!(x.lifecycle.wake_for_erasure(db, false).await.expect("wake"), Outcome::Writing { db });
        append_one(&x, db).await;
        let first = roll(&shared, &x, db, 1).await;
        let planted = append_one(&x, db).await;
        *storage.suspended.non_erase_at.lock() = Some(planted);
        let second = roll(&shared, &x, db, 2).await;
        assert_eq!(read_through(&storage, db), second, "segment 2 still drops on schedule: its evidence is the incident and the register");
        let SuspensionRecord::Suspended { verified_through, non_erase_at, .. } = verified(&registers, &x, db).await else { panic!("suspended") };
        assert_eq!((verified_through, non_erase_at), (first, Some(planted)), "the verified head stops before it");
        append_one(&x, db).await;
        let third = roll(&shared, &x, db, 3).await;
        assert_eq!(read_through(&storage, db), third);
        let expected = TerminalCut { position: third, time_micros: cut_time_at(third) };
        let refused = x.lifecycle.resume("n", ScopeRef { database_id: db, writer_epoch: epoch }, vec![8; 16], expected).await.unwrap_err();
        assert_eq!(refused.code, rtdb_writer::SUSPENSION_NON_ERASE_RECORD);
        assert_eq!(refused.context.get("position").and_then(|at| at.as_u64()), Some(planted));
        assert!(matches!(verified(&registers, &x, db).await, SuspensionRecord::Suspended { .. }), "the suspension stands");
    }

    #[tokio::test]
    async fn a_reading_that_fails_at_a_roll_holds_only_that_drop_and_pages_within_the_margin() {
        let Suspended { storage, registers, shared, x, db, .. } = suspended().await;
        assert_eq!(x.lifecycle.wake_for_erasure(db, false).await.expect("wake"), Outcome::Writing { db });
        append_one(&x, db).await;
        storage.suspended.unavailable.store(true, Ordering::SeqCst);
        storage.suspended.within_margin.store(true, Ordering::SeqCst);
        let end = roll(&shared, &x, db, 1).await;
        assert_eq!(read_through(&storage, db), 0, "the unread segment does not drop");
        let readings = storage.suspended.readings.lock().get(&db).cloned().unwrap_or_default();
        assert!(matches!(readings.last(), Some(rtdb_writer::SegmentReading::Unread { .. })), "{readings:?}");
        assert_eq!(storage.suspended.late_incidents.load(Ordering::SeqCst), 1, "it waits within the margin, paged");
        assert!(matches!(verified(&registers, &x, db).await, SuspensionRecord::Suspended { verified_through: 0, .. }));

        storage.suspended.unavailable.store(false, Ordering::SeqCst);
        assert!(!x.lifecycle.reseal(db).await.expect("tick"), "the next tick reads it, and rolls nothing");
        assert_eq!(read_through(&storage, db), end, "once read, it drops on schedule");
        assert!(matches!(verified(&registers, &x, db).await, SuspensionRecord::Suspended { verified_through, .. } if verified_through == end));
    }

    #[tokio::test]
    async fn a_reading_above_the_verified_cut_keeps_the_segment_and_retries_from_the_cut() {
        use rtdb_writer::SegmentReading;

        let Suspended { storage, registers, shared, x, db, .. } = suspended().await;
        assert_eq!(x.lifecycle.wake_for_erasure(db, false).await.unwrap(), Outcome::Writing { db });
        let SuspensionRecord::Suspended { verified_through: cut, .. } = verified(&registers, &x, db).await else { panic!("suspended") };
        let from = append_one(&x, db).await;
        assert!(from > cut);
        append_one(&x, db).await;
        storage.suspended.readable_from.store(from, Ordering::SeqCst);

        let end = roll(&shared, &x, db, 1).await;
        assert_eq!(read_through(&storage, db), 0);
        assert!(matches!(verified(&registers, &x, db).await, SuspensionRecord::Suspended { verified_through, .. } if verified_through == cut));
        let readings = storage.suspended.readings.lock().get(&db).cloned().unwrap();
        assert_eq!(readings[0], SegmentReading::Erasure { from, end });
        assert!(matches!(readings[1], SegmentReading::Unread { from, end: through, .. } if from == cut && through == end));

        storage.suspended.readable_from.store(cut, Ordering::SeqCst);
        assert!(!x.lifecycle.reseal(db).await.unwrap());
        assert_eq!(read_through(&storage, db), end);
        assert!(matches!(verified(&registers, &x, db).await, SuspensionRecord::Suspended { verified_through, .. } if verified_through == end));
    }

    #[tokio::test]
    async fn a_park_whose_reading_fails_drops_nothing_and_the_resume_parks_once_it_reads() {
        let Suspended { storage, x, db, epoch, .. } = suspended().await;
        assert_eq!(x.lifecycle.wake_for_erasure(db, false).await.expect("wake"), Outcome::Writing { db });
        let at = append_one(&x, db).await;
        let expected = TerminalCut { position: at, time_micros: cut_time_at(at) };
        storage.suspended.unavailable.store(true, Ordering::SeqCst);
        assert_eq!(x.lifecycle.park(db).await.unwrap_err().code, SUSPENSION_UNREAD, "a park that cannot read its tail does not happen");
        assert_eq!(x.lifecycle.writing(), vec![db], "its writer, and every record it holds, stay");
        let refused = x.lifecycle.resume("n", ScopeRef { database_id: db, writer_epoch: epoch }, vec![8; 16], expected).await.unwrap_err();
        assert_eq!((refused.code.as_str(), refused.category), (SUSPENSION_UNREAD, AnomalyCategory::Unavailable), "retryable");

        storage.suspended.unavailable.store(false, Ordering::SeqCst);
        let (_, resumed) = x.lifecycle.resume("n", ScopeRef { database_id: db, writer_epoch: epoch }, vec![8; 16], expected).await.expect("resume");
        let Some(SuspensionAnswer::Resumed { resume, .. }) = resumed else { panic!("{resumed:?}") };
        assert!(resume.resumed.position > resume.suspension.fence.position, "the head moved past the fence by the erasure appended");
    }

    #[tokio::test]
    async fn a_park_whose_tail_reading_was_not_recorded_keeps_its_segment_for_the_next_writer_to_read_record_and_drop() {
        let store = LosesASuspensionWrite::new();
        let Suspended { storage, registers, shared, x, db, epoch, .. } =
            suspended_over(Registers::new(Arc::clone(&store) as Arc<dyn ObjectStore>)).await;
        assert_eq!(x.lifecycle.wake_for_erasure(db, false).await.expect("wake"), Outcome::Writing { db });
        append_one(&x, db).await;
        let parked_on = head(&x.log, db).await.value.segment().expect("awake");
        storage.suspended.flush_on_park.store(true, Ordering::SeqCst);
        store.lose_after(1);
        assert_eq!(x.lifecycle.park(db).await.expect("park"), Outcome::Done, "the park stands: only its tail's record was lost");
        let through = parked_cut(&x, db).await.position;
        assert!(shared.holds_key(parked_on.id), "the parked segment stays: nothing drops unread");
        let SuspensionRecord::Suspended { verified_through, .. } = verified(&registers, &x, db).await else { panic!("suspended") };
        assert!(verified_through < through, "the register does not hold the tail");

        assert_eq!(x.lifecycle.wake_for_erasure(db, false).await.expect("the next wake"), Outcome::Writing { db });
        assert!(!x.lifecycle.reseal(db).await.expect("the first tick"), "the tick rolls nothing; it reads the held tail");
        assert!(matches!(verified(&registers, &x, db).await, SuspensionRecord::Suspended { verified_through, .. } if verified_through == through),
            "the next writer read the parked segment from its start and recorded it");
        assert_eq!(read_through(&storage, db), through, "and released it to its covered drop");

        let expected = TerminalCut { position: through, time_micros: cut_time_at(through) };
        let (_, resumed) = x.lifecycle.resume("n", ScopeRef { database_id: db, writer_epoch: epoch }, vec![8; 16], expected).await.expect("resume");
        assert!(matches!(resumed, Some(SuspensionAnswer::Resumed { .. })), "{resumed:?}");
    }

    #[tokio::test]
    async fn a_cold_restore_of_a_suspended_database_is_suspended() {
        let Suspended { x, db, .. } = suspended().await;
        let scope = x.lifecycle.serving_scope(db).await.unwrap().r#ref;
        let to = TerminalCut { position: 0, time_micros: None };
        let refused = x.lifecycle.restore("n", scope, to, None, None, None).await.unwrap_err();
        assert_eq!(refused.code, rtdb_value::error::SUSPENDED);
    }

    #[tokio::test]
    async fn a_cold_restore_rechecks_suspension_after_reading_the_head_under_its_turn() {
        let registers = registers();
        let storage = Arc::new(FakeStorage::default());
        let shared = SharedLog::default();
        let x_log = shared.as_writer(key(1));
        let x = node(&registers, &storage, vec![(pool("p"), x_log.clone())], "x", key(1));
        let y = node(&registers, &storage, vec![(pool("p"), shared.as_writer(key(2)))], "y", key(2));
        let db = created(&x, "n").await;
        assert_eq!(x.lifecycle.wake(db, false).await.unwrap(), Outcome::Writing { db });
        let epoch = x.lifecycle.version(db).unwrap().0;
        x.lifecycle.park(db).await.unwrap();

        let scope = x.lifecycle.serving_scope(db).await.unwrap().r#ref;
        let restoring = Arc::clone(&x.lifecycle);
        x_log.after_head(move || Box::pin(async move {
            tokio::select! {
                biased;
                _ = restoring.hold_turn(db) => panic!("restore read the head before taking its turn"),
                _ = std::future::ready(()) => {}
            }
            let (_, answer) = y.lifecycle.suspend("n", ScopeRef { database_id: db, writer_epoch: epoch }, vec![9; 16]).await.unwrap();
            assert!(matches!(answer, Some(SuspensionAnswer::Suspended { .. })));
        }));
        let to = TerminalCut { position: 0, time_micros: None };
        assert_eq!(x.lifecycle.restore("n", scope, to, None, None, None).await.unwrap_err().code, rtdb_value::error::SUSPENDED);
    }

    #[tokio::test]
    async fn advance_lineage_masks_does_not_wake_a_suspended_parked_database_without_pending_masks() {
        let Suspended { x, db, .. } = suspended().await;
        let before = head(&x.log, db).await;
        assert!(!x.lifecycle.advance_lineage_masks(db).await.unwrap());
        assert_eq!(head(&x.log, db).await, before, "head must stay parked at the same version");
        assert!(x.lifecycle.writer(db).is_none(), "no writer may be opened when no ancestor mask is owed");
    }
}
