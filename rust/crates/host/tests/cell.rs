#![recursion_limit = "256"]

//! RTDB Multi on Logkeeper end to end: one cell of Logkeeper's in-process keepers, two nodes, every database act
//! through the node's lifecycle, every write through `rtdb.v1.Transact`'s serving call and every read through pgwire.

use rtdb_value::error::public;
use rtdb_domain::scope::DecisionScope;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_store::ObjectRead;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use rtdb_store::register::Db;
use rtdb_history::attachment::due::DuePurpose;
mod cell_support;
use cell_support as support;
#[path = "support/storage_law.rs"]
mod storage_law;

use support::{Cell, MEMBER_TTL, Node, NodeOptions, OTHER_POOL, POOL, Q, cut, now_micros};
use rtdb_cell::observed::{LogPlace, Observed, end_position};
use rtdb_log::{Generation, SourceId, StorageRefusal};
use rtdb_storage_encoding::coord::Lsn;
use rtdb_fold_persisted::durable_roots::ColdRoot;
use rtdb_erasure::Collector;
use rtdb_gc::loss::LossReleaseRefusal;
use rtdb_reclaim::AwaitReason;
use rtdb_reclaim_ledger::collection::{CollectionKey, CollectionRecords, ContinuedLoss};
use rtdb_cell::decide::LossEvidence;
use rtdb_cell::lifecycle::desk::{
    LifecycleRead, LifecycleReadAnswer, TerminalReplay,
};
use rtdb_cell_registers::name::DatabaseName;
use rtdb_cell::peer::Verdict;
use rtdb_cell_registers::records::{LifecycleOutcome, TerminalSealEvidenceRecord};
use rtdb_cell_registers::standing::{HeadLife, Standing, SuspensionId, TerminalDecision};

fn docs(rows: &[(i64, &str)]) -> BTreeMap<i64, String> {
    rows.iter().map(|(id, v)| (*id, (*v).to_owned())).collect()
}

/// The cell's standing of `db` and where `node`'s log has it.
async fn observed(node: &Node, db: Db) -> Observed { node.observed(db).await.expect("the database has a standing") }

/// The generation that the writer of `db` appends to.
async fn generation(node: &Node, db: Db) -> Generation {
    let LogPlace::Writing(generation) = observed(node, db).await.log else { panic!("{db} has no writer") };
    generation
}

/// The key of the node that has the seat of `db`.
async fn writer_of(node: &Node, db: Db) -> [u8; 32] { observed(node, db).await.writer().expect("a node has the seat").key }

async fn is_parked(node: &Node, db: Db) -> bool { observed(node, db).await.is_parked() }

async fn is_ended(node: &Node, db: Db) -> bool { observed(node, db).await.life() == HeadLife::Ended }

/// The last position of the parked `db`.
async fn parked_through(node: &Node, db: Db) -> Lsn {
    let LogPlace::Parked { through, .. } = observed(node, db).await.log else { panic!("{db} is not parked") };
    through
}

/// The loss of `lost` that its log proved, which `successor` continues.
async fn continued_loss(node: &Node, lost: Db, successor: Db) -> ContinuedLoss {
    let proof = observed(node, lost).await.record.value.loss_proof().expect("the standing of a lost database holds the proof");
    let id = rtdb_storage_encoding::coord::DatabaseId::from(lost.0);
    let cut = node.log().log.verify_loss(id, &proof).unwrap();
    ContinuedLoss::new(&cut, successor.0).unwrap()
}

/// Stops two of the keepers that hold the newest records of `db`, so that no quorum of them answers, and names them as lost.
fn lose_quorum(cell: &Cell, db: Db) -> (Vec<SourceId>, LossEvidence) {
    let lost: Vec<_> = cell.logs().holders(db.0).into_iter().take(2).collect();
    for keeper in &lost { cell.logs().stop(*keeper); }
    let evidence = LossEvidence {
        keepers: lost.iter().map(|keeper| keeper.0).collect(),
        terminated: vec!["i-keeper-a".into(), "i-keeper-b".into()],
        statement: "both instances terminated by the operator".into(),
        confirmed: true,
    };
    (lost, evidence)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pool_member_requests_an_idle_beacon_from_the_remote_held_owner() {
    use rtdb_cell::{head_access::{AdmittedDatabase, IdleBeacon, RemoteIdleBeacon, SealedChangesReader}, peer::Dialer, pool_reads::HomeRoute};
    use rtdb_cell_membership::{dispatch::DispatchBudget, membership::HomeWriter};
    use rtdb_frame_evidence::certificate::{Selection, SingleLogTimeWitness};
    use rtdb_storage_encoding::coord::{DatabaseId, Version};
    use rtdb_storage_encoding::id::TableRef;
    use rtdb_domain::{cell::CellRange};

    let cell = Cell::new();
    let owner = cell.start_node().await.unwrap();
    let reader = cell.start_node().await.unwrap();
    let db = cell.create("orders", &owner).await.unwrap();
    let database = DatabaseId::from(db.0);
    let _session = owner.session(db).await.unwrap();
    owner.put(db, &[(1, "last write")]).await.unwrap();
    assert!(reader.seats().held(db).is_none());

    let effects = rtdb_effects::system::effects();
    let network = Arc::new(rtdb_net::TcpNetwork::new(Arc::clone(effects.monotonic())));
    let dial = Dialer::new(network, reader.identity().clone(), Duration::from_secs(10), Arc::clone(effects.wall())).unwrap();
    let pool = reader.pool();
    let route = Arc::new(HomeRoute::new(reader.acts().cell().clone(), pool.clone(), Arc::clone(reader.pool_logs()), reader.registers().control_records(), Arc::clone(effects.wall())));
    let cutoff = effects.monotonic().now();
    let expired = DispatchBudget::until(effects.monotonic(), cutoff);
    assert!(matches!(route.peer_of(database, &expired).await.unwrap(), HomeWriter::Unknown));
    let budget = &DispatchBudget::until(effects.monotonic(), cutoff + Duration::from_secs(10));
    let HomeWriter::Live(member) = route.peer_of(database, budget).await.unwrap() else { panic!("Home writer was unresolved") };
    assert_eq!(member.pool(), &pool);

    let beacon = Arc::new(RemoteIdleBeacon::new(route, dial, rtdb_adapter_services::idle_owner::MarkTransport::new(&rtdb_budget::memory::MemoryBudget::new(64 << 20))));
    let access = reader.head_access();
    let views = rtdb_cell::cut_views::CutViews::new(
        pool.clone(), reader.log().clone(), reader.registers().control_records(), reader.storage().clone(),
        reader.claim_keeper(), rtdb_budget::memory::MemoryBudget::new(64 << 20), 1 << 20, 64,
    );
    let changes = SealedChangesReader::new(views, cell.logs().identities()).with_idle_beacon(beacon.clone());
    let archive = access.open_owner_archive(&changes, pool.as_str(), AdmittedDatabase::unasked(db.0)).await.unwrap();
    let before = archive.home().cut();
    let at = before.basis.version();
    let table = archive.home().state().snapshot().table_entry(&TableRef::new("public", "docs")).unwrap().oid;
    let selection = Selection { tables: vec![table], windows: vec![CellRange::ALL] };
    assert_eq!(beacon.request(database, at).await.unwrap(), None);
    cell.advance_witness(Duration::from_secs(2));
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(access.advance_idle_owner_time(pool.as_str(), &archive, at, Version(u64::MAX)).await.unwrap());
    let advanced = access.open_owner_archive(&changes, pool.as_str(), AdmittedDatabase::unasked(db.0)).await.unwrap();
    assert_eq!(advanced.home().cut().basis.version(), at);
    let checked = advanced.certify(at, Version(u64::MAX), &selection, None, false).await.unwrap();
    assert!(checked.certificate.version() > at.0);
    assert_eq!(checked.certificate.proof().witness, Some(&SingleLogTimeWitness::Judge));
    assert!(checked.owner.time.is_some_and(|time| time > before.system_time));
}

#[tokio::test(flavor = "multi_thread")]
async fn the_idle_owner_listener_refuses_non_mark_calls_and_invalid_openings() {
    use rtdb_cell_membership::{dispatch::DispatchBudget, membership::HomeWriter, peer_protocol};
    use rtdb_cell::{peer, pool_reads::HomeRoute};
    use rtdb_identity::{NodeIdentity, PeerPolicy};
    use rtdb_net::{NetStream, TcpNetwork, dial_name};
    use rtdb_storage_encoding::coord::DatabaseId;
    use rtdb_value::error::Result;

    const ALPN: &str = "rtdb-idle-owner/1";
    let cell = Cell::new();
    let owner = cell.start_node().await.unwrap();
    let reader = cell.start_node().await.unwrap();
    let foreign = cell.start_node_in(OTHER_POOL).await.unwrap();
    let db = cell.create("orders", &owner).await.unwrap();
    let _session = owner.session(db).await.unwrap();
    assert!(owner.seats().held(db).is_some());

    let database = DatabaseId::from(db.0);
    let effects = rtdb_effects::system::effects();
    let net = TcpNetwork::new(Arc::clone(effects.monotonic()));
    let route = HomeRoute::new(reader.acts().cell().clone(), reader.pool(), Arc::clone(reader.pool_logs()), reader.registers().control_records(), Arc::clone(effects.wall()));
    let budget = &DispatchBudget::within(effects.monotonic(), Duration::from_secs(10));
    let HomeWriter::Live(member) = route.peer_of(database, budget).await.unwrap() else { panic!("Home writer was unresolved") };
    let address = member.addr();
    let open = async |identity: &NodeIdentity, db_id: DatabaseId, owner: Option<u32>| -> Result<NetStream> {
        let within = Duration::from_secs(10);
        let mut tls = identity.client_config(PeerPolicy::Cell(identity.scope().cell)).unwrap();
        Arc::make_mut(&mut tls).alpn_protocols = vec![ALPN.as_bytes().to_vec()];
        let name = rustls::pki_types::ServerName::try_from("rtdb-peer").unwrap();
        let mut stream = dial_name(&net, address, within).await?.secure_client(name, tls, within).await?;
        assert_eq!(stream.alpn_protocol(), Some(ALPN.as_bytes()));
        peer_protocol::write_frame(&mut stream, ALPN, &serde_json::json!({ "db_id": db_id, "owner": owner })).await?;
        peer_protocol::read_frame::<Result<()>>(&mut stream, ALPN).await??;
        Ok(stream)
    };
    for (identity, shard) in [(reader.identity(), Some(0)), (reader.identity(), Some(1)), (foreign.identity(), None)] {
        let Err(refusal) = open(identity, database, shard).await else { panic!("Invalid owner opening was admitted") };
        assert!(refusal.is(&rtdb_cell_registers::errors::PEER_SCOPE.kind), "{refusal:?}");
    }
    let missing = DatabaseId::from_log_number(7);
    let Err(refusal) = open(reader.identity(), missing, None).await else { panic!("An unheld owner admitted a Mark session") };
    let unavailable = peer::idle_owner::owner_unavailable();
    assert!(refusal.is(&unavailable.kind), "{refusal:?}");
    assert_eq!(refusal.message, unavailable.message);

    let stream = open(reader.identity(), database, None).await.unwrap();
    let endpoint = tonic::transport::Endpoint::from_static("http://idle-owner.test").timeout(Duration::from_secs(10));
    let channel = rtdb_grpc::client::channel(endpoint, stream).await.unwrap();
    for (path, code) in [
        ("/rtdb.peer.v1.PeerPort/Read", tonic::Code::PermissionDenied),
        ("/rtdb.shard.v1.ShardPort/Mark", tonic::Code::Unimplemented),
    ] {
        let non_mark = tower::ServiceBuilder::new().map_request(move |mut request: http::Request<tonic::body::Body>| {
            *request.uri_mut() = http::Uri::from_static(path);
            request
        }).service(channel.clone());
        let mut client = rtdb_adapter_api::RtdbClient::new(non_mark);
        let status = client.capabilities(rtdb_adapter_api::v1::CapabilitiesRequest {}).await.unwrap_err();
        assert_eq!(status.code(), code, "{path}");
        if code == tonic::Code::PermissionDenied {
            assert_eq!(status.message(), "This Home serves owner time", "{path}");
        }
    }

    drop(channel);
    foreign.kill().await;
    reader.kill().await;
    owner.kill().await;
}

// ---------------------------------------------------------------------------------------------------------------------
// M4 joint end-to-end plan (RTDB + Logkeeper, IDEAL §0).
//
// Every scenario below carries a step comment: setup, actions, then the exact assertions. The shared terms:
// - Setup is always `Cell::new()`: Logkeeper's keepers in this process, the control registers, a memory S3, file KMS, one pool
//   `POOL` in cell `CELL`, storage domain `DOMAIN` ("e2e"). Nodes are `cell.start_node()`.
// - Standing: the cell's record of the database (`StandingRecord`). It says who has the seat and how the database ended. Every
//   change of it takes the next revision, and a refused change leaves it as it was.
// - Log place: `Writing(generation)`, `Parked { through, digest }`, `Over { through }` or `Absent`, as the pool's log answers.
// - Tenure: the epoch at which the writer opened. A roll changes the generation and not the tenure.
// - Root basis (IDEAL §0.2), in the root object, only: `Empty`, `Fork { parent }` or a root that the database published itself.
// - Witnessed time: the time of the keepers, from the log's own window, never the node's wall clock.
// - "Must NOT happen" lists are assertions too: no wake (the log stays parked or over), no
//   write (the revision does not move), no rebind (the database id's route and name entries are unchanged).
// ---------------------------------------------------------------------------------------------------------------------

// The create publishes the first writer with its birth proof. An acknowledged write
// is visible to a fresh session without installing another writer.
#[tokio::test(flavor = "multi_thread")]
async fn a_created_database_reads_back_its_acknowledged_write_on_a_fresh_session() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let db = cell.create("orders", &node).await.unwrap();
    let birth = observed(&node, db).await;
    assert!(birth.writer().is_some(), "create publishes its first writer");

    node.put(db, &[(1, "one"), (2, "two")]).await.unwrap();
    let reader = node.session(db).await.unwrap();
    assert_eq!(reader.docs(None).await.unwrap(), docs(&[(1, "one"), (2, "two")]));
    assert_eq!(observed(&node, db).await.writer_epoch(), birth.writer_epoch());
    node.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_full_node_keeps_serving_its_busy_writer_and_reuses_the_slot_after_park() {
    use rtdb_cell::agent::{admission::AdmissionOptions, residency::WakeKind};
    use rtdb_storage_encoding::coord::DatabaseId;

    let cell = Cell::new();
    let node = cell.start_node_with(NodeOptions {
        admission: AdmissionOptions { max_open: 1, ..AdmissionOptions::default() },
        ..NodeOptions::default()
    }).await.unwrap();
    let cold = cell.create("orders", &node).await.unwrap();
    node.park(cold).await.unwrap();
    let active = cell.create("inventory", &node).await.unwrap();
    let (Verdict::Accept { scope }, Some(held)) = node.agent().residency()
        .wake(DatabaseId::from(active.0), WakeKind::Demand).await.unwrap() else { panic!("expected a writer") };

    node.put(active, &[(1, "before")]).await.unwrap();
    assert!(matches!(node.wake(cold).await.unwrap(), Verdict::Overloaded { .. }));
    node.put(active, &[(2, "after")]).await.unwrap();
    assert!(matches!(node.wake(cold).await.unwrap(), Verdict::Overloaded { .. }));
    assert!(is_parked(&node, cold).await);
    assert_eq!(node.session(active).await.unwrap().docs(None).await.unwrap(), docs(&[(1, "before"), (2, "after")]));
    assert_eq!(observed(&node, active).await.writer_epoch(), scope.r#ref.writer_epoch);

    drop(held);
    node.park(active).await.unwrap();
    assert!(matches!(node.wake(cold).await.unwrap(), Verdict::Accept { .. }));
    node.kill().await;
}

// Failover.
// Setup: one cell, nodes A and B.
// Actions and assertions:
// 1. A creates D and writes (1,"acknowledged"): A has the seat.
// 2. Kill A. While A's member record is live, `B.wake(D)` is not `Accept`.
// 3. After MEMBER_TTL + 2q, a session on B fails D over: B takes the log and then the seat, in a later tenure.
// 4. B reads `{1:"acknowledged"}`; B writes (2,"after failover") and reads both rows. The generation of the claim stays.
// Must NOT happen: A's write lost; B taking D while A's member record is live; a roll that follows the claim.
#[tokio::test(flavor = "multi_thread")]
async fn a_killed_writers_acknowledged_write_is_served_by_the_node_that_fails_it_over() {
    let cell = Cell::new();
    let first = cell.start_node().await.unwrap();
    let second = cell.start_node().await.unwrap();
    let db = cell.create("orders", &first).await.unwrap();
    first.put(db, &[(1, "acknowledged")]).await.unwrap();
    let killed = writer_of(&first, db).await;
    let predecessor = first.serving_scope(db).await.unwrap();

    first.kill().await;
    assert!(
        !matches!(second.wake(db).await.unwrap(), Verdict::Accept { .. }),
        "while the writer's member record is live, the other node does not take the database",
    );
    tokio::time::sleep(MEMBER_TTL + Q * 2).await;

    let session = second.session(db).await.unwrap();
    let successor = second.serving_scope(db).await.unwrap();
    assert!(successor.r#ref.writer_epoch > predecessor.r#ref.writer_epoch);
    assert_ne!(writer_of(&second, db).await, killed, "the standing names the second node");
    let claimed = generation(&second, db).await;
    assert_eq!(session.docs(None).await.unwrap(), docs(&[(1, "acknowledged")]));
    second.put(db, &[(2, "after failover")]).await.unwrap();
    assert_eq!(session.docs(None).await.unwrap(), docs(&[(1, "acknowledged"), (2, "after failover")]));
    assert_eq!(generation(&second, db).await, claimed, "no roll follows the claim");
    second.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cold_snapshot_does_not_hold_the_writer_seat_or_block_a_demand_upgrade() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let db = cell.create("orders", &node).await.unwrap();
    let id = rtdb_storage_encoding::coord::DatabaseId::from(db.0);
    let (first, _) = node.put_recorded(db, &[(1, "parked")]).await.unwrap();
    node.park(db).await.unwrap();
    let parked = observed(&node, db).await;
    let serving = node.agent().residency();
    let (view, basis) = serving.parked_snapshot(id, 0).await.unwrap().unwrap();
    assert!(basis.position() >= first);
    assert_eq!(observed(&node, db).await.log, parked.log);
    assert!(serving.held_databases().is_empty());

    let (read, write) = tokio::join!(
        serving.parked_snapshot(id, 0),
        node.put_recorded(db, &[(2, "woken")]),
    );
    let (second, _) = write.unwrap();
    if let Some((overlap, cut)) = read.unwrap() {
        assert_eq!(cut, basis);
        assert_eq!(overlap.handle().applied_head().await.unwrap().cut().basis, basis);
    }
    assert!(second > basis.position());
    assert_eq!(view.handle().applied_head().await.unwrap().cut().basis, basis);
    assert!(serving.parked_snapshot(id, 0).await.unwrap().is_none());
    assert!(observed(&node, db).await.writer_epoch() > parked.writer_epoch());
    assert_eq!(node.session(db).await.unwrap().docs(None).await.unwrap(), docs(&[(1, "parked"), (2, "woken")]));
    drop(view);
    node.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_erasure_wake_fences_a_new_generation_while_a_cold_snapshot_is_held() {
    use rtdb_cell::agent::residency::WakeKind;

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let db = cell.create("orders", &node).await.unwrap();
    let id = rtdb_storage_encoding::coord::DatabaseId::from(db.0);
    node.put(db, &[(1, "private")]).await.unwrap();
    node.park(db).await.unwrap();
    let serving = node.agent().residency();
    let (snapshot, _) = serving.parked_snapshot(id, 0).await.unwrap().unwrap();
    let parked = observed(&node, db).await;
    let (verdict, hold) = serving.wake(id, WakeKind::Erasure).await.unwrap();
    assert!(matches!(verdict, Verdict::Accept { .. }));
    assert!(hold.is_some());
    let opened = observed(&node, db).await;
    assert!(matches!(opened.log, LogPlace::Writing(_)));
    assert!(opened.writer_epoch() > parked.writer_epoch());
    assert!(serving.parked_snapshot(id, 0).await.unwrap().is_none());
    assert_eq!(snapshot.handle().local_writer_epoch().await, None);
    drop((snapshot, hold));
    node.kill().await;
}

// Park and wake.
// Setup: one cell, nodes A and B.
// Actions and assertions:
// 1. A creates D and writes (1,"parked").
// 2. `A.park(D)`: A flushes a root through its last record and parks the log on it. The log is `Parked` there.
// 3. After the park A holds no database.
// 4. A session on B wakes D in a later tenure. B reads `{1:"parked"}`, writes (2,"woken") and reads both rows.
// Must NOT happen: a wake on A; a row lost between the park and the wake.
#[tokio::test(flavor = "multi_thread")]
async fn a_parked_database_wakes_on_another_node_with_every_write() {
    let cell = Cell::new();
    let first = cell.start_node().await.unwrap();
    let second = cell.start_node().await.unwrap();
    let db = cell.create("orders", &first).await.unwrap();
    let session = first.session(db).await.unwrap();
    first.put(db, &[(1, "parked")]).await.unwrap();

    first.park(db).await.unwrap();
    drop(session);
    assert!(is_parked(&first, db).await, "the park left the log on its root");
    assert!(first.agent().residency().held_databases().is_empty(), "the parking node no longer writes it");

    let (Verdict::Accept { scope }, Some(_wake_use)) = second.agent().residency().wake(
        rtdb_storage_encoding::coord::DatabaseId::from(db.0), rtdb_cell::agent::residency::WakeKind::Demand,
    ).await.unwrap() else { panic!("expected a wake") };
    assert_eq!(scope.r#ref.database_id, db);
    assert_eq!(scope.r#ref.writer_epoch, observed(&second, db).await.writer_epoch());
    assert_eq!((scope.pool.as_str(), scope.cell.as_str()), (POOL, support::CELL));
    let session = second.session(db).await.unwrap();
    assert_eq!(writer_of(&second, db).await, second.writer_key());
    assert_eq!(session.docs(None).await.unwrap(), docs(&[(1, "parked")]));
    second.put(db, &[(2, "woken")]).await.unwrap();
    assert_eq!(session.docs(None).await.unwrap(), docs(&[(1, "parked"), (2, "woken")]));
    first.kill().await;
    second.kill().await;
}

// Fork at a past cut.
// Setup: one cell, one node.
// Actions and assertions:
// 1. Create P, write (1,"before"). Take cut `at`. Write (2,"after the cut").
// 2. `fork("parent","child", Some(at))` -> child C, whose root has the basis `Fork { parent }`. C's log starts empty at position 0,
//    and its versions go on above the parent's.
// 3. Write (3,"after the fork") to P. A session on C wakes it: C reads `{1:"before"}`, equal to P read at `at`; P reads all
//    three rows.
// Must NOT happen: C sees row 2 or 3.
#[tokio::test(flavor = "multi_thread")]
async fn a_fork_at_a_past_cut_equals_its_parent_there_and_never_sees_its_later_writes() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    let session = node.session(parent).await.unwrap();
    let (before, before_micros) = node.put_recorded(parent, &[(1, "before")]).await.unwrap();
    let at = cut().await;
    node.put(parent, &[(2, "after the cut")]).await.unwrap();

    let (child, _) = node.fork_as_of(parent, "child", at).await.unwrap();
    let _ = node.fork(parent, "child-at", Some(before)).await.unwrap();
    assert_eq!(node.seats().cut_time(parent, rtdb_storage_encoding::coord::Version(before)).await.unwrap(), Some(before_micros), "a fork at a position answers the parent's recorded time there");
    node.put(parent, &[(3, "after the fork")]).await.unwrap();

    let forked = node.session(child).await.unwrap();
    let at_the_cut = session.docs(Some(at)).await.unwrap();
    assert_eq!(at_the_cut, docs(&[(1, "before")]));
    assert_eq!(forked.docs(None).await.unwrap(), at_the_cut, "the child is its parent at the cut");
    assert_eq!(session.docs(None).await.unwrap(), docs(&[(1, "before"), (2, "after the cut"), (3, "after the fork")]));
    node.kill().await;
}

// 1. P is awake and commits rows 1 and 2. The point of a fork at its head is told, and a child is forked there.
// 2. P parks and tells the point again.
// Must NOT happen: a child without row 1 or 2, or a point below the last commit.
#[tokio::test(flavor = "multi_thread")]
async fn a_fork_at_the_head_holds_every_commit_of_an_awake_and_of_a_parked_parent() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    node.put(parent, &[(1, "first")]).await.unwrap();
    let (last, _) = node.put_recorded(parent, &[(2, "second")]).await.unwrap();
    for (parked, name) in [(false, "awake-child"), (true, "parked-child")] {
        if parked {
            node.checkpoint(parent).await.unwrap();
        } else {
            assert!(observed(&node, parent).await.writer().is_some(), "awake");
        }
        let LifecycleReadAnswer::ForkPoint(Some(point)) = node.acts().read(LifecycleRead::ForkPoint { db: parent }).await.unwrap() else {
            panic!("a born database tells its fork point");
        };
        assert!(point.0 >= last, "the last commit is in the cut");
        let (child, _) = node.fork(parent, name, Some(point.0)).await.unwrap();
        assert_eq!(node.session(child).await.unwrap().docs(None).await.unwrap(), docs(&[(1, "first"), (2, "second")]));
    }
    node.kill().await;
}

// A parked parent's cut time.
// Setup: one cell, one node.
// Actions and assertions:
// 1. Create P, write (1,"kept") at position p and time t, then park it on a root that covers p.
// 2. The parent's cut time at p, read from storage without waking P, is t.
// Must NOT happen: no time, or another batch's, for a position the parked root holds.
#[tokio::test(flavor = "multi_thread")]
async fn a_parked_parents_cut_time_is_its_batch_time_there() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    let (kept, kept_micros) = node.put_recorded(parent, &[(1, "kept")]).await.unwrap();
    node.checkpoint(parent).await.unwrap();
    assert!(is_parked(&node, parent).await, "parked");
    assert_eq!(node.seats().cut_time(parent, rtdb_storage_encoding::coord::Version(kept)).await.unwrap(), Some(kept_micros));
    node.kill().await;
}

// 1. A quiet database P, awake and then parked, tells the cut as of a time after its last commit.
// 2. The next commit of P has a time after the one that was asked for, also in the writer that wakes it.
// Must NOT happen: a commit with a time up to the one asked for that the cut lacks.
#[tokio::test(flavor = "multi_thread")]
async fn no_commit_after_a_restore_time_was_told_is_timed_up_to_it() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let db = cell.create("parent", &node).await.unwrap();
    let (mut last, _) = node.put_recorded(db, &[(1, "kept")]).await.unwrap();
    for parked in [false, true] {
        if parked { node.checkpoint(db).await.unwrap(); }
        let at = cut().await;
        let mut told = node.seats().resolve_restore_time(db, at).await;
        for _ in 0..100 {
            // The writer marks the time only after a quiet second.
            if !matches!(&told, Err(ahead) if ahead.code == rtdb_value::errors::BASIS_AHEAD) { break; }
            tokio::time::sleep(Duration::from_millis(100)).await;
            told = node.seats().resolve_restore_time(db, at).await;
        }
        assert!(told.unwrap().1.position >= last, "the cut holds the last commit before the time");
        let (next, time) = node.put_recorded(db, &[(2, "later")]).await.unwrap();
        assert!(time > at);
        last = next;
    }
    node.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restore_in_place_returns_the_database_to_a_past_cut_under_the_same_name() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let db = cell.create("orders", &node).await.unwrap();
    let _session = node.session(db).await.unwrap();
    node.put(db, &[(1, "kept")]).await.unwrap();
    let at = cut().await;
    node.put(db, &[(1, "undone"), (2, "undone")]).await.unwrap();

    let LifecycleReadAnswer::RestoreTime { cut: to, .. } = node.acts().read(LifecycleRead::RestoreTime { db, as_of_micros: at }).await.unwrap() else {
        panic!("expected restore time");
    };
    let to_come = node.seats().resolve_restore_time(db, at + 3_600_000_000).await.unwrap_err();
    assert_eq!(to_come.code, rtdb_value::errors::BASIS_AHEAD, "a commit can still land before that time");
    let LifecycleReadAnswer::RestorePoints(points) = node.acts().read(LifecycleRead::RestorePoints { db }).await.unwrap() else {
        panic!("expected restore points");
    };
    assert_eq!(points.last_commit.0, node.last_commit(db).await.unwrap(), "what an operator reads is what the order is judged by");
    node.put(db, &[(2, "a hold after the operator looked")]).await.unwrap();
    let late = node.restore_seen(db, to.position, None, points.last_commit.0).await.unwrap_err();
    assert_eq!(late.code, rtdb_log::errors::HEAD_MOVED);
    let receipt = node.restore(db, to.position, None).await.unwrap().unwrap();
    let marker = receipt.restored.unwrap();
    assert_eq!(marker.mark.cap, rtdb_storage_encoding::coord::Version(to.position));
    assert_eq!(node.serving_scope(db).await.unwrap(), receipt.successor);

    let restored = node.session(db).await.unwrap();
    assert_eq!(restored.docs(None).await.unwrap(), docs(&[(1, "kept")]));
    node.put(db, &[(3, "after the restore")]).await.unwrap();
    assert_eq!(restored.docs(None).await.unwrap(), docs(&[(1, "kept"), (3, "after the restore")]));
    node.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fork_child_rewinds_to_its_reported_inherited_floor_after_writes() {
    rewind_fork_floor(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_moved_fork_child_rewinds_to_its_reported_inherited_floor() {
    rewind_fork_floor(true).await;
}

/// The birth of a fork, as the first record of its log in `birth` states it.
fn forked_birth(birth: &rtdb_log::CommittedPacket) -> rtdb_history::lineage::ForkedBirth {
    let frame = birth.frame(Lsn(1)).expect("the birth is the first record");
    rtdb_frame_evidence::stored_frame::StoredFrame::decode(&frame.body).unwrap().opening.header.birth().and_then(|birth| birth.forked())
        .expect("the birth of a fork")
}

async fn rewind_fork_floor(move_pools: bool) {
    use rtdb_cell::head_evidence::ConfirmedKind;
    use rtdb_cell::floor_evidence::FloorEvidence;
    use rtdb_storage_encoding::coord::TerminalCut;
    use rtdb_history::lineage::restore::RestoreCutProof;

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    let (position, time) = node.put_recorded(parent, &[(1, "inherited")]).await.unwrap();
    node.put(parent, &[(2, "outside the fork cut")]).await.unwrap();
    let (child, _) = node.fork(parent, "child", Some(position)).await.unwrap();
    node.put(child, &[(1, "changed by child"), (3, "inserted by child")]).await.unwrap();
    assert_eq!(node.session(child).await.unwrap().docs(None).await.unwrap(), docs(&[(1, "changed by child"), (3, "inserted by child")]));

    let destination = if move_pools {
        let destination = cell.start_node_in(OTHER_POOL).await.unwrap();
        cell.move_to(child, "child", &destination).await.unwrap();
        assert!(observed(&node, child).await.left(), "the log of the pool that it left has it no more");
        assert!(is_parked(&destination, child).await, "the destination adopts the parked log");
        Some(destination)
    } else { None };
    let serving = destination.as_ref().unwrap_or(&node);
    let scope = serving.serving_scope(child).await.unwrap().r#ref;
    let observed = serving.scoped_head_evidence(child, scope.writer_epoch).await.unwrap();
    let birth = match observed.kind {
        ConfirmedKind::Awake { restorable_floor: FloorEvidence::Fork(birth), .. } if !move_pools => birth,
        ConfirmedKind::Parked { restorable_floor: FloorEvidence::Fork(birth), .. } if move_pools => birth,
        _ => panic!("Heads reports the child's inherited floor"),
    };
    birth.verify(serving.log().log.as_ref()).unwrap();
    let inherited = forked_birth(&birth).branch().unwrap();
    let to = TerminalCut { position: inherited.cut.basis.version.0, time_micros: inherited.time_micros() };
    assert_eq!(to, TerminalCut { position, time_micros: Some(time) });
    let below = TerminalCut { position: position - 1, time_micros: None };
    let error = serving.restore(child, below.position, None).await.unwrap_err();
    assert_eq!(error.code.name, rtdb_value::error::CUT_RETIRED);

    let retry = Some([19; 32]);
    let receipt = serving.restore(child, to.position, retry).await.unwrap().unwrap();
    let restored = receipt.restored.as_ref().unwrap();
    assert_eq!(restored.mark.cap, rtdb_storage_encoding::coord::Version(position));
    assert_eq!(restored.proof, RestoreCutProof::ForkBirth(birth.encode().unwrap().to_vec()));
    assert_eq!(serving.restore(child, to.position, retry).await.unwrap(), Some(receipt));
    assert_eq!(serving.session(child).await.unwrap().docs(None).await.unwrap(), docs(&[(1, "inherited")]));
    if let Some(destination) = destination { destination.kill().await; }
    node.kill().await;
}

// Declared loss.
// Setup: one cell, one node.
// Actions and assertions:
// 1. Create D and write one row. Read the newest durable root `durable` (for a database that never flushed, its birth root).
// 2. Stop two of the keepers that hold its records, so that no quorum answers.
// 3. `declare_lost("orders", evidence)` with the keeper ids, terminated instances, statement and `confirmed: true`. D's
//    standing is `Ended(Lost)` with D2 as the successor, at the position of `durable`: nothing past it is known, so everything
//    acknowledged above it is reported lost. The log's own proof of the loss says the same position.
// 4. A session wakes D2 and reads the durable state only (here empty).
// Must NOT happen: D written after step 3; D2 serving any write above `durable`.
#[tokio::test(flavor = "multi_thread")]
async fn a_declared_loss_names_a_successor_at_the_newest_durable_root_and_reports_the_writes_above_it_lost() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let db = cell.create("orders", &node).await.unwrap();
    node.put(db, &[(1, "acknowledged, then lost")]).await.unwrap();
    let durable = node.storage().newest_root(db.0).await.unwrap().expect("a database has its birth root").through;

    let (_, evidence) = lose_quorum(&cell, db);
    let planned = Db(uuid::Uuid::new_v4());
    let successor = match node.declare_lost(db, "orders", planned, evidence).await.unwrap() {
        LifecycleOutcome::Lost { successor, .. } => successor,
        other => panic!("the declaration answered {other:?}"),
    };
    let Standing::Ended(TerminalDecision::Lost { successor: named, end_position, .. }) = observed(&node, db).await.standing else {
        panic!("the lost database ended")
    };
    assert_eq!(named, successor.0);
    assert_eq!(end_position, durable.0, "the End is at the durable root: every acknowledged write above it is reported lost");
    assert_eq!(continued_loss(&node, db, successor).await.end(), durable);

    let served = node.session(successor).await.unwrap();
    match served.docs(None).await {
        Ok(rows) => assert_eq!(rows, docs(&[]), "the successor starts at the durable root, its birth root"),
        Err(error) => assert!(error.message.as_deref().is_some_and(|message| message.contains("Table not found: docs")),
            "the successor starts at its birth root, which has no `docs`: {error:?}"),
    }
    node.kill().await;
}

// A declared loss's surviving prefix.
// Setup: one cell, one node.
// Actions and assertions:
// 1. Create D, write (1,"kept") at position p and time t, and park it, so a checkpoint covers p.
// 2. Write (2,"lost") at position q, which wakes D; stop two of the keepers that hold it.
// 3. The declaration answers the successor and the prefix D and it share: the checkpoint's position, in [p, q), and
//    time t, since the park's own records are no batches.
// 4. The successor serves exactly the writes at or below that cut, and once it has served the lost database answers no
//    read, judged by `storage_law::declared_loss` (`DeclaredLoss`, `RTDB.System.Sim.survivingPrefix`).
// 5. Once the served log settles what it owes, the process has raised exactly one incident for the tail it served through the
//    lost write, judged by `storage_law::revocations` over `Revocations::raised`, the Fold of the node's served log
//    (history 3).
// Must NOT happen: a prefix past the checkpoint, which the successor does not hold; a read the lost database answers
// after its successor served.
#[tokio::test(flavor = "multi_thread")]
async fn a_declared_loss_answers_the_prefix_its_successor_shares() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let db = cell.create("orders", &node).await.unwrap();
    let (kept, kept_micros) = node.put_recorded(db, &[(1, "kept")]).await.unwrap();
    node.checkpoint(db).await.unwrap();
    let (lost_at, _) = node.put_recorded(db, &[(2, "lost")]).await.unwrap();

    let (_, evidence) = lose_quorum(&cell, db);
    let LifecycleOutcome::Lost { successor, end_position: position, .. } = node.declare_lost(db, "orders", Db(uuid::Uuid::new_v4()), evidence).await.unwrap() else {
        panic!("the declaration made no successor")
    };
    let time_micros = node.seats().cut_time(db, rtdb_storage_encoding::coord::Version(position)).await.unwrap();
    assert!((kept..lost_at).contains(&position), "the checkpoint's cut, {position}, holds {kept} and not {lost_at}");
    assert_eq!(time_micros, Some(kept_micros), "the last batch at or below the cut is the kept write");
    let record = node.registers().control_records().loss_record(&rtdb_store::register::Cell::new(support::CELL), db).await.unwrap().unwrap();
    assert_eq!((record.successor, record.surviving), (successor, Some(rtdb_cell_registers::records::SurvivingCut { position, time_micros })),
        "the lost database answers the prefix its successor shares");

    let acknowledged = [
        storage_law::LossWrite { key: 1, value: "kept".into(), position: kept },
        storage_law::LossWrite { key: 2, value: "lost".into(), position: lost_at },
    ];
    let successor_rows = node.session(successor).await.unwrap().docs(None).await.unwrap();
    let lost_answered_after = match node.session(db).await {
        Ok(session) => session.docs(None).await.ok(),
        Err(_) => None,
    };
    let observed = storage_law::DeclaredLossObservation {
        lost: db.0.as_u128(),
        successor: successor.0.as_u128(),
        cut: position,
        acknowledged: &acknowledged,
        successor_rows: &successor_rows,
        lost_answered_after: lost_answered_after.as_ref(),
    };
    if let Err(violation) = storage_law::declared_loss(&observed) {
        panic!("{violation}");
    }

    // One incident per revocation (`storage_law::revocations`, `RTDB.System.Sim.settlementWatch`): the writer served the
    // unended tail through `lost_at` before the loss, so once the served log settles what it owes the process raises exactly one
    // incident for it, the Fold of its served log (`Revocations::raised`), since `lost_at` lies above the frontier `position`.
    // A second settlement must raise none: a tail served again after its revocation is the same revocation
    // (09 G9), so the feed is judged after each read.
    let served = [storage_law::ServedTailObservation { db: db.0.as_u128(), served_through: lost_at, frontier: Some(position) }];
    for _read in 0..2 {
        if let Err(violation) = storage_law::revocations(&served, &incident_feed(&node, db).await, true) {
            panic!("{violation}");
        }
    }
    node.kill().await;
}

/// The node's incident feed for `db`: the Fold of its served log (`rtdb_served::served::Revocations::raised`, Lean
/// `RTDB.Log.Served`), as `storage_law::revocations` reads it. A served tail that lost its end owes the log a `Revoked` record.
/// The node's watch appends it, and so does this read first (a record appended twice raises once,
/// `RTDB.Log.Served.revoked_stays`).
async fn incident_feed(node: &Node, db: Db) -> Vec<storage_law::RaisedIncident> {
    let claims = &node.claims().claims;
    claims.settle_owed().await.unwrap();
    claims
        .raised()
        .into_iter()
        .filter(|incident| incident.db.uuid() == db.0)
        .map(|incident| storage_law::RaisedIncident {
            db: incident.db.uuid().as_u128(),
            claim: incident.claim.position.0,
            frontier: incident.frontier.0,
        })
        .collect()
}

/// The seeds the seeded cell histories run: `RTDB_CELL_SWEEP_SEED=<n>` replays one, `RTDB_CELL_SWEEP_SEEDS=<count>` runs
/// `1..=count` (default 3).
fn cell_seeds() -> std::ops::RangeInclusive<u64> {
    let read = |name: &str| std::env::var(name).ok().and_then(|value| value.parse::<u64>().ok());
    match read("RTDB_CELL_SWEEP_SEED") {
        Some(seed) => seed..=seed,
        None => 1..=read("RTDB_CELL_SWEEP_SEEDS").unwrap_or(3).max(1),
    }
}

/// SplitMix64 over one seed: the order of a seeded cell history's steps.
struct Steps(u64);

impl Steps {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (z ^ (z >> 31)) % n.max(1)
    }
}

// History 8 over history 4: a declared loss, then park and wake cycles, judged on every seed.
// Setup: one cell, one node; the seed draws every choice below.
// Actions and assertions:
// 1. Create D, write a kept row, checkpoint, then write one to three rows the writer serves from its unended tail.
// 2. Stop two of its keepers and declare D lost: its successor S is born parked on the loss's frontier.
// 3. Run two to five seeded steps over S and D: wake S by a write, park S once awake, or settle the served log.
//    The step order decides whether the first settlement comes before, between or after the cycles (09 G9 (b)).
// 4. After every step the incident feed is judged midway by `storage_law::revocations`: no incident for a claim the
//    loss kept, none below what was served, never a second for the loss (09 G9 (a)).
// 5. At the end, two more settlements, and the feed is judged complete: exactly one incident, for the served
//    claim above the frontier.
// Must NOT happen: zero incidents once D's end is read; two incidents for the one loss; an incident below the served
// claim.
#[tokio::test(flavor = "multi_thread")]
async fn a_loss_then_park_and_wake_cycles_raise_one_incident_on_every_seed() {
    for seed in cell_seeds() {
        let mut steps = Steps(seed);
        let cell = Cell::new();
        let node = cell.start_node().await.unwrap();
        let db = cell.create("orders", &node).await.unwrap();
        node.put_recorded(db, &[(1, "kept")]).await.unwrap();
        node.checkpoint(db).await.unwrap();
        let mut lost_at = 0;
        for key in 0..1 + steps.below(3) {
            let id = 2 + i64::try_from(key).unwrap_or(0);
            (lost_at, _) = node.put_recorded(db, &[(id, "lost")]).await.unwrap();
        }
        let (_, evidence) = lose_quorum(&cell, db);
        let LifecycleOutcome::Lost { successor, end_position: frontier, .. } =
            node.declare_lost(db, "orders", Db(uuid::Uuid::new_v4()), evidence).await.unwrap()
        else {
            panic!("seed {seed}: the declaration made no successor")
        };
        let served = [storage_law::ServedTailObservation { db: db.0.as_u128(), served_through: lost_at, frontier: Some(frontier) }];
        let judge = |phase: &str, feed: &[storage_law::RaisedIncident], complete: bool| {
            if let Err(violation) = storage_law::revocations(&served, feed, complete) {
                panic!("seed {seed} [{phase}]: {violation} (replay: RTDB_CELL_SWEEP_SEED={seed})");
            }
        };
        let (mut written, mut awake) = (10, false);
        for step in 0..2 + steps.below(4) {
            match steps.below(3) {
                0 => {
                    written += 1;
                    node.put(successor, &[(written, "after the loss")]).await.unwrap();
                    awake = true;
                    judge(&format!("step {step}: wake and write"), &incident_feed(&node, db).await, false);
                }
                1 if awake => {
                    node.park(successor).await.unwrap();
                    awake = false;
                    judge(&format!("step {step}: park"), &incident_feed(&node, db).await, false);
                }
                _ => {
                    judge(&format!("step {step}: settlement"), &incident_feed(&node, db).await, false);
                }
            }
        }
        for read in 0..2 {
            judge(&format!("final settlement {read}"), &incident_feed(&node, db).await, true);
        }
        node.kill().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_uncheckpointed_fork_loss_keeps_the_selected_parent_prefix_on_wake() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    let (position, time) = node.put_recorded(parent, &[(1, "kept")]).await.unwrap();
    node.put(parent, &[(2, "outside the fork")]).await.unwrap();
    let (child, _) = node.fork(parent, "child", Some(position)).await.unwrap();
    node.put(child, &[(3, "lost")]).await.unwrap();
    let (_, evidence) = lose_quorum(&cell, child);
    let outcome = node.declare_lost(child, "child", Db(uuid::Uuid::new_v4()), evidence).await.unwrap();
    let LifecycleOutcome::Lost { successor, .. } = outcome else { panic!("expected a successor") };
    assert_eq!(node.session(successor).await.unwrap().docs(None).await.unwrap(), docs(&[(1, "kept")]));
    node.put(successor, &[(4, "new")]).await.unwrap();
    assert_eq!(node.session(successor).await.unwrap().docs(None).await.unwrap(), docs(&[(1, "kept"), (4, "new")]));
    let scope = node.serving_scope(successor).await.unwrap().r#ref;
    let observed = node.scoped_head_evidence(successor, scope.writer_epoch).await.unwrap();
    let rtdb_cell::head_evidence::ConfirmedKind::Awake {
        restorable_floor: rtdb_cell::floor_evidence::FloorEvidence::Fork(birth), ..
    } = observed.kind else { panic!("expected the signed loss birth") };
    let fork = forked_birth(&birth);
    let rtdb_history::lineage::ForkOrigin::SucceedsLoss {
        lost, start: rtdb_history::lineage::LossStart::At(point),
    } = fork.origin() else { panic!("expected loss origin") };
    assert_eq!(lost.0, child.0.into_bytes());
    assert_eq!((point.cut.basis.position(), point.time_micros()), (position, Some(time)));
    node.kill().await;
}

// Bijection's open_cap: a hosted replacement after a declared loss reads exactly the surviving cut, with evidence, before
// it lets anything be written above it.
#[tokio::test(flavor = "multi_thread")]
async fn a_loss_successor_opens_at_the_surviving_cut_with_evidence() {
    use rtdb_adapter_api::evidence::certificate::verify_birth_cut;
    use rtdb_adapter_services::protocol::{fields, pages};
    use rtdb_adapter_feeds::feeds::{AdapterReadEvidence, CutCommit};
    use rtdb_writer::cut_evidence::INHERITED_THROUGH;

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let lost = cell.create("orders", &node).await.unwrap();
    node.put(lost, &[(1, "durable")]).await.unwrap();
    node.put(lost, &[(1, "durable again")]).await.unwrap();
    node.checkpoint(lost).await.unwrap();
    node.put(lost, &[(2, "lost")]).await.unwrap();
    let (_, evidence) = lose_quorum(&cell, lost);
    let LifecycleOutcome::Lost { successor, end_position: surviving, .. } = node.declare_lost(lost, "orders", Db(uuid::Uuid::new_v4()), evidence).await.unwrap()
        else { panic!("the declaration makes a successor") };
    let time = node.seats().cut_time(lost, rtdb_storage_encoding::coord::Version(surviving)).await.unwrap();

    node.session(successor).await.unwrap();
    let scope = node.serving_scope(successor).await.unwrap().r#ref;
    for written in [false, true] {
        if written { node.put(successor, &[(3, "after the loss")]).await.unwrap(); }
        let read = node.adapter_read_at(successor, scope.writer_epoch, surviving, AdapterReadEvidence::Exact).await.unwrap();
        let cut = pages::timed_cut_to_wire(rtdb_storage_encoding::coord::DatabaseId::from(successor.0), read.cut).unwrap();
        assert_eq!((cut.position, cut.time_micros), (Some(surviving), time));
        let Some(CutCommit::Birth(birth)) = &read.commit else { panic!("no frame of this log is at the cut: {:?}", read.commit) };
        let evidence = pages::birth_cut_evidence(birth).unwrap();
        fields::read_provenance(&cut, Some(&evidence), true).unwrap();
        let opened = verify_birth_cut(&evidence, &cut, successor.0.into_bytes()).unwrap();
        assert_eq!(opened.succeeds_loss().unwrap().0, lost.0.into_bytes());
        assert!(opened.root.is_some());
    }
    // A feed that starts at the beginning reads inherited pages, then the successor's own.
    let database = node.attached(successor).unwrap();
    let adapter = database.serving().placed();
    let opening = adapter.adapter_cut_opening(1).await.unwrap();
    assert!(matches!(opening, Some(rtdb_writer::cut_evidence::CutOpening::Inherited { through, .. }) if through.0 == surviving));
    assert!(matches!(adapter.adapter_cut_opening(surviving).await.unwrap(), Some(rtdb_writer::cut_evidence::CutOpening::Birth(_))));
    let head = adapter.admitted_feed_head().await.unwrap();
    let end = |after, within| rtdb_database::serving::HostedDatabase::inherited_page_end(&head, after, within);
    assert_eq!((end(1, false), end(surviving, true), end(surviving, false)), (Some(surviving), Some(surviving), None),
        "a page with evidence stops at the birth cut and the next one starts past it");
    let own = node.adapter_read_at_head(successor, scope.writer_epoch).await.unwrap();
    assert!(matches!(adapter.adapter_cut_opening(own).await.unwrap(), Some(rtdb_writer::cut_evidence::CutOpening::Frame(_))));

    let below = node.adapter_read_at(successor, scope.writer_epoch, surviving - 1, AdapterReadEvidence::Exact).await.map(|_| ()).unwrap_err();
    // The loss begins the successor's retained history at the cut, so a read below it is retired before evidence is asked.
    assert!(below.code.name == rtdb_value::error::CUT_RETIRED || below.context.get(INHERITED_THROUGH).is_some(), "{below:?}");
    node.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_loss_successor_rewinds_to_its_reported_basis_after_writes() {
    rewind_loss_floor(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_moved_loss_successor_rewinds_to_its_reported_inherited_floor() {
    rewind_loss_floor(true).await;
}

async fn rewind_loss_floor(move_pools: bool) {
    use rtdb_cell::head_evidence::ConfirmedKind;
    use rtdb_cell::floor_evidence::FloorEvidence;
    use rtdb_storage_encoding::coord::TerminalCut;
    use rtdb_history::lineage::restore::RestoreCutProof;

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let lost = cell.create("orders", &node).await.unwrap();
    node.put(lost, &[(1, "durable")]).await.unwrap();
    node.checkpoint(lost).await.unwrap();
    node.put(lost, &[(2, "lost")]).await.unwrap();
    let (_, evidence) = lose_quorum(&cell, lost);
    let LifecycleOutcome::Lost { successor, end_position: surviving_pos, .. } = node.declare_lost(lost, "orders", Db(uuid::Uuid::new_v4()), evidence).await.unwrap()
        else { panic!("the declaration makes a successor"); };
    let surviving_time = node.seats().cut_time(lost, rtdb_storage_encoding::coord::Version(surviving_pos)).await.unwrap();
    node.put(successor, &[(1, "changed by successor"), (3, "inserted by successor")]).await.unwrap();
    let destination = if move_pools {
        let destination = cell.start_node_in(OTHER_POOL).await.unwrap();
        cell.move_to(successor, "orders", &destination).await.unwrap();
        // The log of the lost database stays in its own pool, so the destination answers from the birth alone.
        assert_eq!(observed(&destination, lost).await.log, LogPlace::Absent);
        Some(destination)
    } else { None };
    let serving = destination.as_ref().unwrap_or(&node);
    let scope = serving.serving_scope(successor).await.unwrap().r#ref;
    let observed = serving.scoped_head_evidence(successor, scope.writer_epoch).await.unwrap();
    let birth = match observed.kind {
        ConfirmedKind::Awake { restorable_floor: FloorEvidence::Fork(birth), .. } if !move_pools => birth,
        ConfirmedKind::Parked { restorable_floor: FloorEvidence::Fork(birth), .. } if move_pools => birth,
        _ => panic!("Heads reports the signed loss birth"),
    };
    let fork = forked_birth(&birth);
    let rtdb_history::lineage::ForkOrigin::SucceedsLoss { lost: predecessor, start: rtdb_history::lineage::LossStart::At(point) } = fork.origin()
        else { panic!("expected SucceedsLoss birth") };
    assert_eq!(predecessor.0, lost.0.into_bytes());
    let to = TerminalCut { position: point.cut.basis.version.0, time_micros: point.time_micros() };
    assert_eq!(to, TerminalCut { position: surviving_pos, time_micros: surviving_time });
    let below = TerminalCut { position: surviving_pos - 1, time_micros: None };
    let error = serving.restore(successor, below.position, None).await.unwrap_err();
    assert_eq!(error.code.name, rtdb_value::error::CUT_RETIRED);
    let receipt = serving.restore(successor, to.position, None).await.unwrap().unwrap();
    let restored = receipt.restored.unwrap();
    assert_eq!(restored.mark.cap, rtdb_storage_encoding::coord::Version(surviving_pos));
    assert_eq!(restored.proof, RestoreCutProof::DeclaredLoss);
    assert_eq!(serving.session(successor).await.unwrap().docs(None).await.unwrap(), docs(&[(1, "durable")]));
    if let Some(destination) = destination { destination.kill().await; }
    node.kill().await;
}

// A declared loss's objects, collected by reachability once its successor no longer reads them.
// Setup: one cell, one node whose writer jobs run every 200 ms.
// Actions and assertions:
// 1. Create D, write each id twice and checkpoint it, so a root holds D's own files; write again; stop two of its
//    keepers and declare D lost: D's standing is `Ended(Lost)`, and D′ succeeds it.
// 2. No Dispose marker is armed for D, and firing every Dispose timer settles none of D's.
// 3. The release of D's roots, witnessed by the log's proof of the loss, waits for D′ to register a root of its own; D′ rewrites
//    every id each round until its compaction leaves none of D's files in its roots.
// 4. Collection passes over D′ and D then leave none of D's published files and no root object of D.
// 5. The stopped keepers come back with their copies. The passes after it record what the loss lost and dispose of D's log. The
//    record stays.
// Must NOT happen: D disposed through a Dispose timer; a file D′ still reads deleted; D's prefix swept while D′ reads it;
// the lost log disposed of before the lost cut is recorded.
#[tokio::test(flavor = "multi_thread")]
async fn a_declared_loss_arms_no_disposal_and_its_objects_go_once_the_successor_rewrites_them() {
    let cell = Cell::new();
    let node = cell.start_node_with(NodeOptions { job_every: Some(Duration::from_millis(200)), ..NodeOptions::default() }).await.unwrap();
    let db = cell.create("orders", &node).await.unwrap();
    for value in ["first", "second"] {
        let rows: Vec<_> = (0..8).map(|id| (id, value)).collect();
        node.put(db, &rows).await.unwrap();
    }
    node.checkpoint(db).await.unwrap();
    let files = uploads(&cell).await;
    assert!(!files.is_empty(), "D's checkpoint published files before D′ existed");
    let roots = rtdb_fold_persisted::durable_roots::roots_prefix_key(db.0).unwrap();
    assert!(!cell.objects().list(Some(&roots)).await.unwrap().is_empty(), "D has checkpoint roots");
    node.put(db, &[(8, "acknowledged, then lost")]).await.unwrap();
    let (stopped, evidence) = lose_quorum(&cell, db);
    let successor = match node.declare_lost(db, "orders", Db(uuid::Uuid::new_v4()), evidence).await.unwrap() {
        LifecycleOutcome::Lost { successor, .. } => successor,
        other => panic!("the declaration answered {other:?}"),
    };
    let lost = continued_loss(&node, db, successor).await;
    let decision = observed(&node, db).await.standing;
    assert!(matches!(decision, Standing::Ended(TerminalDecision::Lost { successor: named, .. }) if named == successor.0), "D's End names D′");

    let records = node.registers().control_records();
    let report = records.due_reports().read(&records.due_report_key(&node.pool(), db).unwrap()).await.unwrap();
    assert!(
        report.as_ref().is_none_or(|r| !r.value.set.entries.iter().any(|p| matches!(p, DuePurpose::Dispose { .. }))),
        "nothing armed D's disposal: {report:?}"
    );
    assert!(!node.dispose_due().await.unwrap().contains(&db), "no Dispose timer of D settles");

    let session = session_after_handoff(&node, successor).await;
    assert_eq!(session.docs(None).await.unwrap().len(), 8, "D′ initially reads D's inherited rows");
    // Let the successor retire its inherited cuts during this case after it rewrites them.
    let seat = node.seats().held(successor).expect("the successor is serving");
    seat.maintenance().set_history_window(Duration::from_millis(1)).await.unwrap();
    drop(session);

    let erasure = node.collection().erasure_for(&node.storage().domain_floor());
    let collector = node.collection().reclamation(&erasure, node.log().log.clone());
    let mut collected = false;
    let mut last_release = String::new();
    for round in 0..60 {
        let session = session_after_handoff(&node, successor).await;
        let value = if round % 2 == 0 { "rewritten" } else { "again" };
        let rows: Vec<_> = (0..8).map(|id| (id, value)).collect();
        node.put(successor, &rows).await.unwrap();
        drop(session);
        node.checkpoint(successor).await.unwrap();
        let release = collector.release_lost(lost).await;
        match &release {
            Ok(_) | Err(LossReleaseRefusal::Await(AwaitReason::SuccessorUnrooted { .. } | AwaitReason::UncertifiedCoverage)) => {}
            Err(error) => panic!("the release failed: {error:?}"),
        }
        last_release = format!("{release:?}");
        collector.collect_db(successor.0).await.unwrap();
        collector.collect_db(db.0).await.unwrap();
        if uploads(&cell).await.is_disjoint(&files) && cell.objects().list(Some(&roots)).await.unwrap().is_empty() {
            collected = true;
            break;
        }
        assert_eq!(session_after_handoff(&node, successor).await.docs(None).await.unwrap().len(), 8, "D′ reads every id in round {round}");
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    assert!(collected, "once D′ no longer reads them, D's objects are collected. Last release: {last_release}. {}. {}",
        storage_disposal_state(&cell, &node, db).await, storage_disposal_state(&cell, &node, successor).await);
    assert_eq!(session_after_handoff(&node, successor).await.docs(None).await.unwrap().len(), 8, "D′ reads every id it rewrote");

    for keeper in &stopped { cell.logs().restart(*keeper); }
    let units = node.storage().store();
    let records = CollectionRecords::new(units.as_ref());
    for _ in 0..60 {
        collector.collect_db(db.0).await.unwrap();
        if records.log_retirement(db.0).await.unwrap().is_gone() { break; }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    assert!(records.log_retirement(db.0).await.unwrap().is_gone(), "the recorded cut lets a pass dispose of the log");
    let cut = records.lost_cut(db.0).await.unwrap().expect("the cut is recorded before the log goes, and stays");
    assert_eq!((cut.successor, cut.end_at), (successor.0, lost.end().0));
    assert!(cut.pins_lost.pin_ids.is_empty() && cut.pins_lost.complete, "nobody placed a pin on D: {:?}", cut.pins_lost);
    node.kill().await;
}

// Erase.
// Setup: one cell, one node.
// Actions and assertions:
// 1. Create P, write (1,"personal"),(2,"kept"); take cut `written`; fork child C at the head (`Fork { parent: c_P }`). Copy every sealed unit from S3 to a backup store.
// 2. `erase(P, [1])`; take cut `erased`; run the erasure job: its ledger reaches P and C, punctures > 0 leaves, and
//    its audit finds no erased version.
// 3. P and C read `{2:"kept"}` at `written`, at `erased` and at the head.
// 4. Every backup copy whose leaf was punctured refuses `rtdb/unit-unreadable`; at least one does.
// Must NOT happen: row 1 readable at any cut in P or C.
#[tokio::test(flavor = "multi_thread")]
async fn an_erased_entity_reads_absent_at_every_cut_in_the_issuer_and_a_fork_child_and_its_key_bytes_are_gone() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    let session = node.session(parent).await.unwrap();
    node.put(parent, &[(1, "personal"), (2, "kept")]).await.unwrap();
    let written = cut().await;
    let (child, _) = node.fork(parent, "child", None).await.unwrap();

    let (backup, units) = cell.backup_units().await;

    node.erase(parent, &[1]).await.unwrap();
    let erased = cut().await;
    drop(session);

    let outcomes = Collector::over(&node.collection().erasure_for(&node.storage().domain_floor()), node.log().log.clone()).run_erasures(parent.0).await.unwrap();
    let outcome = outcomes.values().next().expect("the erase has a ledger entry");
    assert!(outcome.reached.contains(&parent.0) && outcome.reached.contains(&child.0), "{outcome:?}");
    assert!(outcome.punctured > 0, "{outcome:?}");
    assert!(outcome.audit.as_ref().is_some_and(|audit| audit.passed()), "the audit finds no erased version: {outcome:?}");

    let issuer = session_after_handoff(&node, parent).await;
    let forked = node.session(child).await.unwrap();
    for at in [Some(written), Some(erased), None] {
        assert_eq!(issuer.docs(at).await.unwrap(), docs(&[(2, "kept")]), "the issuer as of {at:?}");
        assert_eq!(forked.docs(at).await.unwrap(), docs(&[(2, "kept")]), "the fork child as of {at:?}");
    }

    let (opened, _) = backup.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &rtdb_unit_contract::StorageRoot::root()).unwrap();
    let (copies, _) = rtdb_unit_store::unit_store::UnitStore::open_provider(&std::env::temp_dir(), opened, Arc::clone(node.keyrings()), rtdb_unit_store::unit_store::PlaintextTier::Off).unwrap();
    let mut unreadable = 0;
    for key in &units {
        if let Err(error) = copies.read_object(key, ObjectRead::Whole).await {
            assert_eq!(rtdb_value::error::Anomaly::from(error).code.name, "rtdb/unit-unreadable");
            unreadable += 1;
        }
    }
    assert!(unreadable > 0, "a copy taken before the erase no longer opens once its leaf is punctured");
    node.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn after_search_a_fork_and_an_erase_a_refused_loss_reclaims_its_successors_data() {
    let cell = Cell::new();
    let node = cell.start_node_with(NodeOptions { job_every: Some(Duration::from_millis(200)), ..NodeOptions::default() }).await.unwrap();
    let parent = cell.create("zebranameparent", &node).await.unwrap();
    node.declare_search(parent, "docs_v").await.unwrap();
    // Each id is written twice, so compaction leaves a historical trie, which a search file covers at any size.
    for value in ["zebracorn first", "zebracorn second"] {
        for id in 0..8 {
            node.put(parent, &[(id, value)]).await.unwrap();
        }
    }
    node.checkpoint(parent).await.unwrap();
    let session = node.session(parent).await.unwrap();
    node.put(parent, &[(8, "zebracorn woken")]).await.unwrap();
    let mut searched = false;
    for _ in 0..300 {
        if node.search_files(parent, "docs_v").await.unwrap() > 0 { searched = true; break; }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(searched, "the writer's jobs build a search file within 30s");
    let (child, _) = node.fork(parent, "zebranamechild", None).await.unwrap();
    node.erase(parent, &[1]).await.unwrap();
    let outcomes = Collector::over(&node.collection().erasure_for(&node.storage().domain_floor()), node.log().log.clone()).run_erasures(parent.0).await.unwrap();
    let outcome = outcomes.values().next().expect("the erase has a ledger entry");
    assert!(outcome.reached.contains(&child.0) && outcome.punctured > 0, "{outcome:?}");

    node.put(parent, &[(9, "zebracorn awake")]).await.unwrap();
    node.seats().held(parent).expect("the healthy parent is held").maintenance().retained_root(None).await.unwrap();
    let evidence = LossEvidence {
        keepers: cell.logs().holders(parent.0).into_iter().take(2).map(|keeper| keeper.0).collect(),
        terminated: vec!["i-zebrainstance-a".into(), "i-zebrainstance-b".into()],
        statement: "zebrastatement: both instances terminated by the operator".into(),
        confirmed: true,
    };
    let successor = Db(uuid::Uuid::new_v4());
    let refused = node.declare_lost(parent, "zebranameparent", successor, evidence).await.unwrap_err();
    assert_eq!(refused.code, rtdb_cell_registers::errors::LOSS_REFUTED, "every keeper of a healthy database answers the fence");
    drop(session);
    wait_for_storage_disposal(&cell, &node, &[successor]).await;
    assert!(node.registers().control_records().dropped(&node.pool(), successor).await.unwrap().is_some(),
        "the drop evidence remains available during the lifecycle retry window");
    let _ = node.fire_due(|p| matches!(p, DuePurpose::ForkEdge { .. })).await.unwrap();

    let id = [successor.0.to_string(), successor.0.simple().to_string()];
    let names = |text: &str| id.iter().any(|form| text.contains(form.as_str()));
    let mut left: Vec<String> = Vec::new();
    // The records below outlive D′ for good, so each holds ids, cuts, positions and digests only: no database name,
    // no operator label, no request payload.
    let contains = |haystack: &[u8], needle: &[u8]| !needle.is_empty() && haystack.windows(needle.len()).any(|window| window == needle);
    let payload = |bytes: &[u8]| [&b"zebraname"[..], b"zebrainstance", b"zebrastatement"].iter().any(|text| contains(bytes, text));
    let ended = observed(&node, successor).await;
    assert!(matches!(ended.standing, Standing::Ended(TerminalDecision::Dropped { .. })), "D′ ends by its drop, unlost, with no successor");
    let standing = serde_json::to_vec(&ended.record.value).unwrap();
    assert!(!payload(&standing), "the standing of D′ holds a name or a label");
    // Storage disposal keeps its completion receipts. The separate register disposal waits for the retry window.
    let simple = successor.0.simple();
    let receipts = [
        CollectionKey::ClaimsClosed { database: successor.0 }.encode().unwrap(),
        CollectionKey::ErasesClosed { database: successor.0 }.encode().unwrap(),
        CollectionKey::DisposalReady { database: successor.0 }.encode().unwrap(),
        CollectionKey::DisposalSettled { database: successor.0 }.encode().unwrap(),
    ];
    let keys_destroyed = |path: &str| path.ends_with(&format!("/keys/e2e/lineage/{simple}/destroyed.obj"));
    let raw: Arc<UnitStore> = cell.objects();
    for object in raw.list(None).await.unwrap() {
        let key = object.key.to_string();
        if names(&key) && !receipts.contains(&object.key) && !permanent_lineage(&key, successor) {
            left.push(format!("object {key}"));
        }
    }
    let mut pending = vec![cell.key_files().to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() { pending.push(path); continue; }
            let bytes = std::fs::read(&path).unwrap();
            let named = names(&path.to_string_lossy()) || contains(&bytes, successor.0.as_bytes()) || id.iter().any(|form| contains(&bytes, form.as_bytes()));
            if keys_destroyed(&path.to_string_lossy()) {
                assert!(!payload(&bytes), "{} holds a name or a label", path.display());
            } else if named {
                left.push(format!("key file {}", path.display()));
            }
        }
    }
    assert!(left.is_empty(), "D′ left storage objects or keys behind: {left:#?}");

    // Written out here rather than taken from the store's own key families, so a family the store wrongly passes
    // through fails this test.
    let passthrough = |key: &str| {
        ["~rtdb-v1/", "lineage/", "family/", "collection/"].iter().any(|prefix| key.starts_with(prefix))
            || key.strip_prefix("db/").and_then(|rest| rest.split_once('/')).is_some_and(|(_, rest)| rest.starts_with("roots/"))
            || key.strip_prefix("data/e2e/adapter-seals/")
                .and_then(|rest| rest.split_once('/'))
                .is_some_and(|(db, file)| uuid::Uuid::parse_str(db).is_ok() && file == "manifest")
    };
    // A secret at rest is wrapped by the key service: a key-named or `~rtdb-v1/` object of exactly an AES-256 key's
    // 32 bytes is one stored raw.
    let raw_secret = |key: &str, bytes: &[u8]| bytes.len() == 32 && (key.contains("key") || key.starts_with("~rtdb-v1/"));
    let mut stray = Vec::new();
    let mut units = 0;
    for object in raw.list(None).await.unwrap() {
        let bytes = match cell.stored_object(&object.key).await {
            Ok(bytes) => bytes,
            Err(rtdb_unit_contract::error::Error::MissingObject(_)) => continue,
            Err(error) => panic!("{} could not be read from the provider: {error}", object.key),
        };
        assert!(!contains(&bytes, b"zebracorn"), "{} holds a written value in plaintext", object.key);
        assert!(!raw_secret(object.key.as_str(), &bytes), "{} holds a raw secret", object.key);
        let sealed = rtdb_keys::unit::stored_length(&object.key, &bytes).is_ok_and(|length| length == bytes.len() as u64)
            && rtdb_keys::unit::UnitHeader::parse(&object.key, &bytes).is_ok();
        if sealed {
            units += 1;
        } else if !passthrough(object.key.as_str()) {
            stray.push(object.key.to_string());
        }
    }
    assert!(units > 0, "the store holds sealed units");
    assert!(stray.is_empty(), "objects neither sealed nor in a passthrough family: {stray:#?}");
    assert_eq!(node.incidents.count(rtdb_reclaim::physical::UNSEALED_TOTAL), 0, "no erase or audit reached an unsealed object");
    node.kill().await;
}

// ---------------------------------------------------------------------------------------------------------------------
// M4 plan: scenarios not yet written. Each body is `todo!()` until the hooks in the end-to-end harness's M4 plan exist.
// ---------------------------------------------------------------------------------------------------------------------

/// A birth that has not bound its database yet can still finish, so a wake of it is told to ask again and not that it is gone.
#[tokio::test(flavor = "multi_thread")]
async fn a_wake_of_a_database_whose_birth_is_under_way_asks_again() {
    use rtdb_cell_registers::records::NamedRecord;

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let db = Db(uuid::Uuid::new_v4());
    assert_eq!(node.wake(db).await.unwrap(), Verdict::Gone, "nobody created it");
    let statement = rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap();
    let birth = NamedRecord { name: None, ..NamedRecord::new("unused", statement) };
    let at = rtdb_cell_registers::records::Cell::new(support::CELL);
    node.registers().control_records().create_named(&at, db, &birth).await.unwrap();
    assert_eq!(node.wake(db).await.unwrap_err().code, rtdb_cell_registers::errors::DATABASE_UNDER_WAY);
    node.kill().await;
}

// A pool move parks the database, hands its log to the pool of the destination and publishes the route. The destination wakes it
// in a later tenure, and the old placement redirects.
#[tokio::test(flavor = "multi_thread")]
async fn a_pool_move_rehomes_one_log_and_its_standing() {
    let cell = Cell::new();
    let first = cell.start_node().await.unwrap();
    let second = cell.start_node_in(OTHER_POOL).await.unwrap();
    let db = cell.create("orders", &first).await.unwrap();
    first.put(db, &[(1, "moved")]).await.unwrap();
    let served = observed(&first, db).await;
    assert_eq!(served.writer().map(|seat| seat.key), Some(first.writer_key()));

    let route = cell.move_to(db, "orders", &second).await.unwrap();
    let adopted = observed(&second, db).await;
    assert!(adopted.is_parked());
    assert!(adopted.version() > served.version());
    assert!(observed(&first, db).await.left(), "one pool has the log");
    assert_eq!(route.pool, second.pool());

    let session = second.session(db).await.unwrap();
    let serving = observed(&second, db).await;
    assert_eq!(serving.writer().map(|seat| seat.key), Some(second.writer_key()));
    assert!(serving.writer_epoch() > served.writer_epoch(), "the destination wakes it in a later tenure");
    assert_eq!(session.docs(None).await.unwrap(), docs(&[(1, "moved")]));
    second.put(db, &[(2, "after the move")]).await.unwrap();
    assert_eq!(session.docs(None).await.unwrap(), docs(&[(1, "moved"), (2, "after the move")]));

    let departed = first.wake(db).await.unwrap();
    assert!(
        matches!(&departed, Verdict::Moved { pool, route_generation }
            if pool.as_str() == OTHER_POOL && *route_generation == route.generation),
        "the old pool answers Moved with the route's pool and generation: {departed:?}",
    );
    assert!(matches!(first.wake(Db(uuid::Uuid::new_v4())).await.unwrap(), Verdict::Gone));
    let written = observed(&second, db).await.version();
    assert_eq!(cell.move_to(db, "orders", &second).await.unwrap().generation, route.generation);
    assert_eq!(observed(&second, db).await.version(), written, "repeating the placement changes nothing");
    second.collect(db).await.unwrap();
    first.kill().await;
    second.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pool_move_creates_the_destination_with_the_committed_floor() {
    use rtdb_cell::head_evidence::ConfirmedKind;
    use rtdb_cell::floor_evidence::FloorEvidence;
    use rtdb_cell_registers::records::{Recorded, RecordedFloor, RetentionEdit};
    use rtdb_fold_contract::restorable_floor::RestorableFloor;

    let cell = Cell::new();
    let first = cell.start_node().await.unwrap();
    let second = cell.start_node_in(OTHER_POOL).await.unwrap();
    let db = cell.create("orders", &first).await.unwrap();
    let (position, time) = first.put_recorded(db, &[(1, "kept")]).await.unwrap();
    first.put(db, &[(2, "later")]).await.unwrap();
    first.park(db).await.unwrap();
    let floor = RestorableFloor { position, time_micros: Some(time) };
    let parked = observed(&first, db).await;
    let raise = RetentionEdit::Raise {
        floor: RecordedFloor { position, time_micros: Some(time), frame: Some(position) },
        image_through: Some(parked_through(&first, db).await),
    };
    let raised = first.registers().control_records().retain(first.acts().cell(), &parked.record, raise).await.unwrap();
    assert!(matches!(raised, Recorded::Written(rtdb_store::register::CasOutcome::Applied(_))));
    let raised = observed(&first, db).await;

    cell.move_to(db, "orders", &second).await.unwrap();
    let adopted = observed(&second, db).await;
    assert!(adopted.is_parked() && adopted.version() > raised.version());
    assert_eq!(adopted.record.value.retained(), raised.record.value.retained());
    let evidence = second.head_evidence(db).await.unwrap();
    let ConfirmedKind::Parked { restorable_floor: FloorEvidence::Exact { floor: reported, at, packet }, .. } = evidence.kind
        else { panic!("Heads reports the raised floor"); };
    assert_eq!(reported, floor);
    assert_eq!(at, Lsn(position));
    assert_eq!(packet.frame(at).unwrap().cut.version(), rtdb_storage_encoding::coord::Version(position));
    first.kill().await;
    second.kill().await;
}

// Planned handoff.
// Setup: one cell, nodes A and B, both live.
// Actions and assertions:
// 1. A creates D, writes (1,"handed off"): A has the seat.
// 2. Hand D from A to B. B takes the log over and then the seat, in a later tenure. A acknowledges no write after that.
// 3. A redirects: a session or write sent to A for D is redirected to B (not served, not refused as unavailable).
// 4. B reads `{1:"handed off"}`; a write through the redirected client lands on B, and no write changes who has the seat.
// Must NOT happen: two writers acknowledging writes at once; a member-record timeout being needed (no MEMBER_TTL wait).
#[tokio::test(flavor = "multi_thread")]
async fn a_planned_handoff_seats_the_successor_in_a_later_tenure_while_the_old_node_redirects() {
    let cell = Cell::new();
    let first = cell.start_node().await.unwrap();
    let second = cell.start_node().await.unwrap();
    let db = cell.create("orders", &first).await.unwrap();
    first.put(db, &[(1, "handed off")]).await.unwrap();
    let served = observed(&first, db).await;
    assert_eq!(served.writer().map(|seat| seat.key), Some(first.writer_key()));

    let started = std::time::Instant::now();
    let mut phases = Vec::new();
    first.agent().mover().move_to(rtdb_storage_encoding::coord::DatabaseId::from(db.0), &second.identity().node().to_string()).await.unwrap();
    phases.push(("handoff", started.elapsed()));
    let claimed = observed(&second, db).await;
    assert_eq!(claimed.writer().map(|seat| seat.key), Some(second.writer_key()));
    assert!(claimed.writer_epoch() > served.writer_epoch());

    phases.push(("standing checks", started.elapsed()));
    let redirected = first.wake(db).await.unwrap();
    phases.push(("redirect", started.elapsed()));
    assert!(
        matches!(&redirected, Verdict::Redirect { to: Some(node) } if node.node == second.identity().node().to_string()),
        "the old writer redirects to the new one: {redirected:?}",
    );
    assert!(first.put(db, &[(9, "late")]).await.is_err(), "the old writer acknowledges nothing after the fence");
    phases.push(("late put refused", started.elapsed()));
    second.put(db, &[(2, "after the handoff")]).await.unwrap();
    phases.push(("put on the successor", started.elapsed()));
    let session = second.session(db).await.unwrap();
    phases.push(("session", started.elapsed()));
    assert_eq!(session.docs(None).await.unwrap(), docs(&[(1, "handed off"), (2, "after the handoff")]));
    phases.push(("read", started.elapsed()));
    let serving = observed(&second, db).await;
    assert_eq!(serving.writer(), claimed.writer(), "writes preserve the seat");
    assert!(started.elapsed() < MEMBER_TTL, "no member-record timeout was needed: {phases:?}");
    first.kill().await;
    second.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_drain_gives_what_a_full_or_a_dead_node_does_not_take_to_the_next_one() {
    use rtdb_cell::agent::admission::AdmissionOptions;

    for dead in [false, true] {
        let cell = Cell::new();
        let source = cell.start_node().await.unwrap();
        let mut databases = Vec::new();
        for n in 0..6 {
            let db = cell.create(&format!("orders{n}"), &source).await.unwrap();
            source.put(db, &[(1, "before the drain")]).await.unwrap();
            databases.push(db);
        }
        let full = NodeOptions { admission: AdmissionOptions { max_open: 0, ..AdmissionOptions::default() }, ..NodeOptions::default() };
        let useless = cell.start_node_with(if dead { NodeOptions::default() } else { full }).await.unwrap();
        let roomy = cell.start_node().await.unwrap();
        // The source learns of both, and then one of them dies with its member record still live.
        tokio::time::sleep(MEMBER_TTL).await;
        let useless = if dead { useless.kill().await; None } else { Some(useless) };

        source.agent().mover().drain().await;

        for db in databases {
            assert_eq!(writer_of(&roomy, db).await, roomy.writer_key(), "dead: {dead}");
            assert_eq!(roomy.session(db).await.unwrap().docs(None).await.unwrap(), docs(&[(1, "before the drain")]));
        }
        source.kill().await;
        if let Some(useless) = useless { useless.kill().await; }
        roomy.kill().await;
    }
}

/// The first target of some databases lets them wait in its queue for longer than a whole move has.
#[tokio::test(flavor = "multi_thread")]
async fn a_drain_leaves_time_for_the_next_node_when_the_first_one_does_not_answer() {
    use rtdb_cell::agent::admission::AdmissionOptions;

    let cell = Cell::new();
    let source = cell.start_node().await.unwrap();
    let mut databases = Vec::new();
    for n in 0..6 {
        let db = cell.create(&format!("orders{n}"), &source).await.unwrap();
        source.put(db, &[(1, "before the drain")]).await.unwrap();
        databases.push(db);
    }
    // It admits one database and then no other.
    let queues = AdmissionOptions { geneses_per_second: 0.0, queue_within: Duration::from_secs(120), ..AdmissionOptions::default() };
    let silent = cell.start_node_with(NodeOptions { admission: queues, ..NodeOptions::default() }).await.unwrap();
    let roomy = cell.start_node().await.unwrap();
    tokio::time::sleep(MEMBER_TTL).await;

    source.agent().mover().drain().await;

    let mut elsewhere = 0;
    for db in databases {
        let writer = writer_of(&roomy, db).await;
        assert_ne!(writer, source.writer_key(), "some node took it");
        elsewhere += usize::from(writer == silent.writer_key());
    }
    assert!(elsewhere <= 1);
    source.kill().await;
    silent.kill().await;
    roomy.kill().await;
}

/// (Unrun.)
#[tokio::test(flavor = "multi_thread")]
async fn a_move_asked_of_a_node_that_holds_no_writer_is_refused_and_moves_nothing() {
    let cell = Cell::new();
    let holder = cell.start_node().await.unwrap();
    let other = cell.start_node().await.unwrap();
    let db = cell.create("orders", &holder).await.unwrap();
    holder.put(db, &[(1, "stays")]).await.unwrap();
    let before = observed(&holder, db).await.version();

    let moved = other.agent().mover().move_to(rtdb_storage_encoding::coord::DatabaseId::from(db.0), &holder.identity().node().to_string()).await;
    let refused = moved.unwrap_err();
    assert_eq!(refused.code, rtdb_cell_registers::errors::MOVE_TO);
    assert_eq!(refused.effect(), rtdb_value::error::OutcomeEffect::NotApplied);
    assert_eq!(observed(&holder, db).await.version(), before);
    holder.kill().await;
    other.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_explicit_handoff_to_the_source_node_seats_it_in_a_later_tenure() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let db = cell.create("orders", &node).await.unwrap();
    node.put(db, &[(1, "same node")]).await.unwrap();
    let original = observed(&node, db).await;

    node.agent().mover().move_to(rtdb_storage_encoding::coord::DatabaseId::from(db.0), &node.identity().node().to_string()).await.unwrap();
    let successor = observed(&node, db).await;
    assert!(successor.writer_epoch() > original.writer_epoch());
    assert_ne!(successor.log, original.log);
    assert_eq!(successor.writer().map(|seat| seat.key), Some(node.writer_key()));
    node.kill().await;
}

// A node's writer key outlives a tenure (13 C03-1).
// Setup: one cell, one node, the writer tick stalled at an hour.
// Actions and assertions:
// 1. Create D and write on it: the node holds tenure E1's seat.
// 2. Take D's log and its seat under the node's own identity, outside the seat, as a later tenure E2 of the same node. Its
//    writer is dropped.
// 3. Wake D on the node. The held seat is not E2's, so it is released and the wake opens a writer after E2: the answer accepts at
//    the epoch that the standing now records, above E2, over a fresh seat that accepts a write.
// Must NOT happen: an accept that names E2 while it holds E1's seat; the stale seat held on until the next writer tick.
#[tokio::test(flavor = "multi_thread")]
async fn a_wake_never_accepts_over_a_held_seat_of_an_earlier_tenure_of_its_node() {
    use rtdb_cell::agent::residency::WakeKind;
    use rtdb_storage_encoding::coord::DatabaseId;

    let cell = Cell::new();
    let node = cell.start_node_with(NodeOptions { writer_tick: Some(Duration::from_secs(3600)), ..NodeOptions::default() }).await.unwrap();
    let db = cell.create("orders", &node).await.unwrap();
    node.put(db, &[(1, "first tenure")]).await.unwrap();
    let session = node.session(db).await.unwrap();
    assert_eq!(session.docs(None).await.unwrap(), docs(&[(1, "first tenure")]));
    let held = node.seats().held(db).expect("the write seated D");
    let first = observed(&node, db).await;

    // An idle writer appends nothing, so the keepers let another one take the log once `q` has passed.
    tokio::time::sleep(Q + Duration::from_millis(200)).await;
    let later = seat_outside(&node, db, &first).await.unwrap();
    assert!(later > first.writer_epoch());
    assert_eq!(writer_of(&node, db).await, node.writer_key(), "the standing still names this node");

    let (verdict, hold) = node.agent().residency().wake(DatabaseId::from(db.0), WakeKind::Demand).await.unwrap();
    let Verdict::Accept { scope } = verdict else { panic!("the node wins its own database again: {verdict:?}") };
    let seated = observed(&node, db).await;
    assert!(seated.writer_epoch() > later, "the wake opened a later writer");
    assert_eq!(scope.r#ref.writer_epoch, seated.writer_epoch(), "the scope names the tenure of the seat it holds");
    assert!(!Arc::ptr_eq(&held, &node.seats().held(db).expect("the wake seated D")));
    placement_ended(&session, "the same node won the database again in another tenure").await;
    drop((held, hold));
    node.put(db, &[(2, "last tenure")]).await.unwrap();
    assert_eq!(written(&node, db).await, docs(&[(1, "first tenure"), (2, "last tenure")]));
    node.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_delayed_handoff_cannot_seat_over_a_later_revision() {
    let cell = Cell::new();
    let first = cell.start_node().await.unwrap();
    let second = cell.start_node().await.unwrap();
    let db = cell.create("orders", &first).await.unwrap();
    first.put(db, &[(1, "before handoff")]).await.unwrap();
    let budget = &rtdb_cell_membership::dispatch::DispatchBudget::within(&rtdb_effects::system::monotonic(), Duration::from_secs(30));
    let handed = first.acts().move_writer(db, budget).await.unwrap().unwrap();
    let before = observed(&second, db).await;
    assert_eq!(before.version(), handed.version);
    let stamp = rtdb_cell_registers::records::RetentionEdit::Stamp { namespace: [9; 32] };
    second.registers().control_records().retain(second.acts().cell(), &before.record, stamp).await.unwrap();
    let revised = observed(&second, db).await;
    assert!(revised.version() > handed.version);
    assert_eq!(revised.writer_epoch(), before.writer_epoch());

    let error = second.agent().residency().seal_handoff(
        rtdb_storage_encoding::coord::DatabaseId::from(db.0), handed.version, handed.last_writer,
    ).await.err().unwrap();
    assert!(error.has_detail(public::HEAD_MOVED));
    let after = observed(&second, db).await;
    assert_eq!((after.version(), after.writer_epoch()), (revised.version(), revised.writer_epoch()));
    assert!(second.seats().held(db).is_none());
    first.kill().await;
    second.kill().await;
}

/// Takes the log of `db` and then its seat for `node` itself, with no serving region, and drops the writer. `prior` is what the
/// taker read first. Answers the epoch at which it opened.
async fn seat_outside(node: &Node, db: Db, prior: &Observed) -> rtdb_value::error::Result<u64> {
    use rtdb_cell_registers::records::{Opening, Recorded, SeatedWriter};

    let log = &node.log().log;
    let id = rtdb_storage_encoding::coord::DatabaseId::from(db.0);
    let writer = log.open_writer(id).await.map_err(rtdb_log::MutationError::anomaly)?;
    let epoch = writer.generation().epoch();
    let opened_at = log.tip(id).await.map_err(StorageRefusal::anomaly)?;
    let seat = SeatedWriter::new(rtdb_store::register::NodeId::new(node.identity().node().to_string()), node.writer_key(), epoch, opened_at);
    match node.registers().control_records().seat_writer(node.acts().cell(), &prior.record, &Opening { seat, birth: None }).await? {
        Recorded::Written(rtdb_store::register::CasOutcome::Applied(_)) => Ok(epoch.0),
        Recorded::Written(_) | Recorded::Stands => Err(StorageRefusal::Changed.anomaly()),
    }
}

/// Quarantines `db` over its standing as `node` reads it, and answers what stood before and after the mark.
async fn quarantined(node: &Node, db: Db) -> (Observed, Observed) {
    use rtdb_cell_registers::standing::{Quarantine, StandingEvent};

    let judged = observed(node, db).await;
    let marked = StandingEvent::RecordQuarantine(Quarantine { evidence_digest: [7; 32], verified_through: None });
    node.registers().control_records().change_standing(node.acts().cell(), &judged.record, marked).await.unwrap()
        .applied().expect("nobody else changed the standing");
    (judged, observed(node, db).await)
}

// A takeover and a late quarantine.
// Setup: one cell, nodes A and B. A serves D and dies.
// Actions and assertions:
// 1. B reads D's standing at revision v, unmarked. That read is what its takeover is decided on.
// 2. A quarantine lands at v+1.
// 3. A is absent and the keepers have not heard from it, so nothing but the mark stands in B's way. B opens the log, and its
//    seat, decided at v, is refused. The marked standing stays as it is.
// 4. B wakes D from the standing as it is now: refused as quarantined, no seat, the same standing.
// Must NOT happen: a standing without the mark; a seat for B.
#[tokio::test(flavor = "multi_thread")]
async fn a_takeover_decided_before_a_quarantine_never_erases_it() {
    let cell = Cell::new();
    let first = cell.start_node().await.unwrap();
    let second = cell.start_node().await.unwrap();
    let db = cell.create("orders", &first).await.unwrap();
    first.put(db, &[(1, "acknowledged")]).await.unwrap();
    first.kill().await;

    let (judged, marked) = quarantined(&second, db).await;
    assert!(marked.version() > judged.version());
    tokio::time::sleep(MEMBER_TTL + Q * 2).await;

    assert!(seat_outside(&second, db, &judged).await.is_err());
    let refused = second.wake(db).await.err().expect("a quarantined database seats no writer");
    assert_eq!(refused.code.name, rtdb_value::error::WRITER_QUARANTINED);
    let stands = observed(&second, db).await;
    assert_eq!((stands.version(), &stands.standing), (marked.version(), &marked.standing), "the mark stands");
    assert!(second.seats().held(db).is_none());
    second.kill().await;
}

// A mark over a live writer: the next wake answers for the marked standing, not for the seat it still holds.
#[tokio::test(flavor = "multi_thread")]
async fn a_wake_never_accepts_over_a_held_seat_whose_database_is_quarantined() {
    let cell = Cell::new();
    let node = cell.start_node_with(NodeOptions { writer_tick: Some(Duration::from_secs(3600)), ..NodeOptions::default() }).await.unwrap();
    let db = cell.create("orders", &node).await.unwrap();
    node.put(db, &[(1, "acknowledged")]).await.unwrap();
    assert!(node.seats().held(db).is_some());

    let (_, marked) = quarantined(&node, db).await;
    let refused = node.wake(db).await.err().expect("a quarantined database accepts no request");
    assert_eq!(refused.code.name, rtdb_value::error::WRITER_QUARANTINED);
    assert!(node.seats().held(db).is_none(), "the held writer is released");
    assert!(node.put(db, &[(2, "late")]).await.is_err());
    assert_eq!(observed(&node, db).await.version(), marked.version());
    node.kill().await;
}

async fn standing(node: &Node, db: Db) -> Standing { observed(node, db).await.standing }

/// Waits, without waking `db`, until `node` holds no writer of it.
async fn released(node: &Node, db: Db) {
    tokio::time::timeout(Duration::from_secs(30), async {
        while node.seats().held(db).is_some() { tokio::time::sleep(Duration::from_millis(50)).await; }
    }).await.expect("the writer tick releases the held writer");
}

/// Clears `db`'s quarantine by the incident of `digest`, once the keepers find its last writer silent.
async fn cleared(node: &Node, db: Db, digest: [u8; 32]) {
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            match node.acts().clear_quarantine(db, digest).await {
                Ok(outcome) => return assert_eq!(outcome, LifecycleOutcome::QuarantineCleared { database: db }),
                Err(_) => tokio::time::sleep(Duration::from_millis(200)).await,
            }
        }
    }).await.expect("the quarantine clears once its log is read to the end");
}

// A due that waits for a live node which holds no writer.
// Setup: the first node serves a fork, and its seat is released. The standing still names it, and its member record is live.
// Actions and assertions: the second node fires the fork's awake due. The first node seats the fork again and the due is done.
// Must NOT happen: a due that answers done while nothing writes the fork; a seat for the second node.
#[tokio::test(flavor = "multi_thread")]
async fn an_awake_due_ends_only_after_the_live_node_that_the_standing_names_writes_again() {
    use rtdb_cell::maintenance::due_runner::FireOutcome;

    let cell = Cell::new();
    let first = cell.start_node().await.unwrap();
    let parent = cell.create("orders", &first).await.unwrap();
    first.put(parent, &[(1, "parent")]).await.unwrap();
    let (fork, _) = first.fork(parent, "fork", None).await.unwrap();
    first.put(fork, &[(2, "fork")]).await.unwrap();
    let second = cell.start_node().await.unwrap();
    let before = observed(&second, fork).await;
    first.acts().release(fork).await;
    assert!(first.seats().held(fork).is_none());

    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            match second.agent().due_runner().fire_purpose(fork, &DuePurpose::Awake { at_micros: 0 }).await {
                Ok(FireOutcome::Done) => break assert!(first.seats().held(fork).is_some(), "done while nothing writes the fork"),
                Ok(FireOutcome::Superseded) => panic!("the fork is awake"),
                Ok(_) | Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
            }
        }
    }).await.expect("the live node seats the fork again");
    let after = observed(&second, fork).await;
    assert!(after.writer_epoch() > before.writer_epoch());
    assert_eq!(after.writer().map(|seat| seat.key), Some(first.writer_key()));
    assert_eq!(written(&first, fork).await, docs(&[(1, "parent"), (2, "fork")]));
    first.kill().await;
    second.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_of_a_registered_pool_starts_and_serves_without_control() {
    let cell = Cell::new();
    let first = cell.start_node().await.unwrap();
    let db = cell.create("orders", &first).await.unwrap();
    first.put(db, &[(1, "before")]).await.unwrap();
    cell.kill_control().await;
    first.kill().await;

    let second = cell.start_node().await.expect("the pool's clock bounds are stated");
    tokio::time::sleep(MEMBER_TTL + Q * 2).await;
    assert_eq!(second.session(db).await.unwrap().docs(None).await.unwrap(), docs(&[(1, "before")]));
    assert!(cell.start_node_in(OTHER_POOL).await.is_err(), "a pool that never registered needs Control");
    second.kill().await;
}

// Rows that expire in a database whose writer died and that nobody asks for.
// Setup: the first node writes a row that expires in an hour and dies at once. The due stands when the write is answered.
// Actions and assertions: the due fires on the second node, which seats a writer. The due then waits for the row again.
#[tokio::test(flavor = "multi_thread")]
async fn a_row_expiry_due_seats_a_writer_over_one_that_died() {
    use rtdb_cell::maintenance::{due_queue::DueKind, due_runner::FireOutcome};

    let cell = Cell::new();
    let first = cell.start_node().await.unwrap();
    let second = cell.start_node().await.unwrap();
    let db = cell.create("orders", &first).await.unwrap();
    let expires = first.witnessed().await.unwrap().upper().0 + 3_600_000_000;
    first.put_expiring_doc(db, expires).await.unwrap();
    first.kill().await;
    let armed = second.registers().timers().markers_of(&second.pool(), &db.to_string()).await.unwrap().into_iter()
        .find(|marker| marker.kind == DueKind::RowExpiry).expect("the first expiring row leaves its due behind");
    assert!(armed.at > expires / 1_000, "a live writer sweeps first");
    tokio::time::sleep(MEMBER_TTL + Q * 2).await;

    let again = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            match second.agent().due_runner().fire_purpose(db, &DuePurpose::RowExpiry { at_micros: 0 }).await {
                Ok(FireOutcome::Later { at }) => break at,
                Ok(FireOutcome::Done | FireOutcome::Superseded) => panic!("the row has not expired yet"),
                Ok(_) | Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
            }
        }
    }).await.expect("the due seats a writer");
    assert!(second.seats().held(db).is_some());
    assert!(again > expires / 1_000);
    second.kill().await;
}

// A mark over a live successor.
// Setup: A serves D and dies. B takes over and serves. An incident of A's tenure then marks D. B is not told.
// Actions and assertions:
// 1. B's writer still acknowledges, until its own tick reads the mark and lets it go. No wake runs.
// 2. A fork of D is refused: it would carry the disputed history on.
// 3. Clear reads the log to its end and seats a writer again. Every write B acknowledged is kept.
// 4. A second incident marks D again. The Drop waits for the writer's silence and ends D.
// 5. A sealed read of D says that it was dropped, although the record of the quarantine still stands.
#[tokio::test(flavor = "multi_thread")]
async fn a_live_successor_stops_at_its_next_standing_read_and_clear_keeps_what_it_acknowledged() {
    use rtdb_cell::lifecycle::desk::DropScope;
    use rtdb_cell::{head_access::{AdmittedDatabase, SealedChangesError, SealedChangesReader}, head_evidence::NameGone};
    use rtdb_cell_registers::records::{DropBasis, DropRecord, QuarantineEvidenceRecord, QuarantineRecord, QuarantineStatus};
    use rtdb_cell_registers::standing::{Quarantine, StandingEvent};

    let cell = Cell::new();
    let first = cell.start_node().await.unwrap();
    let second = cell.start_node().await.unwrap();
    let db = cell.create("orders", &first).await.unwrap();
    first.put(db, &[(1, "row")]).await.unwrap();
    let disputed = observed(&first, db).await.writer_epoch();
    first.kill().await;
    let mut acknowledged = docs(&[(1, "row"), (2, "row")]);
    tokio::time::timeout(Duration::from_secs(60), async {
        while second.put(db, &[(2, "row")]).await.is_err() { tokio::time::sleep(Duration::from_millis(200)).await; }
    }).await.expect("the second node takes over");

    let records = second.registers().control_records();
    let mark = async |fault: &str| {
        let incident = QuarantineEvidenceRecord { database: db, writer_epoch: disputed, fault: fault.to_owned() };
        let evidence_digest = incident.digest();
        let key = records.quarantine_evidence_key(second.acts().cell(), db, &evidence_digest).unwrap();
        records.quarantine_evidence().create(&key, &incident).await.unwrap().applied().unwrap();
        // The live writer can change the standing under the report.
        loop {
            let judged = observed(&second, db).await;
            let marked = StandingEvent::RecordQuarantine(Quarantine { evidence_digest, verified_through: None });
            if records.change_standing(second.acts().cell(), &judged.record, marked).await.unwrap().applied().is_some() { return evidence_digest; }
        }
    };

    let first_incident = mark("the first fault").await;
    let mut next = 3;
    tokio::time::timeout(Duration::from_secs(30), async {
        while second.put_held(db, &[(next, "row")]).await.is_ok() {
            acknowledged.insert(next, "row".to_owned());
            next += 1;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }).await.expect("the writer stops at its next standing read");
    released(&second, db).await;
    assert!(standing(&second, db).await.is_quarantined());

    let refused = second.fork(db, "copy", None).await.unwrap_err();
    assert_eq!(refused.code.name, rtdb_value::error::WRITER_QUARANTINED);

    cleared(&second, db, first_incident).await;
    let rows = second.session(db).await.unwrap().docs(None).await.unwrap();
    for (id, value) in &acknowledged {
        assert_eq!(rows.get(id), Some(value), "row {id}");
    }

    let evidence_digest = mark("the second fault").await;
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let version = observed(&second, db).await.version();
            let record = DropRecord { admitted_at_micros: None, unreadable_by_micros: now_micros() + 60_000_000, counters: Default::default(), origin: Default::default(), basis: DropBasis::Unbound };
            let scope = DropScope::Quarantined { version, evidence_digest };
            match second.acts().drop_database(db, &DatabaseName::parse("orders").unwrap(), record, scope).await {
                Ok(outcome) => return assert!(matches!(outcome, LifecycleOutcome::Dropped { database, .. } if database == db)),
                Err(_) => tokio::time::sleep(Duration::from_millis(200)).await,
            }
        }
    }).await.expect("the Drop ends the database once its writer is silent");
    let (_, _, ended) = second.acts().heads().read_standing(db).await.unwrap();
    assert!(matches!(ended, Standing::Ended(TerminalDecision::Dropped { .. })));

    // The record of the quarantine stands until the disposal. A sealed read still hears of the Drop.
    let incident = QuarantineRecord { genesis: vec![1], held: None, sent: vec![2], status: QuarantineStatus::Pending };
    records.record_quarantine(second.acts().cell(), db, &incident).await.unwrap();
    let pool = second.pool();
    let views = rtdb_cell::cut_views::CutViews::new(
        pool.clone(), second.log().clone(), records.clone(), second.storage().clone(),
        second.claim_keeper(), rtdb_budget::memory::MemoryBudget::new(64 << 20), 1 << 20, 64,
    );
    let told = second.head_access().confirm_sealed_hold(&SealedChangesReader::new(views, cell.logs().identities()), pool.as_str(), AdmittedDatabase::unasked(db.0)).await;
    assert!(matches!(told, Err(SealedChangesError::Gone(NameGone::Dropped))));
    second.kill().await;
}

// An operator's drop of a quarantined database.
// Setup: one parked database whose standing is marked, and nothing recorded the evidence of the incident.
// Actions and assertions:
// 1. `read_quarantine` answers the digest from the standing and no incident.
// 2. A drop that names no quarantine, or another one, is refused and leaves the standing as it is.
// 3. A drop that names it ends the database, and the same order sent again gets the same answer.
// 4. A drop of a healthy database that names a quarantine is refused.
#[tokio::test(flavor = "multi_thread")]
async fn an_operator_drops_a_quarantined_database_only_by_naming_its_quarantine() {
    use rtdb_cell::admin::{Reply, Request};

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let db = cell.create("disputed", &node).await.unwrap();
    let healthy = cell.create("healthy", &node).await.unwrap();
    node.put(db, &[(1, "row")]).await.unwrap();
    node.park(db).await.unwrap();
    let (_, marked) = quarantined(&node, db).await;

    let read = cell.admin(Request::ReadQuarantine { name: "disputed".into() }).await.unwrap();
    let Reply::Quarantine { db: read, head_version, writer_epoch: _, digest, incident: None } = read else { panic!("no evidence was recorded: {read:?}") };
    assert_eq!((read, head_version, digest), (db, marked.version(), Some([7; 32])));
    let order = |name: &str, dropped, quarantine| Request::Drop {
        name: name.into(), database_id: dropped, expected_version: marked.version(),
        quarantine_digest: quarantine, owed_counters_abandoned: false,
    };
    let code = rtdb_cell_registers::errors::DROP_QUARANTINE.name;
    for named in [None, Some([8; 32])] {
        assert_eq!(cell.admin(order("disputed", db, named)).await.unwrap_err().code.name, code);
    }
    assert_eq!(observed(&node, db).await.version(), marked.version());
    assert_eq!(cell.admin(order("healthy", healthy, Some([7; 32]))).await.unwrap_err().code.name, code);
    for sent in ["first", "again"] {
        assert_eq!(cell.admin(order("disputed", db, digest)).await.unwrap(), Reply::Done, "{sent}");
    }
    assert!(is_ended(&node, db).await);
    node.kill().await;
}

// PinExpiry on a parked database.
// Setup: one cell, one node A. A founder F and a fork family {F, C1, C2} pinned until expiry T.
// Actions and assertions:
// 1. Create F, write, fork C1 and C2 from it, park all three, and note each log place and revision.
// 2. Advance keeper-witnessed time: the log's window ends below T. The PinExpiry timer runs: nothing is
//    collected; every standing is unchanged.
// 3. Advance witnessed time past T (the node's wall clock stays below T, and a node clock ahead of T with witnessed
//    time below T collects nothing: only witnessed time judges expiry).
// 4. PinExpiry runs: it collects the family exactly once (F, C1, C2 together), and running it again collects nothing.
// 5. During and after collection, the timer itself changes neither the log place nor the revision of any of them.
// Must NOT happen: a wake or a write (no writer opens, and no revision moves on a timer step); a collection judged
//    by the node clock; a second collection of the same family.
#[tokio::test(flavor = "multi_thread")]
async fn pin_expiry_on_a_parked_database_collects_its_family_once_by_witnessed_time_without_waking_or_writing() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let founder = cell.create("founder", &node).await.unwrap();
    let session = node.session(founder).await.unwrap();
    node.put(founder, &[(1, "pinned")]).await.unwrap();
    let mut family = vec![founder];
    for child in ["child-one", "child-two"] {
        let (db, _) = node.fork(founder, child, None).await.unwrap();
        family.push(db);
    }
    node.park(founder).await.unwrap();
    drop(session);
    let mut before = Vec::new();
    for db in &family {
        let seen = observed(&node, *db).await;
        assert!(seen.is_parked(), "{db} is parked");
        before.push((seen.log.clone(), seen.version()));
    }

    // T, in keeper-witnessed time: a minute past what the keepers witness now. The node's clock is far below it, so
    // only witnessed time can expire the pins.
    let expiry = node.witnessed().await.unwrap().upper().0 / 1_000 + 60_000;
    for db in &family {
        node.arm_due_purpose(*db, DuePurpose::PinExpiry { at_micros: expiry * 1_000 }).await.unwrap();
    }

    cell.advance_witness(Duration::from_secs(30));
    assert!(node.witnessed().await.unwrap().upper().0 / 1_000 < expiry);
    assert!(node.pin_expiry().await.unwrap().is_empty(), "nothing expires below T by witnessed time");

    cell.advance_witness(Duration::from_secs(60));
    assert!(node.witnessed().await.unwrap().lower().bound_us() / 1_000 > expiry);
    let mut collected = node.pin_expiry().await.unwrap();
    collected.sort();
    let mut expected = family.clone();
    expected.sort();
    assert_eq!(collected, expected, "the family is collected together, once");
    assert!(node.pin_expiry().await.unwrap().is_empty(), "a second run collects nothing");

    for (db, before) in family.iter().zip(before) {
        let after = observed(&node, *db).await;
        assert_eq!((after.log.clone(), after.version()), before, "the timer neither woke nor wrote {db}");
    }
    assert!(node.agent().residency().held_databases().is_empty(), "no writer opened");
    node.kill().await;
}

// Reads across a roll.
// Setup: one cell, one node, a generation of the log lives 2s.
// Actions and assertions:
// 1. Create D, write (1,"kept"), open a session on D.
// 2. Read D every 20ms, on that session and on a session opened for each read, until the writer has rolled and
//    another second has passed: every read answers (1,"kept").
// Must NOT happen: a read or a connection told the node no longer holds D while a roll on the same node reopens it.
#[tokio::test(flavor = "multi_thread")]
async fn a_session_reads_on_across_a_roll_on_its_node() {
    let cell = Cell::new();
    let node = cell.start_node_with(NodeOptions { generation_lifetime: Some(Duration::from_secs(2)), ..NodeOptions::default() }).await.unwrap();
    let db = cell.create("orders", &node).await.unwrap();
    let session = node.session(db).await.unwrap();
    node.put(db, &[(1, "kept")]).await.unwrap();
    let opened = generation(&node, db).await;
    let serving = node.serving_scope(db).await.unwrap();
    let writer_epoch = serving.r#ref.writer_epoch;
    let cut = node.adapter_read_at_head(db, writer_epoch).await.unwrap();
    let kept = docs(&[(1, "kept")]);
    let mut rolled_at = None;
    for _ in 0..500 {
        assert_eq!(session.docs(None).await.unwrap(), kept, "the session opened before the roll");
        assert_eq!(node.session(db).await.unwrap().docs(None).await.unwrap(), kept, "a session opened for this read");
        if rolled_at.is_none() && generation(&node, db).await != opened {
            assert_eq!(node.serving_scope(db).await.unwrap(), serving);
            assert!(node.adapter_read_at_head(db, writer_epoch).await.unwrap() >= cut);
            rolled_at = Some(std::time::Instant::now());
        }
        if rolled_at.is_some_and(|at| at.elapsed() >= Duration::from_secs(1)) {
            node.kill().await;
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the writer did not roll off {opened:?} within the reads");
}

// A wake outlives the request that asked for it.
// Setup: one cell, one node, D parked.
// Actions and assertions:
// 1. Wake D and drop the request the moment its writer is seated, before the wake answers.
// 2. The node still comes to serve D, so the seat has an idle tick that parks it, and a write lands.
// Must NOT happen: a `Open` writer seated with no serving region, which nothing would serve or park.
#[tokio::test(flavor = "multi_thread")]
async fn a_wake_dropped_after_its_seat_still_serves() {
    use rtdb_cell::agent::residency::WakeKind;
    use rtdb_storage_encoding::coord::DatabaseId;

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let db = cell.create("orders", &node).await.unwrap();
    node.put(db, &[(1, "before")]).await.unwrap();
    node.park(db).await.unwrap();
    assert!(node.seats().held(db).is_none());

    let db_id = DatabaseId::from(db.0);
    let residency = node.agent().residency();
    tokio::select! {
        biased;
        () = async {
            while node.seats().held(db).is_none() { tokio::time::sleep(Duration::from_millis(1)).await; }
        } => {}
        answer = residency.wake(db_id, WakeKind::Demand) => { answer.unwrap(); }
    }
    tokio::time::timeout(Duration::from_secs(10), async {
        while !residency.held_databases().contains(&db_id) { tokio::time::sleep(Duration::from_millis(5)).await; }
    }).await.expect("the seated writer serves without its caller");
    node.put(db, &[(2, "after")]).await.unwrap();
    assert_eq!(written(&node, db).await, docs(&[(1, "before"), (2, "after")]));
    node.kill().await;
}

// A park ends the session's placement.
// Setup: one cell, one node.
// Actions and assertions:
// 1. Create D, write (1,"before"), open a session on D: it reads (1,"before").
// 2. Park D, then write (2,"after"), which wakes it on the same node.
// 3. The session's next read is refused: the node no longer holds the placement it was opened on. A session opened
//    now reads both rows.
// Must NOT happen: a session carried across a park and a wake as though the database never left the node.
#[tokio::test(flavor = "multi_thread")]
async fn a_park_and_a_wake_on_the_same_node_end_a_sessions_placement() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let db = cell.create("orders", &node).await.unwrap();
    node.put(db, &[(1, "before")]).await.unwrap();
    let session = node.session(db).await.unwrap();
    assert_eq!(session.docs(None).await.unwrap(), docs(&[(1, "before")]));
    node.checkpoint(db).await.unwrap();
    node.put(db, &[(2, "after")]).await.unwrap();
    let refused = session.docs(None).await.expect_err("the wake is a new placement");
    assert!(refused.message.as_deref().is_some_and(|message| message.contains("no longer holds")), "{refused:?}");
    assert_eq!(written(&node, db).await, docs(&[(1, "before"), (2, "after")]));
    node.kill().await;
}

/// Refuses unless `session`'s next read is refused because the node no longer holds the placement it opened on.
async fn placement_ended(session: &support::Session, after: &str) {
    let refused = session.docs(None).await.expect_err(after);
    assert!(refused.message.as_deref().is_some_and(|message| message.contains("no longer holds")), "{after}: {refused:?}");
}

// Each way a database leaves a node and comes back is a new placement: only a roll on the node continues one.
// Setup: one cell; a second node in the pool, or in another pool for the move.
// Actions and assertions, per case:
// 1. Create D on A, write (1,"before"), open a session on D at A: it reads (1,"before").
// 2. Move D off A and back, or end it, by the case's path.
// 3. The session's next read is refused as no longer held; where D is back on A, a session opened now reads it.
// Must NOT happen: a session, or a statement produced under it, carried onto an attachment the path placed afresh.
#[tokio::test(flavor = "multi_thread")]
async fn a_handoff_away_and_back_ends_a_sessions_placement() {
    let cell = Cell::new();
    let first = cell.start_node().await.unwrap();
    let second = cell.start_node().await.unwrap();
    let db = cell.create("orders", &first).await.unwrap();
    first.put(db, &[(1, "before")]).await.unwrap();
    let session = first.session(db).await.unwrap();
    assert_eq!(session.docs(None).await.unwrap(), docs(&[(1, "before")]));
    assert!(matches!(first.handoff(db, &second).await.unwrap(), Verdict::Accept { .. }));
    assert!(matches!(second.handoff(db, &first).await.unwrap(), Verdict::Accept { .. }));
    placement_ended(&session, "the handoff back is a new placement").await;
    assert_eq!(written(&first, db).await, docs(&[(1, "before")]));
    first.kill().await;
    second.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_statement_prepared_before_a_handoff_away_and_back_is_not_delivered() {
    let cell = Cell::new();
    let first = cell.start_node().await.unwrap();
    let second = cell.start_node().await.unwrap();
    let db = cell.create("orders", &first).await.unwrap();
    first.put(db, &[(1, "before")]).await.unwrap();
    let session = first.session(db).await.unwrap();
    let prepared = session.prepare("SELECT _id, v FROM docs").await.unwrap();
    assert_eq!(session.run(&prepared).await.unwrap(), 1);
    assert!(matches!(first.handoff(db, &second).await.unwrap(), Verdict::Accept { .. }));
    assert!(matches!(second.handoff(db, &first).await.unwrap(), Verdict::Accept { .. }));
    let refused = session.run(&prepared).await.expect_err("the handoff back is a new placement");
    assert!(refused.message.as_deref().is_some_and(|message| message.contains("no longer holds") || message.contains("cancelled")),
        "{refused:?}");
    assert_eq!(written(&first, db).await, docs(&[(1, "before")]));
    first.kill().await;
    second.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failover_back_ends_a_sessions_placement() {
    let cell = Cell::new();
    let first = cell.start_node().await.unwrap();
    let second = cell.start_node().await.unwrap();
    let db = cell.create("orders", &first).await.unwrap();
    first.put(db, &[(1, "before")]).await.unwrap();
    let session = first.session(db).await.unwrap();
    assert_eq!(session.docs(None).await.unwrap(), docs(&[(1, "before")]));
    assert!(matches!(first.handoff(db, &second).await.unwrap(), Verdict::Accept { .. }));
    second.kill().await;
    tokio::time::sleep(MEMBER_TTL + Q * 2).await;
    assert_eq!(written(&first, db).await, docs(&[(1, "before")]), "A fails D over from the killed node");
    placement_ended(&session, "the failover is a new placement").await;
    first.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restore_in_place_ends_a_sessions_placement() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let db = cell.create("orders", &node).await.unwrap();
    let (position, time_micros) = node.put_recorded(db, &[(1, "before")]).await.unwrap();
    node.put(db, &[(2, "undone")]).await.unwrap();
    let session = node.session(db).await.unwrap();
    assert_eq!(session.docs(None).await.unwrap(), docs(&[(1, "before"), (2, "undone")]));
    let to = rtdb_storage_encoding::coord::TerminalCut { position, time_micros: Some(time_micros) };
    let receipt = node.restore(db, to.position, None).await.unwrap().unwrap();
    assert_eq!(receipt.restored.unwrap().mark.cap, rtdb_storage_encoding::coord::Version(to.position));
    assert_eq!(written(&node, db).await, docs(&[(1, "before")]));
    placement_ended(&session, "the restore is a new placement").await;
    node.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pool_move_away_and_back_ends_a_sessions_placement() {
    let cell = Cell::new();
    let first = cell.start_node().await.unwrap();
    let second = cell.start_node_in(OTHER_POOL).await.unwrap();
    let db = cell.create("orders", &first).await.unwrap();
    first.put(db, &[(1, "before")]).await.unwrap();
    let session = first.session(db).await.unwrap();
    assert_eq!(session.docs(None).await.unwrap(), docs(&[(1, "before")]));
    cell.move_to(db, "orders", &second).await.unwrap();
    cell.move_to(db, "orders", &first).await.unwrap();
    assert_eq!(written(&first, db).await, docs(&[(1, "before")]));
    placement_ended(&session, "the move back is a new placement").await;
    first.kill().await;
    second.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_drop_ends_a_sessions_placement() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let db = cell.create("orders", &node).await.unwrap();
    node.put(db, &[(1, "before")]).await.unwrap();
    let session = node.session(db).await.unwrap();
    assert_eq!(session.docs(None).await.unwrap(), docs(&[(1, "before")]));
    assert!(matches!(node.drop_db(db, "orders").await.unwrap(), LifecycleOutcome::Dropped { .. }));
    placement_ended(&session, "the End leaves no placement").await;
    node.kill().await;
}

/// How many system-time versions of row `id` a fresh session on `node` reads.
async fn versions(node: &Node, db: Db, id: i64) -> usize {
    session_after_handoff(node, db).await.versions(id).await.unwrap()
}

/// `docs` as a fresh session on `node` reads it.
async fn written(node: &Node, db: Db) -> BTreeMap<i64, String> {
    session_after_handoff(node, db).await.docs(None).await.unwrap()
}

/// Open a fresh session after an operation that can replace the serving tenure.
async fn session_after_handoff(node: &Node, db: Db) -> support::Session {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match node.session(db).await {
                Ok(session) => break session,
                Err(error) if error.is_not_here() || error.code == rtdb_log::errors::NO_WRITER => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(error) => panic!("{error:?}"),
            }
        }
    }).await.expect("the database resumes serving within 10s of the handoff")
}

/// Writes `rows` to `db` under the idempotency key `key` through a roll, retrying within 10s: a write sent while the node opens the
/// database again finds no writer, and one that a roll interrupts has an unknown outcome.
async fn write_through_roll(node: &Node, db: Db, rows: &[(i64, &str)], key: [u8; 16]) {
    let mut last_refusal = None;
    let result = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match node.put_keyed(db, rows, key).await {
                Ok(()) => return,
                Err(error) if retryable_roll_write(&error) => last_refusal = Some(error),
                Err(error) => panic!("{error:?}"),
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }).await;
    if result.is_err() {
        let seen = node.observed(db).await;
        let writer = match node.seats().held(db) {
            Some(seat) => Some(seat.handle().adapter_writer().await.map(|bound| bound.epoch)),
            None => None,
        };
        panic!("the keyed write for {rows:?} timed out after the roll: {last_refusal:?}; latest standing: {seen:?}; local writer: {writer:?}");
    }
}

fn reseal_refusal(error: &rtdb_value::error::Anomaly) -> bool {
    use rtdb_log::errors::{LOG_UNAVAILABLE, NO_WRITER, WRITER_FENCED};
    use rtdb_value::error::{InterruptedKind, Kind, OutcomeEffect};

    [NO_WRITER, WRITER_FENCED, LOG_UNAVAILABLE].contains(&error.code)
        || (error.is(&Kind::Interrupted(InterruptedKind::Withdrawn)) && error.effect() == OutcomeEffect::NotApplied)
}

fn roll_refusal(error: &rtdb_value::error::Anomaly) -> bool {
    error.code == rtdb_log::errors::SEGMENT_EXPIRED || reseal_refusal(error)
}

fn retryable_roll_write(error: &rtdb_value::error::Anomaly) -> bool {
    error.is_not_here() || error.code == rtdb_writer::errors::WRITE_OUTCOME_UNKNOWN || roll_refusal(error)
}

// Fenced after send by a successor after silence (API-v1 §5.2, OQ-7; 13 C03-4).
// Setup: one cell, one node, the writer tick stalled at an hour.
// Actions and assertions:
// 1. Create D and write row 1, which three keepers hold, then let the writer be silent past `q`.
// 2. Delay delivery to two of them and send a keyed write of row 2.
// 3. While its appends to those two are in flight, another process of the node opens the log, admitted because they heard
//    nothing for `q`. The appends then arrive fenced, and the write answers the outcome-unknown
//    `rtdb/write-outcome-unknown`, MayHaveApplied.
// 4. The node opens the log again in a later tenure, and what that finds decides whether the batch landed.
// 5. The retry under the same key answers from the receipt if the batch landed, or applies it if not: exactly once.
// Must NOT happen: a write reported "not applied" whose batch the successor found; a keyed retry applying twice.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_fenced_after_send_by_a_successor_after_silence_is_unknown_and_its_keyed_retry_applies_once() {
    use rtdb_cell::agent::residency::WakeKind;
    use rtdb_storage_encoding::coord::DatabaseId;

    let cell = Cell::new();
    let node = cell.start_node_with(NodeOptions { writer_tick: Some(Duration::from_secs(3600)), ..NodeOptions::default() }).await.unwrap();
    let db = cell.create("orders", &node).await.unwrap();
    let db_id = DatabaseId::from(db.0);
    let residency = node.agent().residency();
    let (_, hold) = residency.wake(db_id, WakeKind::Demand).await.unwrap();
    let hold = hold.expect("a second operation keeps the seat in use");
    node.put(db, &[(1, "one")]).await.unwrap();
    let seat = node.seats().held(db).expect("the preceding write holds the local seat");
    seat.maintenance().retained_root(None).await.unwrap();
    let before = observed(&node, db).await;
    // The writer appends nothing while idle, so every keeper's silence passes `q` before the next write.
    tokio::time::sleep(Q + Duration::from_millis(200)).await;
    let delayed: Vec<_> = cell.logs().holders(db.0).into_iter().take(2).collect();
    for keeper in &delayed {
        // Keep delivery within the fixture's 300 ms call deadline.
        cell.logs().delay(*keeper, Duration::from_millis(200));
    }

    let key = uuid::Uuid::new_v4().into_bytes();
    let write = node.put_keyed(db, &[(2, "two")], key);
    let fence = async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        // The pending append already took its delay; let the other process overtake it.
        for keeper in &delayed { cell.logs().delay(*keeper, Duration::ZERO); }
        let _other = node.log().log.open_writer(db_id).await.expect("the keepers heard nothing for q");
    };
    let (first, ()) = tokio::join!(write, fence);
    let error = first.expect_err("the two fenced keepers cannot acknowledge the write");
    assert_eq!(error.code, rtdb_writer::errors::WRITE_OUTCOME_UNKNOWN, "sent and refused Fenced is unknown: {error:?}");
    assert_eq!(error.effect(), rtdb_value::error::OutcomeEffect::MayHaveApplied);

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if observed(&node, db).await.writer_epoch() > before.writer_epoch() { break; }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }).await.expect("the append error triggers recovery before a retry or the other operation's release");
    drop(hold);

    let _hold = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match residency.wake(db_id, WakeKind::Demand).await {
                Ok((Verdict::Accept { .. }, Some(hold))) => break hold,
                Ok(_) => {}
                Err(error) if error.is_not_here() || reseal_refusal(&error) => {}
                Err(error) => panic!("{error:?}"),
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }).await.expect("the recovered writer serves the keyed retry");
    // The reseal the failed call triggered decided what landed; the retry under the same key settles the rest.
    let mut landed = false;
    for _ in 0..100 {
        match node.put_keyed(db, &[(2, "two")], key).await {
            Ok(()) => { landed = true; break; }
            Err(error) if reseal_refusal(&error) => tokio::time::sleep(Duration::from_millis(100)).await,
            Err(error) => panic!("{error:?}"),
        }
    }
    assert!(landed, "the keyed retry lands within 10s of the reseal");
    node.put_keyed(db, &[(2, "two")], key).await.expect("a retry of the acknowledged key");
    assert_eq!(versions(&node, db, 2).await, 1, "whatever the first attempt left, the keyed retries applied it exactly once");
    assert_eq!(written(&node, db).await, docs(&[(1, "one"), (2, "two")]));
    node.kill().await;
}

// Fork of an expired parent.
// Setup: one cell, one node, a generation of the log lives 2s, the writer tick stalled at an hour.
// Actions and assertions:
// 1. Create P and write; wait past that life, so that Logkeeper expires the generation before any tick rolls it.
// 2. A fork of P is created: it rolls P and forks from the new generation.
// 3. The child reads P's row.
// Must NOT happen: the fork refused `rtdb/segment-expired`.
#[tokio::test(flavor = "multi_thread")]
async fn a_fork_of_a_parent_whose_generation_expired_rolls_it_and_forks() {
    let cell = Cell::new();
    let node = cell.start_node_with(NodeOptions {
        generation_lifetime: Some(Duration::from_secs(2)), writer_tick: Some(Duration::from_secs(3600)), ..NodeOptions::default()
    }).await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    let _session = node.session(parent).await.unwrap();
    node.put(parent, &[(1, "one")]).await.unwrap();
    let opened_in = generation(&node, parent).await;
    tokio::time::sleep(Duration::from_millis(2200)).await;
    assert_eq!(generation(&node, parent).await, opened_in, "the stalled tick rolled nothing");

    let (child, _) = node.fork(parent, "child", None).await.unwrap();
    assert_ne!(generation(&node, parent).await, opened_in, "the fork rolled the parent");
    assert_eq!(written(&node, child).await, BTreeMap::from([(1, "one".to_owned())]), "the child reads the parent's row");
    node.kill().await;
}

// An append in flight on the parent while a fork rolls its expired generation.
// Setup: one cell, one node, a generation of the log lives 2s, the writer tick stalled at an hour.
// Actions and assertions:
// 1. Create P and write; wait past that life, so that the generation expires before any tick rolls it.
// 2. Send a keyed write (2,"in flight") on P while a fork of P rolls P's writer onto a fresh generation in place.
// 3. The write ends acknowledged, refused definitely, or with its outcome unknown; replaying its key until it is
//    acknowledged applies it exactly once, and the fork is created.
// Must NOT happen: the write acknowledged and then absent; the write applied twice.
#[tokio::test(flavor = "multi_thread")]
async fn an_append_in_flight_while_a_fork_rolls_the_parent_is_never_lost() {
    let cell = Cell::new();
    let node = cell.start_node_with(NodeOptions {
        generation_lifetime: Some(Duration::from_secs(2)), writer_tick: Some(Duration::from_secs(3600)), ..NodeOptions::default()
    }).await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    node.put(parent, &[(1, "one")]).await.unwrap();
    node.seats().held(parent).unwrap().maintenance().retained_root(None).await.unwrap();
    tokio::time::sleep(Duration::from_millis(2200)).await;

    let key = uuid::Uuid::new_v4().into_bytes();
    let (written_first, forked) = tokio::join!(
        node.put_keyed(parent, &[(2, "in flight")], key),
        node.fork(parent, "child", None),
    );
    let _ = forked.unwrap();
    if let Err(error) = &written_first {
        assert!(roll_refusal(error), "a definite refusal or an unknown outcome: {error:?}");
    }
    for _ in 0..100 {
        match node.put_keyed(parent, &[(2, "in flight")], key).await {
            Ok(()) => break,
            Err(error) if error.code.name == "rtdb/no-writer" => tokio::time::sleep(Duration::from_millis(20)).await,
            Err(error) => panic!("{error:?}"),
        }
    }
    assert_eq!(versions(&node, parent, 2).await, 1, "the in-flight write applies exactly once");
    node.kill().await;
}

// A fork rolls its parent in place.
// Setup: one cell, one node, a generation of the log lives 2s, the writer tick stalled at an hour.
// Actions and assertions:
// 1. Create P and write; wait past that life, so that the generation expires before any tick rolls it.
// 2. Fork P: P's log rolls.
// 3. P's writer is the one it had before the fork, never withdrawn, and it writes on.
// Must NOT happen: the fork dropping P's writer and waking P onto a new one.
#[tokio::test(flavor = "multi_thread")]
async fn a_fork_rolls_its_parent_in_place_and_the_parent_keeps_its_writer() {
    let cell = Cell::new();
    let node = cell.start_node_with(NodeOptions {
        generation_lifetime: Some(Duration::from_secs(2)), writer_tick: Some(Duration::from_secs(3600)), ..NodeOptions::default()
    }).await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    let _session = node.session(parent).await.unwrap();
    node.put(parent, &[(1, "one")]).await.unwrap();
    let opened_in = generation(&node, parent).await;
    let before = node.seats().held(parent).expect("the parent is written here");
    let opened = node.serving_scope(parent).await.unwrap().r#ref.writer_epoch;
    tokio::time::sleep(Duration::from_millis(2200)).await;

    let _ = node.fork(parent, "child", None).await.unwrap();
    assert_ne!(generation(&node, parent).await, opened_in, "the fork rolled the parent");
    let after = node.seats().held(parent).expect("the parent is still written here");
    assert!(Arc::ptr_eq(&before, &after), "the same writer before and after the fork");
    assert!(matches!(after.handle().status(), rtdb_database::AttachmentHealth::Writing { .. }));
    assert_eq!(node.serving_scope(parent).await.unwrap().r#ref.writer_epoch, opened, "no wake installed another writer");
    node.put(parent, &[(2, "after the fork")]).await.unwrap();
    assert_eq!(written(&node, parent).await, BTreeMap::from([(1, "one".to_owned()), (2, "after the fork".to_owned())]));
    node.kill().await;
}

// Concurrent appends while a fork rolls the parent.
// Setup: one cell, one node, a generation of the log lives 2s, the writer tick stalled at an hour.
// Actions and assertions:
// 1. Create P and write; wait past that life, so that the generation expires before any tick rolls it.
// 2. Send four keyed writes on P together with a fork of P, which rolls P in place.
// 3. Replaying each write's key until it is acknowledged applies each exactly once, and the fork is created.
// Must NOT happen: a write acknowledged and then absent; a write applied twice.
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_appends_while_a_fork_rolls_the_parent_each_land_exactly_once() {
    let cell = Cell::new();
    let node = cell.start_node_with(NodeOptions {
        generation_lifetime: Some(Duration::from_secs(2)), writer_tick: Some(Duration::from_secs(3600)), ..NodeOptions::default()
    }).await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    node.put(parent, &[(1, "one")]).await.unwrap();
    node.seats().held(parent).unwrap().maintenance().retained_root(None).await.unwrap();
    tokio::time::sleep(Duration::from_millis(2200)).await;

    let keys: [[u8; 16]; 4] = std::array::from_fn(|_| uuid::Uuid::new_v4().into_bytes());
    let rows: [(i64, &str); 4] = [(2, "a"), (3, "b"), (4, "c"), (5, "d")];
    let (a, b, c, d, forked) = tokio::join!(
        node.put_keyed(parent, std::slice::from_ref(&rows[0]), keys[0]),
        node.put_keyed(parent, std::slice::from_ref(&rows[1]), keys[1]),
        node.put_keyed(parent, std::slice::from_ref(&rows[2]), keys[2]),
        node.put_keyed(parent, std::slice::from_ref(&rows[3]), keys[3]),
        node.fork(parent, "child", None),
    );
    let _ = forked.unwrap();
    for ((row, key), initial) in rows.into_iter().zip(keys).zip([a, b, c, d]) {
        if let Err(error) = initial {
            assert!(retryable_roll_write(&error), "a definite refusal or an unknown outcome: {error:?}");
        }
        write_through_roll(&node, parent, &[row], key).await;
        assert_eq!(versions(&node, parent, row.0).await, 1, "write {} applies exactly once", row.0);
    }
    node.kill().await;
}

// Fresh-read monotonicity across a failover.
// Setup: one cell, nodes A and B; a client C holding a session on each.
// Actions and assertions:
// 1. A creates D, writes rows 1..n: `Open { S1, writer: A }`, v=2. C's fresh read on A returns commit k_1 and rows
//    through k_1.
// 2. Kill A after one more acknowledged write, whose fresh read on A returns commit k_2 > k_1.
// 3. After MEMBER_TTL + 2q, B fails D over (`Open { S2, writer: B }`, v=3).
// 4. C's fresh read on B returns commit >= k_2 and every acknowledged row; each later fresh read returns a commit
//    no lower than the previous one.
// 5. A fresh read invoked on B during the failover refuses (B does not serve D yet, or `NOT_HELD`), or answers at a
//    commit >= k_2, from a quorum response received after it was invoked, all unfenced, with `commit >= target`; it
//    never answers stale.
// Must NOT happen: a fresh read on B lower than one already returned on A; an answer from a fenced keeper.
#[tokio::test(flavor = "multi_thread")]
async fn fresh_reads_never_go_backwards_across_a_failover() {
    const IDS: [i64; 4] = [1, 2, 3, 4];
    let cell = Cell::new();
    let first = cell.start_node().await.unwrap();
    let second = cell.start_node().await.unwrap();
    let db = cell.create("orders", &first).await.unwrap();
    first.put(db, &[(1, "one"), (2, "two")]).await.unwrap();
    let first_session = first.session(db).await.unwrap();
    let (k1, rows, total) = first.fresh_read(db, &IDS).await.unwrap();
    assert_eq!((rows, total), (docs(&[(1, "one"), (2, "two")]), 2));

    first.put(db, &[(3, "unread")]).await.unwrap();
    let (k2, _, total) = first.fresh_read(db, &IDS).await.unwrap();
    assert!(k2 > k1 && total == 3, "the acknowledged write commits past the first read: {k2:?} > {k1:?}");
    first.kill().await;
    drop(first_session);

    match second.fresh_read(db, &IDS).await {
        Ok((during, ..)) => assert!(during >= k2, "a fresh read during the failover never answers stale: {during:?} >= {k2:?}"),
        Err(refused) => assert!(
            refused.code == rtdb_history::attachment::errors::DATABASE_NOT_HELD
                || [rtdb_value::error::NOT_HELD, "rtdb.cell/unknown-db"].contains(&refused.code.name),
            "a node that does not serve D, or cannot confirm its head, refuses: {refused:?}",
        ),
    }
    tokio::time::sleep(MEMBER_TTL + Q * 2).await;

    let _second_session = second.session(db).await.unwrap();
    let (mut last, rows, total) = second.fresh_read(db, &IDS).await.unwrap();
    assert!(last >= k2, "the first fresh read after the failover is no lower than one already returned: {last:?} >= {k2:?}");
    assert_eq!((rows, total), (docs(&[(1, "one"), (2, "two"), (3, "unread")]), 3));
    second.put(db, &[(4, "after failover")]).await.unwrap();
    for _ in 0..3 {
        let (now, ..) = second.fresh_read(db, &IDS).await.unwrap();
        assert!(now >= last, "each later fresh read is no lower than the previous one: {now:?} >= {last:?}");
        last = now;
    }
    assert!(last > k2, "the write after the failover moves the cut");
    assert_eq!(second.agent().residency().cover_failures(), 0, "the successor's eager flush covers the killed writer's records");
    second.kill().await;
}

// A dropped parent of a live fork child.
// Setup: one cell, one node.
// Actions and assertions:
// 1. Create P, write (1,"inherited"), fork child C at P's head, write (2,"parent only") to P.
// 2. Drop P, while one keeper of its log is down: its standing is `Ended(Dropped)`, and a wake of P answers `Gone`.
// 3. One Dispose pass: P's root registry and the uploads C does not read are gone, and the pass does not settle, since
//    C still reaches the pages it inherited. C reads (1,"inherited"), then wakes and writes (3,"child").
// 4. Drop C: Dispose passes finish physical disposal of both. No uploaded object or root remains.
// Must NOT happen: the dropped name resolving; C losing a row it inherited while P's disposal is pending; P's
//    disposal finishing while C still reaches its pages.
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_parent_is_reclaimed_around_what_its_live_fork_child_still_reads() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    let session = node.session(parent).await.unwrap();
    node.put(parent, &[(1, "inherited")]).await.unwrap();
    let (child, _) = node.fork(parent, "child", None).await.unwrap();
    let before_parent_write = uploads(&cell).await;
    node.put(parent, &[(2, "parent only")]).await.unwrap();
    node.seats().held(parent).expect("the parent's session holds it").maintenance().retained_root(None).await.unwrap();
    let parent_only = uploads(&cell).await.difference(&before_parent_write).cloned().collect::<std::collections::BTreeSet<_>>();
    assert!(!parent_only.is_empty(), "the parent published objects after the child's fork");
    drop(session);
    let missed = cell.logs().holders(parent.0)[0];
    cell.logs().stop(missed);

    assert!(matches!(node.drop_db(parent, "parent").await.unwrap(), LifecycleOutcome::Dropped { .. }));
    assert!(matches!(standing(&node, parent).await, Standing::Ended(TerminalDecision::Dropped { .. })),
        "a drop ends the database terminally, with no memo");
    assert!(node.registers().control_records().name(&node.pool(), "parent").await.unwrap().and_then(|n| n.value.serving()).is_none(), "the dropped name binds nothing");
    assert_eq!(node.wake(parent).await.unwrap(), Verdict::Gone, "a read of the ended database is refused");
    let dropped = uploads(&cell).await;

    assert!(node.dispose_due().await.unwrap().is_empty(), "the parent's disposal waits on what its child reads");
    let objects = cell.objects();
    let disposal = CollectionRecords::new(&objects);
    assert!(disposal.disposal_settled(parent.0).await.unwrap().is_none(), "the live child still pins the parent");
    let left = uploads(&cell).await;
    assert!(left.is_subset(&dropped) && left.is_disjoint(&parent_only),
        "the pass collects the parent's new uploads: {:?}. {}", left.intersection(&parent_only).collect::<Vec<_>>(),
        storage_disposal_state(&cell, &node, parent).await);
    assert!(under(&cell, &format!("collection/roots/{}", parent.0.simple())).await.is_empty(), "the parent's roots are deregistered");
    assert_eq!(written(&node, child).await, docs(&[(1, "inherited")]), "the child keeps what it inherited");
    node.put(child, &[(3, "child")]).await.unwrap();
    assert_eq!(written(&node, child).await, docs(&[(1, "inherited"), (3, "child")]));

    assert!(matches!(node.drop_db(child, "child").await.unwrap(), LifecycleOutcome::Dropped { .. }));
    // One keeper never heard the drop, so the ended parent is not forgotten and its row names what is owed.
    for _ in 0..100 {
        if disposal.log_retirement(parent.0).await.unwrap().is_owed() { break; }
        node.dispose_due().await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    for _ in 0..3 { node.dispose_due().await.unwrap(); }
    assert!(disposal.log_retirement(parent.0).await.unwrap().is_owed(), "the stopped keeper still owes the parent's log");
    assert!(disposal.disposal_settled(parent.0).await.unwrap().is_none(), "a keeper still stores the parent's log");
    cell.logs().restart(missed);
    wait_for_storage_disposal(&cell, &node, &[parent, child]).await;
    assert!(cell.logs().holders(parent.0).is_empty(), "no keeper stores the ended parent's log");
    for db in [parent, child] {
        assert!(disposal.log_retirement(db.0).await.unwrap().is_gone(), "the permanent row says that the log is gone");
        for prefix in [format!("db/{}/", db.0),
            format!("collection/roots/{}", db.0.simple()), format!("~rtdb-v1/{}/", db.0.simple()),
            format!("lineage/{}/", db.0.simple()), format!("collection/claims/{}/", db.0.simple()), format!("collection/retired/{}/", db.0.simple())] {
            let left: Vec<String> = under(&cell, &prefix).await.into_iter().filter(|key| !permanent_lineage(key, db)).collect();
            assert_eq!(left, Vec::<String>::new(), "nothing remains under {prefix}");
        }
    }
    assert!(uploads(&cell).await.is_empty(), "no uploaded object outlives the family");
    node.kill().await;
}

/// Ends the frozen `db` as its owner does: the order names the frozen writer and the current revision.
async fn drop_frozen(
    node: &Node, db: Db, name: &str, writer_epoch: u64,
) -> rtdb_value::error::Result<LifecycleOutcome> {
    drop_frozen_saying(node, db, name, writer_epoch, false).await
}

/// [`drop_frozen`], where the order also says whether the owner counters that `db` still owes are `abandoned`.
async fn drop_frozen_saying(
    node: &Node, db: Db, name: &str, writer_epoch: u64, abandoned: bool,
) -> rtdb_value::error::Result<LifecycleOutcome> {
    use rtdb_cell_registers::records::{DropCounters, DropBasis, DropOrigin, DropRecord};

    let record = DropRecord {
        admitted_at_micros: None, unreadable_by_micros: now_micros() + 60_000_000,
        counters: DropCounters::ordered(abandoned), origin: DropOrigin { scope_epoch: Some(writer_epoch), ..DropOrigin::default() },
        basis: DropBasis::Ordered { expected_version: observed(node, db).await.version() },
    };
    node.acts().drop_database(db, &DatabaseName::parse(name)?, record, rtdb_cell::lifecycle::desk::DropScope::Ordinary).await
}

/// Suspends `db` at the writer epoch that serves it, which the answer names.
async fn freeze(node: &Node, db: Db, retry: u8) -> (u64, rtdb_cell_registers::standing::SuspensionCut) {
    let writer_epoch = node.serving_scope(db).await.unwrap().r#ref.writer_epoch;
    let id = SuspensionId {
        database_id: db.0, writer_epoch, retry_key: vec![retry; 16], began_by: rtdb_cell_registers::standing::SuspensionParty::caller("owner"),
    };
    let LifecycleOutcome::Suspended { cut, .. } = node.suspend(db, id).await.unwrap() else { panic!("expected a suspension") };
    (writer_epoch, cut)
}

// What the caller of a lifecycle order hears when its cut or its suspension is not the one that stands.
// Actions and assertions:
// 1. A terminal seal past the head tells the head.
// 2. A suspension, a resume and a terminal seal that name another suspension than the standing one tell its scope and its fence.
// 3. A resume at another cut tells the head and the standing suspension, and one at the told head succeeds.
#[tokio::test(flavor = "multi_thread")]
async fn an_order_at_another_cut_or_suspension_tells_its_caller_what_stands() {
    use rtdb_adapter_api::{v1::tables::Reason, status::reason_for_anomaly};
    use rtdb_cell_registers::standing::{ReceiptKey, ResumeOrder, ResumeTarget, SuspensionParty};
    use rtdb_storage_encoding::coord::TerminalCut;

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let db = cell.create("told", &node).await.unwrap();
    node.put(db, &[(1, "kept")]).await.unwrap();
    let past = TerminalCut { position: u64::MAX, time_micros: None };
    let seal = || seal_terminal(&node, db, Db(uuid::Uuid::from_u128(1)), past, 0);

    let Reason::HeadMoved(moved) = reason_for_anomaly(&seal().await.unwrap_err()) else { panic!("the seal is past the head") };
    assert_eq!(moved.head.map(|head| head.database_id.to_vec()), Some(db.0.as_bytes().to_vec()));
    assert!(moved.held.is_none());

    let (epoch, cut) = freeze(&node, db, 1).await;
    let records = node.registers().control_records();
    let _ = records.receipt_watermarks().create(&records.receipt_watermark_key(&node.pool()).unwrap(), &1).await.unwrap();
    let target = |retry| ResumeTarget { writer_epoch: epoch, retry_key: vec![retry; 16], by: SuspensionParty::caller("owner") };
    let order = || ResumeOrder {
        key: ReceiptKey { issued_at_millis: 1, principal: "owner".into(), key: "resume".into() }, fingerprint: [3; 32], retry_key: vec![3; 16],
    };
    let frozen_at = cut.told();
    let other = SuspensionId { database_id: db.0, writer_epoch: epoch, retry_key: vec![2; 16], began_by: SuspensionParty::caller("owner") };
    for refused in [
        node.suspend(db, other).await.unwrap_err(),
        node.acts().resume(db, &target(2), frozen_at, order()).await.unwrap_err(),
        seal().await.unwrap_err(),
    ] {
        let Reason::Suspended(told) = reason_for_anomaly(&refused) else { panic!("{refused:?}") };
        let scope = told.scope.expect("the suspended scope");
        assert_eq!((scope.pool.as_str(), scope.r#ref.unwrap().writer_epoch), (node.pool().as_str(), epoch));
        assert_eq!(told.fence_cut.map(|fence| (fence.position, fence.time_micros)), Some((Some(cut.cut_version.0), cut.time_micros)));
    }

    let refused = node.acts().resume(db, &target(1), past, order()).await.unwrap_err();
    let Reason::HeadMoved(moved) = reason_for_anomaly(&refused) else { panic!("{refused:?}") };
    let held = moved.held.expect("the standing suspension");
    assert_eq!((held.retry_key.to_vec(), held.scope.unwrap().r#ref.unwrap().writer_epoch), (vec![1; 16], epoch));
    let head = moved.head.expect("the head that stands");
    let told = TerminalCut { position: head.position.unwrap(), time_micros: head.time_micros };
    assert!(matches!(node.acts().resume(db, &target(1), told, order()).await.unwrap(), LifecycleOutcome::Resumed { .. }));
    node.kill().await;
}

// A living fork whose parent is dropped first, as an owner that deletes the whole family orders it.
// Actions and assertions:
// 1. The parent is frozen and dropped by its writer. Its disposal waits while the fork lives.
// 2. The fork is read and written, frozen, resumed, written, and frozen again.
// 3. A drop of the fork that names the writer of the first suspension is refused. One that names the frozen writer ends it.
// 4. Both are disposed of, and no uploaded object is left.
#[tokio::test(flavor = "multi_thread")]
async fn a_fork_of_a_dropped_parent_is_frozen_resumed_and_dropped_by_its_writer() {
    use rtdb_cell_registers::{standing::{ReceiptKey, ResumeOrder, ResumeTarget, SuspensionParty}};

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    let (position, _) = node.put_recorded(parent, &[(1, "inherited")]).await.unwrap();
    let (child, _) = node.fork(parent, "child", None).await.unwrap();
    node.put(parent, &[(2, "parent only")]).await.unwrap();

    let (parent_writer, _) = freeze(&node, parent, 1).await;
    let ended = drop_frozen(&node, parent, "parent", parent_writer).await.unwrap();
    assert!(matches!(ended, LifecycleOutcome::Dropped { database, .. } if database == parent));
    node.dispose_due().await.unwrap();
    let objects = cell.objects();
    let disposal = CollectionRecords::new(&objects);
    assert!(disposal.disposal_settled(parent.0).await.unwrap().is_none(), "the living fork holds the parent's disposal");

    assert_eq!(written(&node, child).await, docs(&[(1, "inherited")]));
    node.put(child, &[(3, "after the drop")]).await.unwrap();
    let (first_writer, cut) = freeze(&node, child, 2).await;

    // No desk keeps the receipt of this resume, so its key has to count as expired.
    let records = node.registers().control_records();
    let _ = records.receipt_watermarks().create(&records.receipt_watermark_key(&node.pool()).unwrap(), &1).await.unwrap();
    let suspension = ResumeTarget { writer_epoch: first_writer, retry_key: vec![2; 16], by: SuspensionParty::caller("owner") };
    let order = ResumeOrder {
        key: ReceiptKey { issued_at_millis: 1, principal: "owner".into(), key: "resume".into() }, fingerprint: [3; 32], retry_key: vec![3; 16],
    };
    let frozen_at = cut.told();
    assert!(matches!(node.acts().resume(child, &suspension, frozen_at, order).await.unwrap(), LifecycleOutcome::Resumed { .. }));
    node.put(child, &[(4, "after the resume")]).await.unwrap();
    assert_eq!(written(&node, child).await, docs(&[(1, "inherited"), (3, "after the drop"), (4, "after the resume")]));

    let (writer, _) = freeze(&node, child, 4).await;
    assert!(writer > first_writer);
    assert_eq!(drop_frozen(&node, child, "child", first_writer).await.unwrap_err().code, rtdb_writer::errors::WRITER_EPOCH_STALE);
    assert!(disposal.disposal_settled(parent.0).await.unwrap().is_none());
    let ended = drop_frozen(&node, child, "child", writer).await.unwrap();
    assert!(matches!(ended, LifecycleOutcome::Dropped { database, .. } if database == child));

    wait_for_storage_disposal(&cell, &node, &[parent, child]).await;
    assert!(uploads(&cell).await.is_empty(), "no uploaded object outlives the family");
    node.kill().await;
}

// A hold that is committed between two suspensions.
// Actions and assertions:
// 1. The database is suspended, resumed, written and suspended again.
// 2. A drop with the first fence is refused under the first epoch and under the second. One with the second fence ends it.
// 3. Before that, a read of the suspended head shows the later commit, also while a writer is seated to erase.
// Must NOT happen: a drop decided over the first suspension that ends what was committed after it.
#[tokio::test(flavor = "multi_thread")]
async fn a_drop_decided_before_a_resume_ends_nothing_that_was_committed_after_it() {
    use rtdb_cell::agent::residency::WakeKind;
    use rtdb_cell_registers::{standing::{ReceiptKey, ResumeOrder, ResumeTarget, SuspensionParty}};
    use rtdb_storage_encoding::coord::DatabaseId;

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let db = cell.create("held", &node).await.unwrap();
    let id = DatabaseId::from(db.0);
    node.put(db, &[(1, "before")]).await.unwrap();
    let (first_writer, first) = freeze(&node, db, 1).await;
    let records = node.registers().control_records();
    let _ = records.receipt_watermarks().create(&records.receipt_watermark_key(&node.pool()).unwrap(), &1).await.unwrap();
    let target = ResumeTarget { writer_epoch: first_writer, retry_key: vec![1; 16], by: SuspensionParty::caller("owner") };
    let order = ResumeOrder {
        key: ReceiptKey { issued_at_millis: 1, principal: "owner".into(), key: "resume".into() }, fingerprint: [3; 32], retry_key: vec![3; 16],
    };
    let frozen_at = first.told();
    assert!(matches!(node.acts().resume(db, &target, frozen_at, order).await.unwrap(), LifecycleOutcome::Resumed { .. }));
    let (hold, _) = node.put_recorded(db, &[(2, "hold")]).await.unwrap();
    let (writer, _) = freeze(&node, db, 2).await;

    let reads = node.agent().residency().reads();
    let (_, parked) = reads.suspended_read(id).await.unwrap();
    assert!(parked.cut().basis.position() >= hold);
    let (_, seat) = node.agent().residency().wake(id, WakeKind::Erasure).await.unwrap();
    let (_, beside) = reads.suspended_read(id).await.unwrap();
    assert!(beside.cut().basis.position() >= parked.cut().basis.position());
    drop(seat);

    let refused = drop_frozen(&node, db, "held", first_writer).await.unwrap_err();
    assert_eq!(refused.code, rtdb_writer::errors::WRITER_EPOCH_STALE);
    assert!(matches!(drop_frozen(&node, db, "held", writer).await.unwrap(), LifecycleOutcome::Dropped { .. }));
    node.kill().await;
}

/// Loses what certifies the last commits of the parked `db`: its newest root object and the index of its archived log.
async fn uncertify(cell: &Cell, db: Db, end: u64) {
    let mut lost = 0;
    for (key, root) in rtdb_fold_persisted::durable_roots::root_objects(cell.objects().as_ref(), db.0).await.unwrap() {
        if matches!(root, Ok(ColdRoot::Root(root)) if root.through.0 == end) {
            cell.lose(&key).await;
            lost += 1;
        }
    }
    assert!(lost > 0, "the park wrote a root through the end");
    let archive = rtdb_reclaim_ledger::receipt_seals::prefix(support::DOMAIN, db.0).unwrap();
    cell.lose(&archive.object("manifest").unwrap()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn deleting_a_restored_original_leaves_each_fork_writable_until_its_own_delete() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    let (first, _) = node.put_recorded(parent, &[(1, "kept")]).await.unwrap();
    node.put(parent, &[(2, "undone")]).await.unwrap();
    let (branch, _) = node.fork(parent, "branch", None).await.unwrap();
    let (copy, _) = node.fork(parent, "copy", None).await.unwrap();
    node.restore(parent, first, None).await.unwrap();
    node.put(parent, &[(3, "after the restore")]).await.unwrap();

    let (writer, _) = freeze(&node, parent, 1).await;
    drop_frozen(&node, parent, "parent", writer).await.unwrap();
    for (fork, name) in [(branch, "branch"), (copy, "copy")] {
        node.put(fork, &[(4, name)]).await.unwrap();
        let (writer, cut) = freeze(&node, fork, 2).await;
        uncertify(&cell, fork, cut.head_position).await;
        drop_frozen(&node, fork, name, writer).await.unwrap();
    }
    wait_for_storage_disposal(&cell, &node, &[parent, branch, copy]).await;
    node.kill().await;
}

// A fork that was prepared and never attached, whose parent is dropped.
// Actions and assertions:
// 1. The list of forks, read after the drop, names the fork and can no longer grow. The parent's disposal waits for the fork.
// 2. The fork is discarded without its parent, and a repeat has the same answer.
// 3. The list shows no living fork, and both databases are disposed of.
// A fork attempt that stopped before its link, resumed at every stage of its parent's disposal.
// Setup: one cell, one node, a parked parent dropped with nothing linked to it. Each disposal pass is a cut at which the
//    disposing node can stop, since the next pass reads everything again.
// Actions and assertions, with 0, 1, 2 and 4 passes before the late link:
// 1. The link is admitted and the parent stays: its id is not spent, its family record and lineage secret remain and no
//    receipt is written, however many passes follow. Or the link is refused as unlinked.
// 2. Once the late child ends, the disposal finishes.
// 3. A create attempt of the parent that slept through all of it is refused and leaves nothing.
// Must NOT happen: the parent's secret destroyed under an admitted child; a refused child counted by the parent.
#[tokio::test(flavor = "multi_thread")]
async fn a_late_fork_holds_its_parents_disposal_or_is_refused_at_every_pass() {
    use rtdb_unit_store::{lineage, birth_records};

    for passes in [0, 1, 2, 4] {
        let cell = Cell::new();
        let node = cell.start_node().await.unwrap();
        let parent = cell.create("parent", &node).await.unwrap();
        let (cut, _) = node.put_recorded(parent, &[(1, "inherited")]).await.unwrap();
        assert!(matches!(node.drop_db(parent, "parent").await.unwrap(), LifecycleOutcome::Dropped { .. }));
        for _ in 0..passes { node.dispose_due().await.unwrap(); }

        let objects = cell.objects();
        let disposal = CollectionRecords::new(&objects);
        let late = Db(uuid::Uuid::new_v4());
        match lineage::record_child(&objects, parent.0, late.0, rtdb_lineage::Birth::fork(cut, None, None), None, rtdb_lineage::BornOn::default()).await {
            Ok(()) => {
                for _ in 0..4 { node.dispose_due().await.unwrap(); }
                let held = lineage::lineage(&objects, parent.0).await.unwrap();
                assert!(held.has_live_children() && !held.birth_refused(), "{passes} passes: the late child holds the id");
                assert!(birth_records::has_birth(&objects, parent.0).await.unwrap(), "{passes} passes: the family record stays");
                assert!(disposal.disposal_settled(parent.0).await.unwrap().is_none(), "{passes} passes: no receipt over a live child");
            }
            Err(refused) => {
                assert_eq!(refused.code, rtdb_unit_contract::errors::LINEAGE_UNLINKED, "{passes} passes");
                assert!(!lineage::has_child(&objects, parent.0, late.0).await.unwrap(), "{passes} passes: a refused child is not linked");
            }
        }
        lineage::remove(&objects, late.0).await.unwrap();
        wait_for_storage_disposal(&cell, &node, &[parent]).await;

        let cold = rtdb_fold_persisted::durable_roots::ColdImage::empty(
            rtdb_fold_contract::head::DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])),
        ).unwrap();
        let refused = rtdb_fold_persisted::durable_roots::put_birth_root(&objects, parent.0, &cold, None).await.unwrap_err();
        assert_eq!(refused.code, rtdb_unit_contract::errors::LINEAGE_UNLINKED, "{passes} passes: an ended id is not born again");
        assert_eq!(under(&cell, &format!("db/{}/", parent.0)).await, Vec::<String>::new());
        assert!(!birth_records::has_birth(&objects, parent.0).await.unwrap(), "{passes} passes");
        node.kill().await;
    }
}

// A list of forks that says `never` is final, also for a birth that was ordered before the Drop and stopped before it judged
// its parent. A Restore that keeps the undone head bears that fork in one step, and a declared loss bears its successor.
// Setup: one parked parent. One attempt stops before it opens its edge, and one between its edge and its judgment.
// Actions and assertions: the parent is dropped and listed, and each attempt then goes on. It is refused and bears nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_birth_that_stalled_over_the_drop_of_its_parent_bears_nothing() {
    use rtdb_cell::lifecycle::{acts::{BirthAdmission, BirthPlan}};
    use rtdb_unit_store::lineage;

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    let (position, _) = node.put_recorded(parent, &[(1, "inherited")]).await.unwrap();
    node.park(parent).await.unwrap();
    let records = node.registers().control_records();
    let source = records.require_rebuildable(
        &rtdb_cell_registers::records::Cell::new(support::CELL), parent,
    ).await.unwrap();
    let kept = BirthPlan::Forked { parent: source.clone(), cut_position: position, window: None };
    let successor = BirthPlan::LossSuccessor {
        lost: source, window: rtdb_fold_contract::head::DEFAULT_HISTORY_WINDOW,
        evidence: LossEvidence {
            keepers: vec![1, 2], terminated: vec!["i-keeper-a".into()], statement: "terminated".into(), confirmed: true,
        },
    };
    let mut attempts = Vec::new();
    for plan in [kept, successor] {
        for armed in [false, true] {
            let child = Db(uuid::Uuid::new_v4());
            if armed {
                let (objects, attempt) = (cell.objects(), uuid::Uuid::new_v4());
                if matches!(plan, BirthPlan::Forked { .. }) {
                    lineage::open_birth_edge(&objects, parent.0, child.0, now_micros(), attempt, i64::MAX, None).await.unwrap();
                } else {
                    lineage::open_loss_edge(&objects, parent.0, child.0, now_micros(), attempt, i64::MAX).await.unwrap();
                }
            }
            attempts.push((child, armed, plan.clone()));
        }
    }
    assert!(matches!(node.drop_db(parent, "parent").await.unwrap(), LifecycleOutcome::Dropped { .. }));
    let terms = || rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]));
    for (child, _, plan) in attempts {
        let refused = node.seats().birth(child, &plan, terms(), BirthAdmission::Replay).await.unwrap_err();
        assert_eq!(refused.code.name, rtdb_value::error::GONE, "{refused:?}");
        let id = rtdb_storage_encoding::coord::DatabaseId::from(child.0);
        assert!(node.log().log.state(id).await.unwrap().is_none());
        assert!(records.read_standing(node.acts().cell(), child).await.unwrap().is_none());
        assert!(!lineage::has_child(&cell.objects(), parent.0, child.0).await.unwrap());
    }
    node.kill().await;
}

// A fork whose parent was dropped, retried under one child id until the parent's disposal closes it, and after.
// Setup: one cell, one parked parent, dropped, with an exact cut to fork. Another attempt under the same child id opened its
//    edge before the disposal and stalled.
// Actions and assertions:
// 1. While the parent still opens edges, the refusal is that of one attempt and the child's head slot stays free.
// 2. Once it opens none, the answer is that the id is spent, and the head slot holds an unborn fence.
// 3. A retry, a replay and a new node after a crash say the same.
// 4. The stalled attempt links and still gets no head. The disposals of both databases finish and spend the id.
/// The last position of the ended `db`.
async fn ended_at(node: &Node, db: Db) -> u64 {
    let Standing::Ended(decision) = standing(node, db).await else { panic!("{db} did not end") };
    end_position(&decision)
}

async fn wait_for_storage_disposal(cell: &Cell, node: &Node, databases: &[Db]) {
    let objects = cell.objects();
    let disposal = CollectionRecords::new(&objects);
    let mut pending = databases.to_vec();
    // Poll for evidence. The test timeout says nothing about when a checkpoint completes.
    for _ in 0..700 {
        node.dispose_due().await.unwrap();
        let mut still_pending = Vec::new();
        for db in pending {
            if let Some(settled) = disposal.disposal_settled(db.0).await.unwrap() {
                assert_eq!(settled.end, ended_at(node, db).await, "disposal names the selected End");
            } else {
                still_pending.push(db);
            }
        }
        if still_pending.is_empty() { return; }
        pending = still_pending;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let mut states = Vec::new();
    for db in pending {
        states.push(storage_disposal_state(cell, node, db).await);
    }
    panic!("storage disposal still pending: {states:?}");
}

async fn storage_disposal_state(cell: &Cell, node: &Node, db: Db) -> String {
    let objects = cell.objects();
    let disposal = CollectionRecords::new(&objects);
    let seen = observed(node, db).await;
    let root = node.storage().newest_root(db.0).await.unwrap().map(|root| root.through);
    let archive = rtdb_reclaim_ledger::seal_archive::Archive::new(
        node.storage().store().as_ref(), node.storage().domain_name(), db.0, node.log().log.as_ref(),
    );
    let certified = archive.certified_ranges().await.unwrap();
    let roots = disposal.has_registered_root(db.0).await.unwrap();
    let final_retirement = disposal.has_final_retirement(db.0).await.unwrap();
    let tombstones = disposal.tombstones(db.0).await.unwrap().len();
    let lineage = rtdb_unit_store::lineage::lineage(&objects, db.0).await.unwrap();
    let edges = !lineage.edges.is_empty();
    let children = lineage.has_live_children();
    let pending_child = lineage.has_pending_child_edit();
    let retirement = disposal.log_retirement(db.0).await.unwrap();
    format!("{db}: {:?} at {:?}, newest root {root:?}, archive {certified:?}, registered roots {roots}, final retirement {final_retirement}, {tombstones} tombstones, open fork edges {edges}, live children {children}, pending child edit {pending_child}, log retirement {retirement:?}", seen.standing, seen.log)
}

/// A finished disposal keeps the spent id, so it is never born again, and the custody pages an erase follows.
fn permanent_lineage(key: &str, db: Db) -> bool {
    key.strip_prefix(&format!("lineage/{}/", db.0.simple())).is_some_and(|rest| rest == "manifest" || rest.starts_with("history/"))
}

async fn under(cell: &Cell, prefix: &str) -> Vec<String> {
    cell.objects().list(None).await.unwrap().into_iter().map(|object| object.key.to_string())
        .filter(|key| key.starts_with(prefix)).collect()
}

async fn uploads(cell: &Cell) -> std::collections::BTreeSet<String> {
    under(cell, "~objects/").await.into_iter().collect()
}

/// Refuses unless `kept`, the seal of a terminal cut, proves the log of `db` up to `at`.
fn kept_seal(node: &Node, db: Db, kept: Option<rtdb_cell_registers::standing::KeptSeal>, at: u64) {
    kept.expect("a kept seal").opened(node.log().log.as_ref(), db, Lsn(at)).unwrap();
}

async fn seal_terminal(
    node: &Node,
    db: Db,
    successor: Db,
    expected: rtdb_storage_encoding::coord::TerminalCut,
    retain_for: u64,
) -> rtdb_value::error::Result<LifecycleOutcome> {
    let evidence = TerminalSealEvidenceRecord {
        database: db,
        successor: successor.0,
        cut_version: rtdb_storage_encoding::coord::Version(expected.position),
        cut_time_micros: expected.time_micros,
        capture_digest: [5; 32],
        sealed_batch: None,
        retain_for,
        retain_until_micros: None,
    };
    node.acts().seal_terminal(db, evidence).await
}

// A fork's history window.
// Setup: one cell, one node, a parent that keeps 35 days, not the default seven.
// Actions and assertions:
// 1. Fork the parent awake, parked, and through the hosted prepare: no order names a window, and each child keeps the parent's.
// 2. Fork it for a named window: that child keeps the named one.
// 3. Restore the parent and keep its undone head: the kept copy and the restored database both keep the parent's.
// Must NOT happen: a child that keeps the default window, whose history then ends before its parent's.
// A terminal seal of a database that still owes an owner counter to its receiver.
// 1. Add to a counter, park the database and fork it at its head.
// 2. Seal it in favour of the fork, which took over no counter: refused by name, and the database stands.
#[tokio::test(flavor = "multi_thread")]
async fn a_terminal_seal_is_refused_while_the_database_owes_an_owner_counter() {
    use rtdb_storage_encoding::coord::TerminalCut;

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let db = cell.create("owing", &node).await.unwrap();
    node.put(db, &[(1, "kept")]).await.unwrap();
    node.add_owner_counter(db).await.unwrap();
    node.park(db).await.unwrap();
    let through = parked_through(&node, db).await;
    let at = TerminalCut { position: through.0, time_micros: node.head_evidence(db).await.unwrap().time_micros };
    let (successor, _) = node.fork(db, "successor", Some(at.position)).await.unwrap();
    let refused = seal_terminal(&node, db, successor, at, 0).await.unwrap_err();
    assert_eq!(refused.code, rtdb_cell_registers::errors::TERMINAL_COUNTERS_PENDING);
    assert!(is_parked(&node, db).await && !is_ended(&node, db).await, "nothing ended");
    node.kill().await;
}

// The ordered drop of a suspended database that owes an owner counter.
// 1. Add to a counter and suspend the database.
// 2. Order its drop over that suspension: refused by name, and the database stands.
// 3. The suspension carries no mark of the refused drop, so its caller can resume the database.
#[tokio::test(flavor = "multi_thread")]
async fn a_drop_is_refused_while_the_database_owes_an_owner_counter() {
    use rtdb_cell_registers::{standing::{ReceiptKey, ResumeOrder, ResumeTarget, SuspensionParty}};

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let db = cell.create("owing", &node).await.unwrap();
    node.put(db, &[(1, "kept")]).await.unwrap();
    node.add_owner_counter(db).await.unwrap();
    let (writer_epoch, frozen) = freeze(&node, db, 1).await;
    let refused = drop_frozen(&node, db, "owing", writer_epoch).await.unwrap_err();
    assert_eq!(refused.code, rtdb_cell_registers::errors::TERMINAL_COUNTERS_PENDING);
    assert!(!is_ended(&node, db).await, "nothing ended");
    let records = node.registers().control_records();
    let _ = records.receipt_watermarks().create(&records.receipt_watermark_key(&node.pool()).unwrap(), &1).await.unwrap();
    let target = ResumeTarget { writer_epoch, retry_key: vec![1; 16], by: SuspensionParty::caller("owner") };
    let order = ResumeOrder {
        key: ReceiptKey { issued_at_millis: 1, principal: "owner".into(), key: "resume".into() }, fingerprint: [3; 32], retry_key: vec![3; 16],
    };
    let resumed = node.acts().resume(db, &target, frozen.told(), order).await.unwrap();
    assert!(matches!(resumed, LifecycleOutcome::Resumed { .. }), "the refused drop left no mark");
    node.kill().await;
}

// The ordered drops that an owed owner counter does not stop.
// 1. A database owes a counter, and its suspension carries the mark of a fence rebuild, so no caller can resume it. The same
//    holds after an earlier drop stopped between its mark and its end. The order gives nothing up. It ends the database.
// 2. A database owes a counter, and the order gives the owed counters up. It ends the database.
// Each answer says that one counter was lost, and a repeated order says the same.
#[tokio::test(flavor = "multi_thread")]
async fn a_drop_reports_the_owed_counters_where_nobody_can_settle_them_or_its_order_gives_them_up() {
    use rtdb_cell_registers::{standing::SuspensionParty};

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    for (name, abandoned) in [("marked", false), ("given-up", true)] {
        let db = cell.create(name, &node).await.unwrap();
        node.put(db, &[(1, "kept")]).await.unwrap();
        node.add_owner_counter(db).await.unwrap();
        let writer_epoch = node.serving_scope(db).await.unwrap().r#ref.writer_epoch;
        let began_by = if abandoned { SuspensionParty::caller("owner") } else {
            SuspensionParty::Control { principal: "control.fence-rebuild.1".into() }
        };
        node.suspend(db, SuspensionId { database_id: db.0, writer_epoch, retry_key: vec![1; 16], began_by }).await.unwrap();
        for _ in 0..2 {
            let ended = drop_frozen_saying(&node, db, name, writer_epoch, abandoned).await.unwrap();
            let LifecycleOutcome::Dropped { database, record, .. } = ended else { panic!("dropped: {ended:?}") };
            assert_eq!((database, record.counters.lost), (db, Some(1)), "{name}");
        }
        assert!(is_ended(&node, db).await, "{name}");
    }
    node.kill().await;
}

// The packet that a terminal seal keeps of its final cut, parked and awake.
#[tokio::test(flavor = "multi_thread")]
async fn a_terminal_seal_of_a_parked_or_awake_database_carries_the_packet_at_its_final_cut() {
    use rtdb_storage_encoding::coord::TerminalCut;

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parked = cell.create("parked", &node).await.unwrap();
    node.put(parked, &[(1, "kept")]).await.unwrap();
    node.park(parked).await.unwrap();
    let through = parked_through(&node, parked).await;
    let at = TerminalCut { position: through.0, time_micros: node.head_evidence(parked).await.unwrap().time_micros };
    let (successor, _) = node.fork(parked, "successor", Some(at.position)).await.unwrap();
    let outcome = seal_terminal(&node, parked, successor, at, 0).await.unwrap();
    assert!(matches!(outcome, LifecycleOutcome::TerminalSealed { database, .. } if database == parked));
    assert!(matches!(standing(&node, parked).await, Standing::Ended(TerminalDecision::Sealed { .. })));
    let LifecycleReadAnswer::Terminal(TerminalReplay::Sealed { evidence, .. }) =
        node.acts().read(LifecycleRead::ReplayTerminal { db: parked }).await.unwrap()
    else { panic!("expected replayed sealed terminal") };
    kept_seal(&node, parked, evidence.sealed_batch, through.0);

    let awake = cell.create("awake", &node).await.unwrap();
    let awake_session = node.session(awake).await.unwrap();
    node.put(awake, &[(1, "written")]).await.unwrap();
    let stranger = Db(uuid::Uuid::new_v4());
    let moved = seal_terminal(&node, awake, stranger, TerminalCut { position: u64::MAX, time_micros: None }, 0).await.unwrap_err();
    assert_eq!(moved.code.name, rtdb_value::error::HEAD_MOVED);
    drop(awake_session);
    node.park(awake).await.unwrap();
    let awake_end = parked_through(&node, awake).await;
    let awake_cut = TerminalCut { position: awake_end.0, time_micros: node.head_evidence(awake).await.unwrap().time_micros };
    let (successor, _) = node.fork(awake, "awakesuccessor", Some(awake_cut.position)).await.unwrap();
    let outcome = seal_terminal(&node, awake, successor, awake_cut, 0).await.unwrap();
    assert!(matches!(outcome, LifecycleOutcome::TerminalSealed { database, .. } if database == awake));
    let LifecycleReadAnswer::Terminal(TerminalReplay::Sealed { evidence, .. }) =
        node.acts().read(LifecycleRead::ReplayTerminal { db: awake }).await.unwrap()
    else { panic!("expected replayed sealed terminal") };
    kept_seal(&node, awake, evidence.sealed_batch, awake_end.0);
    node.kill().await;
}

// A fork whose birth stopped before any writer opened it holds no record of its own, so no seal can prove its inherited cut.
// Actions and assertions:
// 1. An order at the inherited cut is refused with the head that stands, and so is its repeat. The database lives.
// 2. An order at that head, over a fork of it, ends the database with the packet that holds its cut.
#[tokio::test(flavor = "multi_thread")]
async fn a_fork_that_no_writer_opened_ends_at_the_head_that_the_refused_order_was_told() {
    use rtdb_cell::lifecycle::acts::{BirthAdmission, BirthPlan};
    use rtdb_cell_registers::records::NamedRecord;
    use rtdb_storage_encoding::coord::TerminalCut;

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    let (version, time) = node.put_recorded(parent, &[(1, "inherited")]).await.unwrap();
    node.park(parent).await.unwrap();
    let (records, cell_name) = (node.registers().control_records(), rtdb_cell_registers::records::Cell::new(support::CELL));
    let unopened = Db(uuid::Uuid::new_v4());
    records.create_named(&cell_name, unopened, &NamedRecord {
        birth_access: Some(rtdb_history::attachment::tenant_access::TenantAccess::Open),
        ..NamedRecord::new("unopened", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
    }).await.unwrap();
    let source = records.require_rebuildable(&cell_name, parent).await.unwrap();
    let (terms, seed) = records.birth_terms(&cell_name, unopened).await.unwrap();
    let born = node.seats().birth(unopened, &BirthPlan::Forked {
        parent: source, cut_position: version, window: None,
    }, terms.signed(seed.salt()), BirthAdmission::Fresh).await.unwrap();
    assert!(born.birth_bytes.is_empty(), "no writer signed the birth");

    let inherited = TerminalCut { position: version, time_micros: Some(time) };
    let told = async || {
        let refused = seal_terminal(&node, unopened, Db(uuid::Uuid::from_u128(9)), inherited, 0).await.unwrap_err();
        let stands = refused.moved_head().expect("the refusal tells the head that stands");
        assert!(stands.position > version);
        assert!(!is_ended(&node, unopened).await);
        stands
    };
    told().await;
    node.park(unopened).await.unwrap();
    let stands = told().await;
    let cut = TerminalCut { position: stands.position, time_micros: stands.time_micros };
    let (successor, _) = node.fork(unopened, "successor", Some(cut.position)).await.unwrap();
    assert!(matches!(seal_terminal(&node, unopened, successor, cut, 0).await.unwrap(), LifecycleOutcome::TerminalSealed { .. }));
    let LifecycleReadAnswer::Terminal(TerminalReplay::Sealed { evidence, .. }) =
        node.acts().read(LifecycleRead::ReplayTerminal { db: unopened }).await.unwrap()
    else { panic!("expected replayed sealed terminal") };
    kept_seal(&node, unopened, evidence.sealed_batch, ended_at(&node, unopened).await);
    node.kill().await;
}

// A split of a parent that RTDB kept writing to after the closing cut.
// Setup: one cell, one node, a parent with rows at two places and a closing write at L.
// Actions and assertions:
// 1. Fork both halves at L while the parent stays awake, and seal the parent over them: its own park moves the head past L,
//    and the split still ends, with the exact seal of the batch at L in its evidence.
// 2. The same with a write after L: refused as a moved head, since neither child has it.
// 3. The same where the parent still owes an owner counter from before L: refused, since no child would deliver it.
// Must NOT happen: an end without a seal, an end over a write that no child has, or a counter that nobody owes any more.
#[tokio::test(flavor = "multi_thread")]
async fn a_terminal_seal_at_a_restore_marker_accepts_the_cap_reported_by_heads() {
    seal_at_restore_marker(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_terminal_seal_after_pool_adoption_accepts_the_restore_cap_reported_by_heads() {
    seal_at_restore_marker(true).await;
}

async fn seal_at_restore_marker(move_to_another_pool: bool) {
    use rtdb_cell::head_evidence::ConfirmedKind;
    use rtdb_storage_encoding::coord::TerminalCut;

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    let (position, cap) = node.put_recorded(parent, &[(1, "kept")]).await.unwrap();
    let (_, undone_time) = node.put_recorded(parent, &[(1, "undone")]).await.unwrap();
    assert!(undone_time > cap);

    let to = TerminalCut { position, time_micros: Some(cap) };
    let receipt = node.restore(parent, to.position, None).await.unwrap().unwrap();
    let marker = receipt.restored.unwrap();
    let marker_at = marker.marker_lsn().unwrap().0;
    let observed = node.head_evidence(parent).await.unwrap();
    assert!(matches!(observed.kind, ConfirmedKind::Parked { .. }));
    assert_eq!(observed.position, marker_at);
    assert_eq!(observed.time_micros, Some(cap));

    let destination = if move_to_another_pool {
        let destination = cell.start_node_in(OTHER_POOL).await.unwrap();
        cell.move_to(parent, "parent", &destination).await.unwrap();
        Some(destination)
    } else {
        None
    };
    let serving = destination.as_ref().unwrap_or(&node);
    let observed = serving.head_evidence(parent).await.unwrap();
    assert!(matches!(observed.kind, ConfirmedKind::Parked { .. }));
    assert_eq!(observed.position, marker_at);
    assert_eq!(observed.time_micros, Some(cap));

    let (successor, _) = serving.fork(parent, "successor", Some(marker.mark.at.0)).await.unwrap();
    let expected = TerminalCut { position: observed.position, time_micros: observed.time_micros };
    let stale = TerminalCut { position: expected.position + 1, ..expected };
    assert_eq!(seal_terminal(serving, parent, successor, stale, 0).await.unwrap_err().code.name, rtdb_value::error::HEAD_MOVED);
    let sealed = seal_terminal(serving, parent, successor, expected, 0).await.unwrap();
    assert!(matches!(sealed, LifecycleOutcome::TerminalSealed { database, end_position, .. } if database == parent && end_position == expected.position));
    if let Some(destination) = destination { destination.kill().await; }
    node.kill().await;
}

/// A park keeps the epoch of the writer that parked. The caller names that epoch, and its suspension freezes the parked database
/// without waking it.
#[tokio::test(flavor = "multi_thread")]
async fn a_parked_database_is_suspended_with_the_epoch_it_was_served_at() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let db = cell.create("idle", &node).await.unwrap();
    let (position, _) = node.put_recorded(db, &[(1, "kept")]).await.unwrap();
    let served = node.serving_scope(db).await.unwrap().r#ref.writer_epoch;
    node.park(db).await.unwrap();
    let parked = observed(&node, db).await;
    assert_eq!(parked.writer_epoch(), served, "a park opens no writer");

    let newer = SuspensionId { database_id: db.0, writer_epoch: parked.writer_epoch() + 1, retry_key: vec![6; 16], began_by: rtdb_cell_registers::standing::SuspensionParty::caller("owner") };
    assert_eq!(node.suspend(db, newer).await.unwrap_err().code, rtdb_writer::errors::FENCED);

    let identity = SuspensionId { database_id: db.0, writer_epoch: served, retry_key: vec![7; 16], began_by: rtdb_cell_registers::standing::SuspensionParty::caller("owner") };
    let suspended = node.suspend(db, identity.clone()).await.unwrap();
    let LifecycleOutcome::Suspended { cut, sealed, .. } = &suspended else { panic!("expected a suspension") };
    assert!(cut.head_position >= position);
    assert!(sealed.is_some(), "the fence has its exact seal");
    let frozen = observed(&node, db).await;
    assert_eq!((frozen.writer_epoch(), &frozen.log), (parked.writer_epoch(), &parked.log), "no writer was seated");
    assert_eq!(frozen.version(), cut.head_version);
    assert!(frozen.version() > parked.version());
    assert!(node.session(db).await.is_err(), "nothing serves it");
    assert_eq!(node.suspend(db, identity).await.unwrap(), suspended, "a retry has the same receipt");
    node.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_family_erase_covers_idle_members_without_waking_or_resolving_them() {
    use rtdb_database::DatabaseHandle;
    use rtdb_erasure::purge::ErasureState;
    use rtdb_erase_ledger::erase_ledger;
    use rtdb_schema::model::{ColumnDef, ColumnType, TableDef, TableName, Value};
    use rtdb_submit::submit::{EraseScope, Mutation, PutRow, Submit, Term};

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = cell.create("root", &node).await.unwrap();
    let issuer = node.session(parent).await.unwrap();
    let writer = node.agent().seats().held(parent).unwrap();
    let table = TableName::new("app", "rows").unwrap();
    let put = |id: u8| Mutation::Put {
        table: table.clone(),
        row: PutRow {
            key: rtdb_schema::model::PrimaryKey { prefix: b"home".to_vec(), suffix: vec![id] }, units: [b"unit/private".to_vec()].into(),
            valid_from: None, valid_to: None, expires: None,
            columns: [("value".to_owned(), Term::Value(Value::Binary(vec![id])))].into(),
        },
    };
    async fn submit(writer: &DatabaseHandle, retry: u8, ops: Vec<Mutation>) -> rtdb_storage_encoding::coord::Cut {
        let epoch = writer.adapter_writer().await.unwrap().epoch;
        writer.adapter_submit(epoch, [7; 32], Submit {
            blinding: None,
            database_id: rtdb_storage_encoding::coord::LogId::of(rtdb_storage_encoding::coord::DatabaseId(writer.database_id())).bytes(),
            retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual(vec![retry; 16]).unwrap(), guards: vec![], ops, within: None,
        }, None, DecisionScope::unrestricted()).await.unwrap().0.basis
    }

    submit(writer.handle(), 1, vec![Mutation::Define(TableDef {
        table: table.clone(),
        columns: vec![ColumnDef { name: "value".to_owned(), ty: ColumnType::Binary, nullable: true, backfill: None }],
        indexes: vec![], valid_mode: false.into(), expires: false,
        primary_key: vec!["_id".into()], partition_by: None,
    }), put(1)]).await;
    let (parked, _) = node.fork(parent, "parked", None).await.unwrap();
    let (suspended, _) = node.fork(parent, "suspended", None).await.unwrap();
    let parked_session = node.session(parked).await.unwrap();
    let suspended_session = node.session(suspended).await.unwrap();
    for (member, row) in [(parked, 2), (suspended, 3)] {
        let member_writer = node.agent().seats().held(member).unwrap();
        submit(member_writer.handle(), 1, vec![put(row)]).await;
    }
    node.park(parked).await.unwrap();
    drop(parked_session);
    let epoch = node.serving_scope(suspended).await.unwrap().r#ref.writer_epoch;
    let suspension = SuspensionId { database_id: suspended.0, writer_epoch: epoch, retry_key: vec![9; 16], began_by: rtdb_cell_registers::standing::SuspensionParty::caller("owner") };
    assert!(matches!(node.suspend(suspended, suspension).await.unwrap(), LifecycleOutcome::Suspended { .. }));
    drop(suspended_session);
    assert!(is_parked(&node, parked).await);
    assert!(is_parked(&node, suspended).await);

    support::pass_writes().await;
    let erased = submit(writer.handle(), 2, vec![Mutation::Erase(EraseScope { scope_keys: [b"unit/private".to_vec()].into() })]).await;
    // The issuer's erase job claims the family window and rewrites every member's files from durable roots. It wakes no member
    // and no member resolves the erase. The receipt also waits for the log frames and the images of every member, which the
    // follow-up reviews judge later and for which a parked member is woken once.
    node.checkpoint(parent).await.unwrap();
    drop(issuer);
    let reader = node.storage().recorded_reader(parent.0).await.unwrap();
    let reader = DatabaseHandle::open(std::sync::Arc::new(reader));
    let current = reader.applied_head().await.unwrap();
    let pending = reader.erase_status(erased, &current).await.unwrap();
    assert!(matches!(pending, ErasureState::Pending { family_masked: true, .. }));
    let time = node.log().log.clone();
    Collector::over(&node.collection().erasure_for(&node.storage().domain_floor()), time).run_erasures(parent.0).await.unwrap();
    assert!(is_parked(&node, parked).await, "the pass woke no member");
    assert!(is_parked(&node, suspended).await, "the pass woke no member");
    for member in [parked, suspended] {
        let resolved = erase_ledger::resolution(node.storage().store().as_ref(), node.storage().domain_name(), member.0, parent.0, erased.position())
            .await.unwrap();
        assert_eq!(resolved.last, None, "no member resolved the erase");
    }
    let evidence = rtdb_erasure::progress::EraseProgressRecords::new(node.storage().store().as_ref(), node.storage().domain_name())
        .evidence(parent.0, erased.position()).await.unwrap();
    assert!(evidence.audits.passed());
    for member in [parent, parked, suspended] {
        assert!(evidence.covered.contains_key(&member.0), "the issuer's job covers {}", member.0);
        assert!(!evidence.frames_destroyed(member.0) && !evidence.images_retired(member.0), "no pass judges the frames or the images");
    }
    assert!(matches!(reader.erase_status(erased, &current).await.unwrap(), ErasureState::Pending { family_masked: true, .. }));
    node.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_maintenance_pass_tells_the_feeds_of_an_awake_fork_of_its_parents_erase() {
    use rtdb_cell::maintenance::due_runner::FireOutcome;
    use rtdb_adapter_feeds::feeds::{ChangeImages, ChangeOrder, Changes};
    use rtdb_storage_encoding::coord::Cut;

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = cell.create("root", &node).await.unwrap();
    let (cut, _) = node.put_recorded(parent, &[(1, "inherited"), (2, "kept")]).await.unwrap();
    let (fork, _) = node.fork(parent, "fork", Some(cut)).await.unwrap();
    let awake = node.session(fork).await.unwrap();
    let (after, _) = node.put_recorded(fork, &[(3, "own")]).await.unwrap();
    let request = Changes {
        tables: Default::default(), after: Some(Cut::new(fork.0.into_bytes(), after)), until: None,
        order: ChangeOrder::Ascending, images: ChangeImages::Both, limit: 8, wait: Duration::ZERO,
    };
    let cancel = tokio_util::sync::CancellationToken::new();
    let attached = node.attached(fork).unwrap();
    assert!(attached.serving().feed().changes(request.clone(), &cancel).await.is_ok(), "nothing was erased yet");

    node.erase(parent, &[1]).await.unwrap();
    // Nothing writes, parks or moves the fork. The pass alone records the erase in it.
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let fired = node.agent().due_runner().fire_purpose(fork, &DuePurpose::ReceiptReclamation { at_micros: 0 }).await.unwrap();
            assert!(!matches!(fired, FireOutcome::Superseded | FireOutcome::Rerouted), "the fork is maintained here");
            match attached.serving().feed().changes(request.clone(), &cancel).await {
                Err(ended) => break assert_eq!(ended.code.name, "rtdb/cursor-expired"),
                Ok(_) => tokio::time::sleep(Duration::from_millis(100)).await,
            }
        }
    }).await.expect("the feed of the awake fork hears of the erase");
    assert_eq!(awake.docs(None).await.unwrap(), docs(&[(2, "kept"), (3, "own")]));
    drop(awake);
    node.kill().await;
}

// Suspended erasure through pool ingress.
#[tokio::test(flavor = "multi_thread")]
async fn two_erase_only_submits_back_to_back_on_a_parked_suspended_database_both_record() {
    use rtdb_cell::agent::{mover::AdapterOrigin, residency::WakeKind};
    use rtdb_schema::model::{ColumnDef, ColumnType, TableDef, TableName, Value};
    use rtdb_submit::submit::{Evidence, Mutation, PutRow, Submit, Term};
    use rtdb_storage_encoding::coord::{DatabaseId, LogId};
    use rtdb_value::error::Kind;

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let db = cell.create("orders", &node).await.unwrap();
    let db_id = DatabaseId::from(db.0);
    let (_, hold) = node.agent().residency().wake(db_id, WakeKind::Demand).await.unwrap();
    let hold = hold.expect("the seed submit holds the serving seat");
    let seat = node.agent().seats().held(db).unwrap();
    let writer = seat.handle();
    let writer_epoch = writer.adapter_writer().await.unwrap().epoch;
    let table = TableName::new("app", "rows").unwrap();
    let unit = |id| vec![id];
    let define = Mutation::Define(TableDef {
        table: table.clone(),
        columns: vec![ColumnDef { name: "value".into(), ty: ColumnType::Utf8, nullable: false, backfill: None }],
        indexes: vec![], valid_mode: false.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
    });
    let rows = [(1, "erased"), (2, "erased too"), (3, "kept")].into_iter().map(|(id, value)| Mutation::Put {
        table: table.clone(),
        row: PutRow {
            key: rtdb_schema::model::PrimaryKey { prefix: b"home".to_vec(), suffix: vec![id] },
            units: [unit(id)].into(), valid_from: None, valid_to: None, expires: None,
            columns: [("value".into(), Term::Value(Value::Utf8(value.into())))].into(),
        },
    });
    let (seeded, _) = writer.adapter_submit(writer_epoch, [7; 32], Submit {
        blinding: None,
        database_id: LogId::of(db_id).bytes(), retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual(vec![1; 16]).unwrap(), guards: vec![],
        ops: std::iter::once(define).chain(rows).collect(), within: None,
    }, None, DecisionScope::unrestricted()).await.unwrap();
    assert!(matches!(seeded.adapter, Some(Evidence::Applied { .. })), "the three seeded rows apply");
    let writer_epoch = node.serving_scope(db).await.unwrap().r#ref.writer_epoch;
    let identity = SuspensionId { database_id: db.0, writer_epoch, retry_key: vec![9; 16], began_by: rtdb_cell_registers::standing::SuspensionParty::caller("owner") };
    let suspended = node.suspend(db, identity).await.unwrap();
    drop(hold);
    assert!(matches!(suspended, LifecycleOutcome::Suspended { .. }));
    assert!(is_parked(&node, db).await, "the suspension parked the database");
    let parked = observed(&node, db).await.version();

    let (_, hold) = node.agent().residency().wake(db_id, WakeKind::Erasure).await.unwrap();
    let hold = hold.expect("the first erase holds the transient seat");
    for (origin, wake) in [
        (AdapterOrigin::Client { proof: rtdb_crypto::ConnectionProof::Anonymous, remote: None }, Some(WakeKind::Demand)),
        (AdapterOrigin::Relay, None),
    ] {
        let Err(refusal) = node.agent().mover().adapter_writer(db_id, origin, wake).await else {
            panic!("serving ingress must refuse a seat held for erasure");
        };
        assert!(refusal.has_detail(public::SUSPENDED));
    }
    node.erase_through_ingress(db, unit(1)).await.expect("the first erase-only submit records");
    drop(hold);
    let first = observed(&node, db).await.version();
    assert!(first > parked, "the first erase changed the standing");
    node.erase_through_ingress(db, unit(2)).await.expect("the second erase-only submit records behind it");
    let second = observed(&node, db).await.version();
    assert!(second >= first, "the second erase ran on the held erase-only seat or a fresh one");
    node.kill().await;
}

/// A name that opened a writer is opened again without the registers only while that writer stands here. Whatever takes the name
/// from its database ends the writer first, so the kept name then opens nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_kept_name_opens_its_writer_only_while_the_writer_stands() {
    use rtdb_cell::agent::residency::WakeKind;
    use rtdb_domain::tenant::{AccountIncarnation, TenantMember};
    use rtdb_history::attachment::access::AttachmentAccess;

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let other = cell.start_node_in(OTHER_POOL).await.unwrap();
    let db = cell.create("orders", &node).await.unwrap();
    let db_id = rtdb_storage_encoding::coord::DatabaseId::from(db.0);
    let mover = node.agent().mover();
    let user = Some(TenantMember::Local { subject: "alice", incarnation: AccountIncarnation::from_bytes([1; 16]) });
    let open = async |name: &str, db_id, access: AttachmentAccess| {
        let (_, hold) = node.agent().residency().wake(db_id, WakeKind::Demand).await.unwrap();
        mover.keep_name(name, access, false, &hold.expect("the wake seats the writer here")).await;
    };

    assert!(mover.named_writer("orders", user, None).is_none(), "nothing opened the name yet");
    open("orders", db_id, AttachmentAccess::Closed).await;
    assert!(mover.named_writer("orders", user, None).is_none(), "a caller without access is left to the registers");
    open("orders", db_id, AttachmentAccess::Open).await;
    assert_eq!(mover.named_writer("orders", user, None).expect("the writer stands").0, db_id);
    assert!(mover.named_writer("other", user, None).is_none(), "another name opened nothing");

    node.park(db).await.unwrap();
    assert!(mover.named_writer("orders", user, None).is_none(), "the parked writer left");
    open("orders", db_id, AttachmentAccess::Open).await;
    assert!(mover.named_writer("orders", user, None).is_some());
    node.drop_db(db, "orders").await.unwrap();
    assert!(mover.named_writer("orders", user, None).is_none(), "the drop ended the writer before it freed the name");

    let moved = cell.create("moved", &node).await.unwrap();
    open("moved", moved.0.into(), AttachmentAccess::Open).await;
    assert!(mover.named_writer("moved", user, None).is_some());
    cell.move_to(moved, "moved", &other).await.unwrap();
    assert!(mover.named_writer("moved", user, None).is_none(), "the move ended the writer before it passed the name on");
    node.kill().await;
    other.kill().await;
}

/// Asks as `node` until the other pool's membership is published, which a new pool does within its first ticks.
async fn arm_from(node: &Node, asker: Db, due: rtdb_cell::maintenance::database_dues::DatabaseDue) -> rtdb_value::error::Result<rtdb_store::register::Pool> {
    let cell = rtdb_store::register::Cell::new(support::CELL);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        match node.registers().arm_database_dues(&cell, asker, None, std::slice::from_ref(&due)).await {
            Err(_) if tokio::time::Instant::now() < deadline => tokio::time::sleep(Duration::from_millis(100)).await,
            answer => return answer,
        }
    }
}

// The four who may ask another pool for dues, and who may not.
// Setup: two pools of one node, a parent in the first and its fork moved to the second, a stranger in the second.
#[tokio::test(flavor = "multi_thread")]
async fn a_pool_arms_dues_for_the_four_who_may_ask_and_for_nobody_else() {
    use rtdb_cell::maintenance::{asked_dues::{AskedDues, AskedFollowUp, AskedWork}, database_dues::DatabaseDue, due_queue::DueKind};

    let cell = Cell::new();
    let left = cell.start_node().await.unwrap();
    let right = cell.start_node_in(OTHER_POOL).await.unwrap();
    let parent = cell.create("parent", &left).await.unwrap();
    left.put(parent, &[(1, "kept")]).await.unwrap();
    let (child, _) = left.fork(parent, "child", None).await.unwrap();
    cell.move_to(child, "child", &right).await.unwrap();
    let stranger = cell.create("stranger", &right).await.unwrap();
    let now = |node: &Node, db, kind| DatabaseDue::now(&node.pool(), db, kind, "test");
    let hold = DatabaseDue::close_holds_of(&right.pool(), parent, "test").unwrap();

    // The pool that a database left asks for the database itself.
    assert_eq!(arm_from(&left, child, now(&left, child, DueKind::Collect)).await.unwrap(), right.pool());
    // The writer of a fork asks for the erase of its ancestor. The birth of a fork of `child` asks the same way, as `child`.
    assert_eq!(arm_from(&right, child, now(&right, parent, DueKind::Erasure)).await.unwrap(), left.pool());
    // The issuer of a hold asks for the close of the standing one. No instance stands, so nothing is owed, and that is no refusal.
    assert_eq!(arm_from(&right, child, hold).await.unwrap(), left.pool());

    let ask = |database, asker, work| AskedDues { database, asker, works: vec![work] };
    let unborn = Db(uuid::Uuid::from_u128(0xdead));
    let mut refusals = Vec::new();
    for asked in [
        ask(parent, parent, AskedWork::Erase), ask(parent, stranger, AskedWork::Erase), ask(parent, unborn, AskedWork::Erase),
        ask(unborn, unborn, AskedWork::Erase), ask(unborn, child, AskedWork::CloseHold),
    ] {
        refusals.push(left.seats().arm_asked_dues(&right.pool(), &asked).await.unwrap_err());
    }
    for refusal in &refusals {
        assert_eq!((refusal.code.name, &refusal.message), (refusals[0].code.name, &refusals[0].message), "a refusal says nothing of what is here");
    }
    // An erase that this pool's ledger does not show is an error, so the asker keeps its due.
    let unwritten = ask(parent, child, AskedWork::AfterErase { position: 999, purpose: AskedFollowUp::RouterRetirement });
    assert!(left.seats().arm_asked_dues(&right.pool(), &unwritten).await.is_err());
    // A pool never asks itself, and an empty or oversized request is malformed.
    assert!(left.seats().arm_asked_dues(&left.pool(), &ask(parent, child, AskedWork::Erase)).await.is_err());
    assert!(left.seats().arm_asked_dues(&right.pool(), &AskedDues { database: parent, asker: child, works: Vec::new() }).await.is_err());

    // A request that the way back overtook finds the database elsewhere.
    cell.move_to(child, "child", &left).await.unwrap();
    assert!(right.seats().arm_asked_dues(&left.pool(), &ask(child, child, AskedWork::Collect)).await.is_err());
    assert_eq!(arm_from(&left, child, now(&left, child, DueKind::Collect)).await.unwrap(), left.pool());
    right.kill().await;
    left.kill().await;
}

mod nvme_chaos {
    use super::*;
    use bytes::Bytes;
    use rtdb_unit_contract::{ObjectKey, StorageRoot};
    use rtdb_blob::{memory::MemoryBlobStore, sha256};
    use rtdb_storage_encoding::page_layout::FIXED;
    use rtdb_unit_store::{memory::{self, WRITER_LINEAGE}, nvme_cache::{MemoryDisk, NvmeCache, NvmeFault}, unit_store::PlaintextTier};
    use rtdb_unit_contract::unit_name::stored_key;

    fn page(index: u8) -> ObjectKey {
        ObjectKey::new(format!("catalog/storm/{index:03}")).unwrap()
    }

    fn body(index: u8) -> Bytes { Bytes::from(vec![index; 4096]) }

    async fn read_page(store: &UnitStore, index: u8) {
        let expected = body(index);
        let got = store.read_object(&page(index), ObjectRead::Expecting(&sha256(&expected))).await.unwrap();
        assert_eq!(got, expected, "page {index}");
    }

    async fn scan(store: &UnitStore, pages: std::ops::Range<u8>) {
        for index in pages {
            read_page(store, index).await;
            tokio::task::yield_now().await;
        }
    }

    #[test]
    fn nvme_chaos_provider_outage_during_damaged_hit_and_slow_publication() {
        use rtdb_blob::consulted::Consulted;
        use rtdb_effects::deterministic::{
            CallFault, DeterministicEffects, FaultPlan, ProcessIdentity, Seed, SiteFilter, TraceOutcome,
        };
        use rtdb_value::error::Anomaly;

        for (seed, fault) in [(731, NvmeFault::Torn), (732, NvmeFault::Corrupt), (733, NvmeFault::ReadError)] {
            let site = |operation: &str, index| SiteFilter::for_domain("blob")
                .with_operation(operation).with_detail(stored_key(&page(index)).unwrap().to_string());
            let delay = Duration::from_millis(250);
            let machine = DeterministicEffects::new(Seed(seed), FaultPlan::empty()).unwrap();
            let effects = machine.effects();
            let consultation = machine.consultation();
            consultation.partition_call(site("create", 32), CallFault::Delay(delay));
            machine.block_on(async move {
                let runtime = rtdb_keys::keyrings::key_runtime(&effects);
                let keys = rtdb_keys::memory::memory_keyrings_on(rtdb_keys::keyrings::key_lease_time(&runtime), runtime).unwrap();
                let leaf = MemoryBlobStore::new("storm");
                let (opened, _) = leaf.open_decorated(
                    effects.monotonic().clone(), effects.entropy().clone(), &StorageRoot::root(),
                    |inner| Arc::new(Consulted::new(inner, consultation.clone(), ProcessIdentity::new("storm"))),
                ).unwrap();
                let (units, _) = UnitStore::open_provider(&std::env::temp_dir(), opened, keys, PlaintextTier::Off).unwrap();
                let publisher = memory::publisher(&units, WRITER_LINEAGE);
                for index in 1..32 {
                    memory::put(&publisher, &page(index), &FIXED, body(index)).await.unwrap();
                }
                let disk = Arc::new(MemoryDisk::default());
                let cache = NvmeCache::simulated(10 * units.physical_size(&page(1)).await.unwrap(), disk.clone());
                let reader = units.with_nvme_cache(cache.clone(), ObjectKey::new("storm").unwrap());
                let writer = memory::publisher(&reader, WRITER_LINEAGE);
                let receipt = memory::put(&writer, &page(0), &FIXED, body(0)).await.unwrap();
                read_page(&reader, 0).await;
                assert_eq!(cache.counters().hits(), 1);
                let directory = ObjectKey::new("catalog/storm").unwrap();
                let (published, ack) = tokio::sync::oneshot::channel();
                let delayed_list = async {
                    let before = reader.list(Some(&directory)).await.unwrap();
                    ack.await.unwrap();
                    before
                };
                let publish = async {
                    memory::put(&publisher, &page(32), &FIXED, body(32)).await.unwrap();
                    published.send(()).unwrap();
                };
                let recover = async {
                    let outage = site("read", 0);
                    consultation.partition_call(outage.clone(), CallFault::Refuse(Anomaly::from_code(
                        rtdb_unit_contract::error::REMOTE, "503 Service Unavailable",
                    )));
                    disk.inject(fault);
                    let error = reader.read_object(&page(0), ObjectRead::Expecting(&sha256(&body(0)))).await.unwrap_err();
                    assert_eq!(Anomaly::from(error).code, rtdb_unit_contract::error::REMOTE);
                    assert_eq!(cache.counters().errors() + cache.counters().checksum_mismatches(), 1);
                    let io = Anomaly::from(rtdb_unit_contract::Error::io(
                        page(0).to_string(), std::io::ErrorKind::ConnectionReset.into(),
                    ));
                    let code = io.code.clone();
                    consultation.partition_call(outage.clone(), CallFault::Refuse(io));
                    let error = reader.read_object(&page(0), ObjectRead::Expecting(&sha256(&body(0)))).await.unwrap_err();
                    assert_eq!(Anomaly::from(error).code, code);
                    assert!(consultation.heal_call(&outage));
                    disk.inject(NvmeFault::NoSpace);
                    let errors = cache.counters().errors();
                    read_page(&reader, 0).await;
                    assert_eq!(cache.counters().errors(), errors + 1);
                    disk.inject(NvmeFault::Healthy);
                    read_page(&reader, 0).await;
                    read_page(&reader, 0).await;
                    scan(&reader, 1..32).await;
                };
                let (stale, (), ()) = tokio::join!(biased; delayed_list, publish, recover);
                assert_eq!(stale.len(), 32);
                assert!(!stale.iter().any(|entry| entry.key == page(32)));
                read_page(&reader, 32).await;
                assert_eq!(reader.list(Some(&directory)).await.unwrap().len(), 33);
                let hits = cache.counters().hits();
                read_page(&reader, 0).await;
                assert_eq!(cache.counters().hits(), hits + 1);
                publisher.puncture_object(&page(0), receipt.sealed.unwrap().seal).await.unwrap();
                assert!(matches!(reader.read_object(&page(0), ObjectRead::Whole).await,
                    Err(rtdb_unit_contract::Error::KeyPunctured { .. })));
                assert_eq!(cache.counters().hits(), hits + 2);
                read_page(&reader, 32).await;
            });
            let trace = machine.trace();
            assert!(trace.iter().any(|e| e.operation == "create" && e.outcome == TraceOutcome::Delay(delay)));
            assert!(trace.iter().any(|e| e.operation == "read" && matches!(e.outcome, TraceOutcome::Refuse(_))));
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn nvme_chaos_parked_upgrade_and_erasure_survive_scan_pressure_and_node_loss() {
        let cell = Cell::new();
        let disk = Arc::new(MemoryDisk::default());
        let cache = NvmeCache::simulated(128 << 10, disk.clone());
        let node = cell.start_node_on(NodeOptions::default(), Some(cache.clone())).await.unwrap();
        let db = cell.create("orders", &node).await.unwrap();
        let id = rtdb_storage_encoding::coord::DatabaseId::from(db.0);
        node.put(db, &[(1, "private"), (2, "kept")]).await.unwrap();
        let written = cut().await;
        node.park(db).await.unwrap();
        let parked = observed(&node, db).await;
        let serving = node.agent().residency();
        let (fixed, basis) = serving.parked_snapshot(id, 0).await.unwrap().unwrap();
        assert!(serving.held_databases().is_empty());

        let storm = memory::writer();
        for index in 0..96 {
            memory::put(&storm, &page(index), &FIXED, body(index)).await.unwrap();
        }
        let reader = storm.as_ref().clone().with_nvme_cache(cache.clone(), ObjectKey::new("storm").unwrap());
        read_page(&reader, 0).await;
        let mismatches = cache.counters().checksum_mismatches();
        disk.inject(NvmeFault::Torn);
        let upgrade = async {
            let (position, _) = node.put_recorded(db, &[(3, "new")]).await.unwrap();
            assert!(position > basis.position());
            node.erase(db, &[1]).await.unwrap();
        };
        let pressure = async {
            read_page(&reader, 0).await;
            assert!(cache.counters().checksum_mismatches() > mismatches);
            disk.inject(NvmeFault::Healthy);
            scan(&reader, 1..48).await;
        };
        let (overlap, (), ()) = tokio::join!(serving.parked_snapshot(id, 0), upgrade, pressure);
        if let Some((view, cut)) = overlap.unwrap() {
            assert_eq!(cut, basis);
            assert_eq!(view.handle().applied_head().await.unwrap().cut().basis, basis);
        }
        assert!(serving.parked_snapshot(id, 0).await.unwrap().is_none());
        assert!(observed(&node, db).await.writer_epoch() > parked.writer_epoch());
        assert_eq!(fixed.handle().applied_head().await.unwrap().cut().basis, basis);
        assert_eq!(fixed.handle().local_writer_epoch().await, None);
        drop(fixed);

        let storage = node.collection().erasure_for(&node.storage().domain_floor());
        let collector = Collector::over(&storage, node.log().log.clone());
        let errors = cache.counters().errors();
        disk.inject(NvmeFault::NoSpace);
        let (outcomes, ()) = tokio::join!(collector.run_erasures(db.0), scan(&reader, 48..96));
        disk.inject(NvmeFault::Healthy);
        assert!(cache.counters().errors() > errors);
        let outcomes = outcomes.unwrap();
        let outcome = outcomes.values().next().unwrap();
        assert!(outcome.punctured > 0, "{outcome:?}");
        assert!(outcome.audit.as_ref().is_some_and(|audit| audit.passed()), "{outcome:?}");
        drop((collector, storage, reader, cache));
        node.kill().await;
        tokio::time::sleep(MEMBER_TTL + Q * 2).await;

        let cold = NvmeCache::simulated(128 << 10, disk);
        let next = cell.start_node_on(NodeOptions::default(), Some(cold.clone())).await.unwrap();
        let session = session_after_handoff(&next, db).await;
        assert_eq!(session.docs(Some(written)).await.unwrap(), docs(&[(2, "kept")]));
        assert_eq!(session.docs(None).await.unwrap(), docs(&[(2, "kept"), (3, "new")]));
        assert!(cold.counters().misses() > 0);
        drop(session);
        next.kill().await;
    }
}
