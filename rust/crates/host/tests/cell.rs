#![recursion_limit = "256"]

//! RTDB Multi on Logkeeper end to end: one cell of Logkeeper's in-process keepers, two nodes, every database act
//! through the node's lifecycle, every write through `rtdb.v1.Transact`'s serving call and every read through pgwire.

use rtdb_value::labels::DecisionVisibility;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_store::ObjectRead;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use rtdb_store::register::Db;
use rtdb_cell_due::due::DuePurpose;
mod cell_support;
use cell_support as support;
#[path = "support/storage_law.rs"]
mod storage_law;

use support::{Cell, MEMBER_TTL, Node, NodeOptions, OTHER_POOL, POOL, Q, SegRefusal, SegReply, SegRequest, SegmentKey, cut, now_micros, segment_members};
use logkeeper_contract::{
    EndCause, Head, Head as Register, HeadRecord, HeadVersion, KeeperId, Lsn, Predecessor, Record, Refusal, RootBasis, SegmentId, SegmentRef,
    WriteError,
};
use rtdb_log::lost_end::LostEnd;
use rtdb_fold_persisted::durable_roots::{ColdRoot, ForkCut, ForkRoot};
use rtdb_erasure::{Collector, LossReleaseRefusal};
use rtdb_reclaim::AwaitReason;
use rtdb_reclaim_ledger::collection::{CollectionKey, CollectionRecords};
use rtdb_cell::decide::LossEvidence;
use rtdb_cell::lifecycle::acts::PreparedFork;
use rtdb_cell::lifecycle::desk::{
    LifecycleRead, LifecycleReadAnswer, LossDecisionRefusal, LossHoldDecision, LossHoldState, LossHolds, LossHoldsAnswer, LossNamed, TerminalReplay,
};
use rtdb_cell_records::name::DatabaseName;
use rtdb_cell::peer::Verdict;
use rtdb_cell_records::records::{LifecycleOutcome, TerminalSealEvidenceRecord};
use rtdb_cell_records::standing::SuspensionId;
use rtdb_blob::key::ObjectKey;

fn docs(rows: &[(i64, &str)]) -> BTreeMap<i64, String> {
    rows.iter().map(|(id, v)| (*id, (*v).to_owned())).collect()
}

async fn head(node: &Node, db: Db) -> Head {
    node.log().database(db.0).head().await.expect("the database has a head").value
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pool_member_requests_an_idle_beacon_from_the_remote_held_owner() {
    use rtdb_cell::{head_access::{AdmittedDatabase, IdleBeacon, RemoteIdleBeacon, SealedChangesReader}, peer::Dialer, pool_reads::HomeRoute};
    use rtdb_cell_membership::{dispatch::DispatchBudget, membership::HomeWriter};
    use rtdb_history::certificate::{Selection, SingleLogTimeWitness};
    use rtdb_value::{coord::{DatabaseId, Version}, id::TableRef};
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
    let route = Arc::new(HomeRoute::new(pool.clone(), reader.log().clone(), reader.registers().control_records(), Arc::clone(effects.wall())));
    let cutoff = effects.monotonic().now();
    let expired = DispatchBudget::until(effects.monotonic(), cutoff);
    assert!(matches!(route.peer_of(database, &expired).await.unwrap(), HomeWriter::Unknown));
    let budget = &DispatchBudget::until(effects.monotonic(), cutoff + Duration::from_secs(10));
    let HomeWriter::Live(member) = route.peer_of(database, budget).await.unwrap() else { panic!("Home writer was unresolved") };
    assert_eq!(member.pool(), &pool);

    let beacon = Arc::new(RemoteIdleBeacon::new(route, dial));
    let access = reader.head_access();
    let views = rtdb_cell::cut_views::CutViews::new(
        pool.clone(), reader.log().clone(), reader.storage().clone(),
        rtdb_budget::memory::MemoryBudget::new(64 << 20), 1 << 20, 64,
    );
    let changes = SealedChangesReader::new(views).with_idle_beacon(beacon.clone());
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
    use rtdb_value::{coord::DatabaseId, error::Result};

    const ALPN: &str = "rtdb-shard/1";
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
    let route = HomeRoute::new(reader.pool(), reader.log().clone(), reader.registers().control_records(), Arc::clone(effects.wall()));
    let budget = &DispatchBudget::within(effects.monotonic(), Duration::from_secs(10));
    let HomeWriter::Live(member) = route.peer_of(database, budget).await.unwrap() else { panic!("Home writer was unresolved") };
    let address = member.addr();
    let open = async |identity: &NodeIdentity, db_id: DatabaseId, shard: Option<u32>| -> Result<NetStream> {
        let within = Duration::from_secs(10);
        let mut tls = identity.client_config(PeerPolicy::Cell(identity.scope().cell)).unwrap();
        Arc::make_mut(&mut tls).alpn_protocols = vec![ALPN.as_bytes().to_vec()];
        let name = rustls::pki_types::ServerName::try_from("rtdb-peer").unwrap();
        let mut stream = dial_name(&net, address, within).await?.secure_client(name, tls, within).await?;
        assert_eq!(stream.alpn_protocol(), Some(ALPN.as_bytes()));
        peer_protocol::write_frame(&mut stream, ALPN, &serde_json::json!({ "db_id": db_id, "shard": shard })).await?;
        peer_protocol::read_frame::<Result<()>>(&mut stream, ALPN).await??;
        Ok(stream)
    };
    for (identity, shard) in [(reader.identity(), Some(0)), (reader.identity(), Some(1)), (foreign.identity(), None)] {
        let Err(refusal) = open(identity, database, shard).await else { panic!("Invalid owner opening was admitted") };
        assert!(refusal.is(&rtdb_cell_records::errors::PEER_SCOPE.kind), "{refusal:?}");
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
        let mut client = rtdb_adapter_api::DataClient::new(non_mark);
        let status = client.place_census(rtdb_adapter_api::data::v1::PlaceCensusRequest::default()).await.unwrap_err();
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
// - Setup is always `Cell::new()`: six MemoryKeepers over three zones, the head and directory registers, a memory S3,
//   file KMS, one pool `POOL` in cell `CELL`, storage domain `DOMAIN` ("e2e"). Nodes are `cell.start_node()`.
// - Head version: the head register's `HeadVersion`. A create writes version 1 (`Cold { basis: Empty }` or the fork's
//   birth basis); every successful CAS adds exactly 1. "v=N" in a step means `log.head(db).version == HeadVersion(N)`.
//   A refused CAS leaves the version where it was.
// - Head kind: `Hot { segment, writer, genesis }`, `Cold { root, through, chain, basis, last_masking }` or
//   `End { end, root, chain, basis, cause, last_masking }`, `cause` one of `Moved { to }`, `Lost { successor }` and
//   `Terminal { last, memo }` (a drop is `Terminal` with an empty memo).
// - Root basis (IDEAL §0.2), only: `Empty`, `Checkpoint(c)`, `Fork { parent: Checkpoint, cap }`,
//   `Lost { durable, certificate }`. Each checkpoint must pass `Checkpoint::verify`.
// - K_S: the segment key at `keys/e2e/db/<D>/seg/<segment>` in the key home (IDEAL §0.1). It exists before its segment
//   becomes head (the head CAS waits for it) and is deleted only by a drop covered by a checkpoint with
//   `through >= E(S)`. After deletion the keepers' stored bytes for S are ciphertext no reader can open.
// - Witnessed time: keeper-witnessed time from `LogApi::witness`, never the node's wall clock.
// - Writer: the node a `Hot` head names (`writer == genesis.writer`). Identity is {cell, pool, node}; no role SAN.
//   The names `keepers` and `control` are reserved and no node may take them.
// - "Must NOT happen" lists are assertions too: no wake (the head stays `Cold`/`End` and no segment is created), no
//   write (the version does not move), no rebind (the database id's route and name entries are unchanged).
// ---------------------------------------------------------------------------------------------------------------------

// The create publishes the first writer with its birth proof. An acknowledged write
// is visible to a fresh session without installing another writer.
#[tokio::test(flavor = "multi_thread")]
async fn a_created_database_reads_back_its_acknowledged_write_on_a_fresh_session() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let db = cell.create("orders", &node).await.unwrap();
    let (birth, birth_epoch) = node.head_version(db).await.unwrap();
    assert!(matches!(birth, Head::Hot { .. }), "create publishes its first writer");

    node.put(db, &[(1, "one"), (2, "two")]).await.unwrap();
    let reader = node.session(db).await.unwrap();
    assert_eq!(reader.docs(None).await.unwrap(), docs(&[(1, "one"), (2, "two")]));
    assert_eq!(node.head_version(db).await.unwrap().1, birth_epoch);
    node.kill().await;
}

// Failover.
// Setup: one cell, nodes A and B.
// Actions and assertions:
// 1. A creates D (v=1, `Cold { basis: Empty }`), writes (1,"acknowledged"): `Hot { segment: S1, writer: A }`, v=2.
// 2. Kill A. While A's member record is live, `B.wake(D)` is not `Accept` and the head is unchanged (v=2).
// 3. After MEMBER_TTL + 2q, a session on B fails D over: B fences S1 with a quorum certificate whose E is S1's end,
//    starts S2 and CASes `Hot { segment: S2, writer: B }` at v=3. S2's genesis predecessor is a `Checkpoint` with
//    `evidence = Sealed { fence_certificate }` and `through == E(S1)`.
// 4. `keys/e2e/db/<D>/seg/<S2>` exists before the v=3 CAS; `keys/e2e/db/<D>/seg/<S1>` still exists (no checkpoint covers E(S1) yet,
//    so S1 may not be dropped).
// 5. B reads `{1:"acknowledged"}`; B writes (2,"after failover") and reads both rows; v stays 3 (writes do not CAS).
// Must NOT happen: A's write lost; B taking D while A's member record is live; a version jump of more than 1.
#[tokio::test(flavor = "multi_thread")]
async fn a_killed_writers_acknowledged_write_is_served_by_the_node_that_fails_it_over() {
    let cell = Cell::new();
    let first = cell.start_node().await.unwrap();
    let second = cell.start_node().await.unwrap();
    let db = cell.create("orders", &first).await.unwrap();
    first.put(db, &[(1, "acknowledged")]).await.unwrap();
    let Head::Hot { writer: killed, segment: s1, .. } = head(&first, db).await else { panic!("the write woke it") };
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
    let Head::Hot { writer, .. } = head(&second, db).await else { panic!("the failover sealed a Hot head") };
    assert_ne!(writer, killed, "the head names the second node");
    let claimed = second.log().database(db.0).observe_head().await.unwrap().last_seal;
    assert_eq!(session.docs(None).await.unwrap(), docs(&[(1, "acknowledged")]));
    second.put(db, &[(2, "after failover")]).await.unwrap();
    assert_eq!(session.docs(None).await.unwrap(), docs(&[(1, "acknowledged"), (2, "after failover")]));
    assert!(retired(&cell, db, s1).await, "the killed writer's K_S is retired once the claim's boundary root registers");
    assert_eq!(second.log().database(db.0).observe_head().await.unwrap().last_seal, claimed, "no roll follows the claim");
    second.kill().await;
}

// Park and wake.
// Setup: one cell, nodes A and B.
// Actions and assertions:
// 1. A creates D (v=1) and writes (1,"parked"): `Hot { segment: S1, writer: A }`, v=2.
// 2. `A.park(D)`: A flushes a root R at `through = E(S1)`, fences S1, and CASes `Cold { root: R, through: E(S1),
//    basis: Checkpoint(c) }` at v=3, where `c.evidence` is `Sealed { fence_certificate }` (or `Committed` at exactly
//    `through`) and `c` passes `Checkpoint::verify`.
// 3. Ordering (RTDB ce95709a1e): A withdraws as writer only after the Cold CAS succeeds. Until then
//    `A.agent().residency().held_databases()` still names D; after it, `held_databases()` is empty. A failed Cold CAS leaves A the writer.
// 4. The parker retires S1's key under `c` (`c.through >= E(S1)`). Until the pool releases S1, the bytes
//    the keepers retain are unreadable without the key.
// 5. A session on B wakes D: `Hot { segment: S2, writer: B }` at v=4, S2's genesis predecessor is `c`,
//    `keys/e2e/db/<D>/seg/<S2>` exists. B reads `{1:"parked"}`, writes (2,"woken") and reads both rows.
// Must NOT happen: A withdrawn before the Cold CAS; the Cold head's basis anything but `Checkpoint`; a wake on A.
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
    assert!(matches!(head(&first, db).await, Head::Cold(..)), "the park sealed a Cold head");
    assert!(first.agent().residency().held_databases().is_empty(), "the parking node no longer writes it");

    let (Verdict::Accept { scope }, Some(_wake_use)) = second.agent().residency().wake(
        rtdb_value::coord::DatabaseId::from(db.0), rtdb_cell::agent::residency::WakeKind::Demand,
    ).await.unwrap() else { panic!("expected a wake") };
    assert_eq!(scope.r#ref.database_id, db);
    assert_eq!(scope.r#ref.writer_epoch, second.head_version(db).await.unwrap().1.0);
    assert_eq!((scope.pool.as_str(), scope.cell.as_str()), (POOL, support::CELL));
    let session = second.session(db).await.unwrap();
    assert!(matches!(head(&second, db).await, Head::Hot { .. }));
    assert_eq!(session.docs(None).await.unwrap(), docs(&[(1, "parked")]));
    second.put(db, &[(2, "woken")]).await.unwrap();
    assert_eq!(session.docs(None).await.unwrap(), docs(&[(1, "parked"), (2, "woken")]));
    first.kill().await;
    second.kill().await;
}

// Park drop.
// Setup: one cell, one node, the production root fetch (root objects read from the domain store) and nothing remembered
// by hand.
// Actions and assertions:
// 1. Create D, write (1,"parked"): `Hot { S1 }`, v=2.
// 2. Park D: `Cold` at v=3, its basis the fence's `Sealed` checkpoint `c` through E(S1). The parker drops S1 under `c`:
//    Logkeeper verifies `c` by fetching its root object from the store, then deletes `keys/e2e/db/<D>/seg/<S1>`.
// 3. A read of S1 through the log is `Punctured`; a wake reads `{1:"parked"}` from the root.
// Must NOT happen: the drop refused `RootUnavailable`; S1's K_S surviving the park.
#[tokio::test(flavor = "multi_thread")]
async fn a_parks_drop_verifies_its_checkpoint_against_the_stored_root_and_erases_the_segment_key() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let db = cell.create("orders", &node).await.unwrap();
    node.put(db, &[(1, "parked")]).await.unwrap();
    let (Head::Hot { segment: s1, genesis, .. }, _) = node.head_version(db).await.unwrap() else { panic!("the write woke it") };
    assert!(matches!(cell.segment_key(POOL, db, s1).await.unwrap(), SegmentKey::Present(_)));

    let log = node.log().database(db.0);
    let awake = log.observe_head().await.unwrap();
    node.park(db).await.unwrap();
    let parked = log.observe_head().await.unwrap();
    assert!(matches!(parked.head.value, Head::Cold(..)));
    assert!(parked.last_seal.0 > awake.last_seal.0);
    assert_eq!(cell.segment_key(POOL, db, s1).await.unwrap(), SegmentKey::Retired, "the park's drop deleted S1's K_S");
    assert_eq!(node.read_segment(&SegmentRef::new(genesis), Lsn(1)).await, Err(Refusal::Punctured));

    let session = node.session(db).await.unwrap();
    assert_eq!(session.docs(None).await.unwrap(), docs(&[(1, "parked")]));
    node.kill().await;
}

// Fork at a past cut.
// Setup: one cell, one node.
// Actions and assertions:
// 1. Create P (v=1), write (1,"before"): `Hot { S1 }`, v=2. Take cut `at`. Write (2,"after the cut").
// 2. The policy flush publishes a checkpoint c_P with `c_P.through` at or before `at` (and >= the write of row 1).
// 3. `fork("parent","child", Some(at))` -> child C. C's head is created at v=1 as `Cold` with
//    `basis: Fork { parent: c_P, cap }`, `cap` the requested window bounded by MAX_HISTORY_WINDOW; C's
//    `masking_base = min(c_P.last_masking, cap)`, C's chain starts fresh, seeded by `H(c_P, cap)`.
// 4. P's head is untouched by the fork: kind and version as before step 3.
// 5. Write (3,"after the fork") to P. A session on C wakes it (`Hot { segment: C1 }`, v=2, `keys/e2e/db/<C>/seg/<C1>` exists,
//    distinct from P's K_S): C reads `{1:"before"}`, equal to P read at `at`; P reads all three rows.
// 6. Admission paces per family founder lineage: with the admission budget set to one wake per interval, waking P and
//    C together admits one and defers the other (they share P's lineage); a database of another lineage is admitted
//    in the same interval.
// Must NOT happen: C sees row 2 or 3; C shares a K_S with P; the fork CASes P's head; C paced on its own lineage.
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
    let _ = node.fork(parent, "child-at", Some(before), None).await.unwrap();
    assert_eq!(node.seats().cut_time(parent, rtdb_value::coord::Version(before)).await.unwrap(), Some(before_micros), "a fork at a position answers the parent's recorded time there");
    node.put(parent, &[(3, "after the fork")]).await.unwrap();

    let forked = node.session(child).await.unwrap();
    let at_the_cut = session.docs(Some(at)).await.unwrap();
    assert_eq!(at_the_cut, docs(&[(1, "before")]));
    assert_eq!(forked.docs(None).await.unwrap(), at_the_cut, "the child is its parent at the cut");
    assert_eq!(session.docs(None).await.unwrap(), docs(&[(1, "before"), (2, "after the cut"), (3, "after the fork")]));
    node.kill().await;
}

// 1. P is awake and commits rows 1 and 2 in its current segment. The point of a fork at its head is told, and a child is forked there.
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
            assert!(matches!(head(&node, parent).await, Head::Hot { .. }), "awake");
        }
        let LifecycleReadAnswer::ForkPoint(Some(point)) = node.acts().read(LifecycleRead::ForkPoint { db: parent }).await.unwrap() else {
            panic!("a born database tells its fork point");
        };
        assert!(point.0 >= last, "the last commit is in the cut");
        let (child, _) = node.fork(parent, name, Some(point.0), None).await.unwrap();
        assert_eq!(node.session(child).await.unwrap().docs(None).await.unwrap(), docs(&[(1, "first"), (2, "second")]));
    }
    node.kill().await;
}

// A parked parent's cut time.
// Setup: one cell, one node.
// Actions and assertions:
// 1. Create P, write (1,"kept") at position p and time t, then park it: `Cold` on a checkpoint that covers p.
// 2. The parent's cut time at p, read from storage without waking P, is t.
// Must NOT happen: no time, or another batch's, for a position the parked root holds.
#[tokio::test(flavor = "multi_thread")]
async fn a_parked_parents_cut_time_is_its_batch_time_there() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    let (kept, kept_micros) = node.put_recorded(parent, &[(1, "kept")]).await.unwrap();
    node.checkpoint(parent).await.unwrap();
    assert!(matches!(head(&node, parent).await, Head::Cold(..)), "parked");
    assert_eq!(node.seats().cut_time(parent, rtdb_value::coord::Version(kept)).await.unwrap(), Some(kept_micros));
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
            if !matches!(&told, Err(ahead) if ahead.code == rtdb_fold_persisted::errors::BASIS_AHEAD) { break; }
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
    assert_eq!(to_come.code, rtdb_fold_persisted::errors::BASIS_AHEAD, "a commit can still land before that time");
    let LifecycleReadAnswer::RestorePoints(points) = node.acts().read(LifecycleRead::RestorePoints { db }).await.unwrap() else {
        panic!("expected restore points");
    };
    assert_eq!(points.last_commit.0, node.last_commit(db).await.unwrap(), "what an operator reads is what the order is judged by");
    node.put(db, &[(2, "a hold after the operator looked")]).await.unwrap();
    let late = node.restore_seen(db, to.position, None, points.last_commit.0).await.unwrap_err();
    assert_eq!(late.code, rtdb_log::errors::HEAD_MOVED);
    let receipt = node.restore(db, to.position, None).await.unwrap().unwrap();
    let marker = receipt.restored.unwrap();
    assert_eq!(marker.mark.cap, rtdb_value::coord::Version(to.position));
    assert_eq!(node.serving_scope(db).await.unwrap(), receipt.successor);
    let signed = rtdb_log::sealed_frame::SealedRestore::decode(&marker.sealed_restore, &rtdb_history::frame_facts::AlignedFacts).unwrap();
    let sealed = rtdb_log::writer_seal::WriterSeal::decode(&marker.marker.sealed).unwrap();
    assert_eq!(sealed.genesis.base, signed.marker_position());
    assert_eq!(marker.mark.at, signed.marker_version());
    assert!(sealed.seal.unwrap().verifies_batch(&sealed.genesis.header()));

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

async fn rewind_fork_floor(move_pools: bool) {
    use rtdb_cell::head_evidence::ConfirmedKind;
    use rtdb_cell_records::floor_evidence::FloorEvidence;
    use rtdb_value::coord::TerminalCut;
    use rtdb_history::lineage::restore::RestoreCutProof;

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    let (position, time) = node.put_recorded(parent, &[(1, "inherited")]).await.unwrap();
    node.put(parent, &[(2, "outside the fork cut")]).await.unwrap();
    let (child, _) = node.fork(parent, "child", Some(position), None).await.unwrap();
    node.put(child, &[(1, "changed by child"), (3, "inserted by child")]).await.unwrap();
    assert_eq!(node.session(child).await.unwrap().docs(None).await.unwrap(), docs(&[(1, "changed by child"), (3, "inserted by child")]));

    let destination = if move_pools {
        let destination = cell.start_node_in(OTHER_POOL).await.unwrap();
        cell.move_to(child, "child", &destination).await.unwrap();
        let source = node.log().database(child.0);
        let adopted = destination.log().database(child.0);
        assert_eq!(logkeeper::locator::head_key(&source.db), logkeeper::locator::head_key(&adopted.db), "the move adopts the shared head");
        assert_eq!(adopted.head().await.unwrap().pool.name.as_str(), OTHER_POOL);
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
    birth.verify().unwrap();
    assert_eq!(birth.witness.genesis.db.pool.name.as_str(), POOL);
    let inherited = birth.branch(&rtdb_history::frame_facts::AlignedFacts).unwrap().unwrap();
    let to = TerminalCut { position: inherited.cut.basis.version.0, time_micros: inherited.time_micros() };
    assert_eq!(to, TerminalCut { position, time_micros: Some(time) });
    let below = TerminalCut { position: position - 1, time_micros: None };
    let error = serving.restore(child, below.position, None).await.unwrap_err();
    assert_eq!(error.code.name, rtdb_value::error::CUT_RETIRED);

    let retry = Some([19; 32]);
    let receipt = serving.restore(child, to.position, retry).await.unwrap().unwrap();
    let restored = receipt.restored.as_ref().unwrap();
    assert_eq!(restored.mark.cap, rtdb_value::coord::Version(position));
    assert_eq!(restored.proof, RestoreCutProof::ForkBirth(birth.encode().unwrap()));
    let signed = rtdb_log::sealed_frame::SealedRestore::decode(&restored.sealed_restore, &rtdb_history::frame_facts::AlignedFacts).unwrap();
    assert_eq!(exact_seal(Some(restored.marker.sealed.clone()), signed.marker_position().0).last, signed.marker_position());
    assert_eq!(restored.mark.at, signed.marker_version());
    assert_eq!(serving.restore(child, to.position, retry).await.unwrap(), Some(receipt));
    assert_eq!(serving.session(child).await.unwrap().docs(None).await.unwrap(), docs(&[(1, "inherited")]));
    if let Some(destination) = destination { destination.kill().await; }
    node.kill().await;
}

// Declared loss.
// Setup: one cell, one node.
// Actions and assertions:
// 1. Create D (v=1), write one row: `Hot { S1 }`, v=2. Read the newest durable checkpoint `durable` (for a database
//    that never flushed, its birth basis `Empty`).
// 2. Stop two of S1's keepers so no quorum can fence S1.
// 3. `declare_lost("orders", evidence)` with the keeper ids, terminated instances, statement and `confirmed: true`.
//    D's head becomes `End { cause: Lost { successor: Some((POOL, D2)) }, basis: Lost { durable, certificate }, end }` at
//    v=3, `end = durable.through` (Logkeeper's ruling 5: with no quorum, nothing past the durable point is known), so
//    everything acknowledged above it is reported lost.
// 4. D2 is created at v=1 as `Cold` at `durable` (`Checkpoint(durable)`, or `Empty` for the birth root).
// 5. A session wakes D2 (v=2, new K_S `keys/e2e/db/<D2>/seg/<its segment>`) and reads the durable state only (here empty).
// 6. `keys/e2e/db/<D>/seg/<S1>` survives: no checkpoint covers E(S1), so S1 is not dropped.
// Must NOT happen: D written after step 3; D2 serving any write above `durable`; the End CAS skipping a version.
#[tokio::test(flavor = "multi_thread")]
async fn a_declared_loss_names_a_successor_at_the_newest_durable_root_and_reports_the_writes_above_it_lost() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let db = cell.create("orders", &node).await.unwrap();
    node.put(db, &[(1, "acknowledged, then lost")]).await.unwrap();
    let durable = node.storage().newest_root(db.0).await.unwrap().expect("a database has its birth root").through;
    let Head::Hot { segment: s1, .. } = head(&node, db).await else { panic!("the write woke it") };

    let lost: Vec<_> = segment_members(node.log(), db).await.unwrap().into_iter().take(2).collect();
    for keeper in &lost {
        cell.keepers().stop(*keeper);
    }

    let evidence = LossEvidence {
        keepers: lost.iter().map(|keeper| keeper.0).collect(),
        replaced: Vec::new(),
        terminated: vec!["i-keeper-a".into(), "i-keeper-b".into()],
        statement: "both instances terminated by the operator".into(),
        confirmed: true,
    };
    let planned = Db(uuid::Uuid::new_v4());
    let successor = match node.declare_lost(db, "orders", planned, evidence).await.unwrap() {
        LifecycleOutcome::Lost { successor, .. } => successor,
        other => panic!("the declaration answered {other:?}"),
    };
    let (Head::End { end, cause: EndCause::Lost { successor: named }, .. }, version) = node.head_version(db).await.unwrap() else {
        panic!("the lost database ended")
    };
    assert_eq!(version, HeadVersion(3), "the End is one CAS past the Hot head");
    assert_eq!(named.map(|(_, successor)| successor.0), Some(successor.0.as_u128()), "the lost End names its successor");
    assert_eq!(end, durable, "the End ends at the durable root: every acknowledged write above it is reported lost");

    let served = node.session(successor).await.unwrap();
    match served.docs(None).await {
        Ok(rows) => assert_eq!(rows, docs(&[]), "the successor starts at the durable root, its birth root"),
        Err(error) => assert!(error.message.as_deref().is_some_and(|message| message.contains("Table not found: docs")),
            "the successor starts at its birth root, which has no `docs`: {error:?}"),
    }
    assert!(matches!(cell.segment_key(POOL, db, s1).await.unwrap(), SegmentKey::Present(_)), "no checkpoint covers S1, so its K_S survives");
    // The route is gone, yet the lost segment's readable bytes are still on this pool's keepers.
    node.keeper_releases().holds().pass().await.unwrap();
    assert!(node.registers().control_records().pool_holds_segments(&node.pool()).await.unwrap(), "the pool keeps its hold while S1 has its key");
    node.kill().await;
}

// A declared loss of two segments, one after the other.
// Setup: one cell with nine keepers, so that two segments share none.
// Actions and assertions:
// 1. Node A writes (1,"kept"), checkpoints it, writes (2,"lost") and dies. No checkpoint covers the second write.
// 2. Node B takes the head over with a segment on other keepers, and nothing publishes the boundary root of A's segment.
// 3. All three keepers of A's segment stop, and two of B's. The declaration names them all.
// 4. A keeper of A's segment comes back when the seal fences B's segment. The act asked it twice before that, and it was
//    silent. The register asks it again right before it writes the End: the loss is refused and the head does not move.
// 5. The keeper stops for good. Under a new successor the declaration ends the log at the recorded end of A's segment,
//    without a root, and the successor serves the first write alone.
// Must NOT happen: an End while a keeper that may hold (2,"lost") answers; a successor that serves it afterwards.
#[tokio::test(flavor = "multi_thread")]
async fn a_declared_loss_of_two_segments_is_refused_by_a_keeper_that_comes_back_during_the_seal() {
    let cell = Cell::with_keepers(9);
    let first = cell.start_node().await.unwrap();
    let db = cell.create("orders", &first).await.unwrap();
    let (kept, _) = first.put_recorded(db, &[(1, "kept")]).await.unwrap();
    first.checkpoint(db).await.unwrap();
    let (lost_at, _) = first.put_recorded(db, &[(2, "lost")]).await.unwrap();
    let replaced = segment_members(first.log(), db).await.unwrap();
    first.kill().await;

    let node = cell.start_node_with(NodeOptions { avoided: replaced.clone(), ..NodeOptions::default() }).await.unwrap();
    tokio::time::sleep(support::Q * 3).await;
    let log = node.log().database(db.0);
    let taken = log.head().await.unwrap();
    let old = taken.value.segment().expect("the first node's segment").id;
    let logkeeper_contract::Sealed::Hot { head: hot, writer } = log.seal_hot_decided(&taken).await.unwrap() else { panic!("a takeover") };
    drop(writer);
    let segment = hot.value.segment().unwrap();
    let members = segment_members(node.log(), db).await.unwrap();
    assert!(members.iter().all(|keeper| !replaced.contains(keeper)), "the two segments share no keeper");
    for keeper in replaced.iter().chain(&members[..2]) {
        cell.keepers().stop(*keeper);
    }
    let evidence = || LossEvidence {
        keepers: members[..2].iter().map(|keeper| keeper.0).collect(),
        replaced: replaced.iter().map(|keeper| keeper.0).collect(),
        terminated: (0..5).map(|n| format!("i-keeper-{n}")).collect(),
        statement: "all five instances terminated by the operator".into(),
        confirmed: true,
    };

    cell.return_at_fence(segment.id, replaced[1]);
    let refused = node.declare_lost(db, "orders", Db(uuid::Uuid::new_v4()), evidence()).await.unwrap_err();
    assert_eq!(refused.code, rtdb_cell_records::errors::LOSS_REFUTED, "{refused:?}");
    assert!(refused.message.as_deref().unwrap().contains("came back while the loss was sealed"), "the register refused it, not an earlier question: {refused:?}");
    assert_eq!(node.head_version(db).await.unwrap(), (hot.value.clone(), hot.version), "a refused loss writes no head");

    cell.keepers().stop(replaced[1]);
    let LifecycleOutcome::Lost { successor, .. } = node.declare_lost(db, "orders", Db(uuid::Uuid::new_v4()), evidence()).await.unwrap() else {
        panic!("the declaration made no successor")
    };
    let (ended, version) = node.head_version(db).await.unwrap();
    assert_eq!(version, HeadVersion(hot.version.0 + 1));
    assert_eq!(ended.unrooted_segment().map(|header| header.id()), Some(old), "the End gives the first node's segment up");
    assert!(matches!(&ended, Head::End { end, .. } if end.0 >= lost_at), "the End stands at the recorded end");
    let surviving = node.registers().control_records().loss_record(&rtdb_store::register::Cell::new(support::CELL), db).await.unwrap().unwrap()
        .surviving.expect("a rooted successor shares a prefix").position;
    assert!((kept..lost_at).contains(&surviving), "the successor starts at the checkpoint, {surviving}");
    assert_eq!(node.session(successor).await.unwrap().docs(None).await.unwrap(), docs(&[(1, "kept")]));
    node.kill().await;
}

// A declared loss's surviving prefix.
// Setup: one cell, one node.
// Actions and assertions:
// 1. Create D, write (1,"kept") at position p and time t, and park it, so a checkpoint covers p.
// 2. Write (2,"lost") at position q, which wakes D; stop two of its segment's keepers.
// 3. The declaration answers the successor and the prefix D and it share: the checkpoint's position, in [p, q), and
//    time t, since the park's own records are no batches.
// 4. The successor serves exactly the writes at or below that cut, and once it has served the lost database answers no
//    read, judged by `storage_law::declared_loss` (`DeclaredLoss`, `RTDB.System.Sim.survivingPrefix`).
// 5. Once a checked head of D is read, the process has raised exactly one incident for the tail it served through the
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

    let lost: Vec<_> = segment_members(node.log(), db).await.unwrap().into_iter().take(2).collect();
    for keeper in &lost {
        cell.keepers().stop(*keeper);
    }
    let evidence = LossEvidence {
        keepers: lost.iter().map(|keeper| keeper.0).collect(),
        replaced: Vec::new(),
        terminated: vec!["i-keeper-a".into(), "i-keeper-b".into()],
        statement: "both instances terminated by the operator".into(),
        confirmed: true,
    };
    let LifecycleOutcome::Lost { successor, end_position: position, .. } = node.declare_lost(db, "orders", Db(uuid::Uuid::new_v4()), evidence).await.unwrap() else {
        panic!("the declaration made no successor")
    };
    let time_micros = node.seats().cut_time(db, rtdb_value::coord::Version(position)).await.unwrap();
    assert!((kept..lost_at).contains(&position), "the checkpoint's cut, {position}, holds {kept} and not {lost_at}");
    assert_eq!(time_micros, Some(kept_micros), "the last batch at or below the cut is the kept write");
    let record = node.registers().control_records().loss_record(&rtdb_store::register::Cell::new(support::CELL), db).await.unwrap().unwrap();
    assert_eq!((record.successor, record.surviving), (successor, Some(rtdb_cell_records::records::SurvivingCut { position, time_micros })),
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
    // unended tail through `lost_at` before the loss, so once a checked head of D is read the process raises exactly one
    // incident for it, the Fold of its served log (`Revocations::raised`), since `lost_at` lies above the frontier `position`.
    // A second checked head read must raise none: a tail served again after its revocation is the same revocation
    // (09 G9), so the feed is judged after each read.
    let served = [storage_law::ServedTailObservation { db: db.0.as_u128(), served_through: lost_at, frontier: Some(position) }];
    for _read in 0..2 {
        let _ = node.log().lost_end(db.0).await;
        if let Err(violation) = storage_law::revocations(&served, &incident_feed(&node, db).await, true) {
            panic!("{violation}");
        }
    }
    node.kill().await;
}

/// The process's incident feed for `db` (`rtdb_log::served::Revocations::raised`, the one sink), as
/// `storage_law::revocations` reads it.
/// The node's incident feed for `db`: the Fold of its served log (`rtdb_log::served::Revocations::raised`, Lean
/// `RTDB.Log.Served`). A checked read owes the served log a `Revoked` record; the node's settler appends it, and so does
/// this read first (a record appended twice raises once, `RTDB.Log.Served.revoked_stays`).
async fn incident_feed(node: &Node, db: Db) -> Vec<storage_law::RaisedIncident> {
    let revocations = node.log().claims().own().expect("a pool node keeps its own served log");
    revocations.settle_owed(node.log().segments().as_ref()).await.unwrap();
    revocations
        .raised()
        .into_iter()
        .filter(|incident| incident.db.0 == db.0.as_u128())
        .map(|incident| storage_law::RaisedIncident {
            db: incident.db.0,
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
// 2. Stop two of the segment's keepers and declare D lost: its successor S is born `Cold` on the loss's frontier.
// 3. Run two to five seeded steps over S and D: wake S by a write, park S once awake, or read a checked head of D.
//    The step order decides whether D's first checked read comes before, between or after the cycles (09 G9 (b): the
//    head moved on before the first checked read).
// 4. After every step the incident feed is judged midway by `storage_law::revocations`: no incident for a claim the
//    loss kept, none below what was served, never a second for the loss (09 G9 (a)).
// 5. At the end, two more checked reads of D, and the feed is judged complete: exactly one incident, for the served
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
        let stopped: Vec<_> = segment_members(node.log(), db).await.unwrap().into_iter().take(2).collect();
        for keeper in &stopped {
            cell.keepers().stop(*keeper);
        }
        let evidence = LossEvidence {
            keepers: stopped.iter().map(|keeper| keeper.0).collect(),
            replaced: Vec::new(),
            terminated: vec!["i-keeper-a".into(), "i-keeper-b".into()],
            statement: "both instances terminated by the operator".into(),
            confirmed: true,
        };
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
                    let _ = node.log().lost_end(db.0).await;
                    judge(&format!("step {step}: checked read"), &incident_feed(&node, db).await, false);
                }
            }
        }
        for read in 0..2 {
            let _ = node.log().lost_end(db.0).await;
            judge(&format!("final checked read {read}"), &incident_feed(&node, db).await, true);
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
    let (child, _) = node.fork(parent, "child", Some(position), None).await.unwrap();
    node.put(child, &[(3, "lost")]).await.unwrap();
    let keepers: Vec<_> = segment_members(node.log(), child).await.unwrap().into_iter().take(2).collect();
    for keeper in &keepers {
        cell.keepers().stop(*keeper);
    }
    let evidence = LossEvidence {
        keepers: keepers.iter().map(|keeper| keeper.0).collect(),
        replaced: Vec::new(),
        terminated: vec!["i-keeper-a".into(), "i-keeper-b".into()],
        statement: "both instances terminated by the operator".into(),
        confirmed: true,
    };
    let outcome = node.declare_lost(child, "child", Db(uuid::Uuid::new_v4()), evidence).await.unwrap();
    let LifecycleOutcome::Lost { successor, .. } = outcome else { panic!("expected a successor") };
    assert_eq!(node.session(successor).await.unwrap().docs(None).await.unwrap(), docs(&[(1, "kept")]));
    node.put(successor, &[(4, "new")]).await.unwrap();
    assert_eq!(node.session(successor).await.unwrap().docs(None).await.unwrap(), docs(&[(1, "kept"), (4, "new")]));
    let scope = node.serving_scope(successor).await.unwrap().r#ref;
    let observed = node.scoped_head_evidence(successor, scope.writer_epoch).await.unwrap();
    let rtdb_cell::head_evidence::ConfirmedKind::Awake {
        restorable_floor: rtdb_cell_records::floor_evidence::FloorEvidence::Fork(birth), ..
    } = observed.kind else { panic!("expected the signed loss birth") };
    let fork = birth.forked(&rtdb_history::frame_facts::AlignedFacts).unwrap().unwrap();
    let rtdb_history::lineage::ForkOrigin::SucceedsLoss {
        lost, start: rtdb_history::lineage::LossStart::At(point),
    } = fork.origin() else { panic!("expected loss origin") };
    assert_eq!(lost.0, child.0.into_bytes());
    assert_eq!((point.cut.basis.position(), point.time_micros()), (position, Some(time)));
    node.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_filtered_loss_signs_the_selected_time_before_the_parent_checkpoint() {
    use rtdb_history::fork_filter::ForkFilter;

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    node.put_fork_docs(parent, &[(&[1, 0, b'a'], b"id", "at cut"), (&[2, 0, b'b'], b"id", "excluded")], true).await.unwrap();
    let (position, time) = node.put_recorded(parent, &[(1, "cut")]).await.unwrap();
    node.put_fork_docs(parent, &[(&[1, 0, b'a'], b"id", "after cut")], false).await.unwrap();
    let (_, later) = node.put_recorded(parent, &[(2, "checkpoint")]).await.unwrap();
    assert!(later > time);
    let filter = ForkFilter::family(rtdb_value::id::TableRef::new("app", "fork_docs"), &[1]).unwrap();
    let (child, _) = node.fork(parent, "child", Some(position), Some(filter)).await.unwrap();
    node.put(child, &[(3, "lost")]).await.unwrap();
    let keepers: Vec<_> = segment_members(node.log(), child).await.unwrap().into_iter().take(2).collect();
    for keeper in &keepers {
        cell.keepers().stop(*keeper);
    }
    let evidence = LossEvidence {
        keepers: keepers.iter().map(|keeper| keeper.0).collect(),
        replaced: Vec::new(),
        terminated: vec!["i-keeper-a".into(), "i-keeper-b".into()],
        statement: "both instances terminated by the operator".into(),
        confirmed: true,
    };
    let outcome = node.declare_lost(child, "child", Db(uuid::Uuid::new_v4()), evidence).await.unwrap();
    let LifecycleOutcome::Lost { successor, .. } = outcome else { panic!("expected a successor") };
    assert_eq!(node.session(successor).await.unwrap().rows("SELECT v FROM app.fork_docs").await.unwrap(), vec![vec![Some("at cut".into())]]);
    node.put(successor, &[(4, "new")]).await.unwrap();
    let scope = node.serving_scope(successor).await.unwrap().r#ref;
    let observed = node.scoped_head_evidence(successor, scope.writer_epoch).await.unwrap();
    let rtdb_cell::head_evidence::ConfirmedKind::Awake {
        restorable_floor: rtdb_cell_records::floor_evidence::FloorEvidence::Fork(birth), ..
    } = observed.kind else { panic!("expected the signed loss birth") };
    let fork = birth.forked(&rtdb_history::frame_facts::AlignedFacts).unwrap().unwrap();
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
    use rtdb_adapter_server::protocol::{fields, pages};
    use rtdb_database::feeds::AdapterReadEvidence;
    use rtdb_writer::cut_evidence::INHERITED_THROUGH;

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let lost = cell.create("orders", &node).await.unwrap();
    node.put(lost, &[(1, "durable")]).await.unwrap();
    node.put(lost, &[(1, "durable again")]).await.unwrap();
    node.checkpoint(lost).await.unwrap();
    node.put(lost, &[(2, "lost")]).await.unwrap();
    let keepers: Vec<_> = segment_members(node.log(), lost).await.unwrap().into_iter().take(2).collect();
    for keeper in &keepers {
        cell.keepers().stop(*keeper);
    }
    let evidence = LossEvidence {
        keepers: keepers.iter().map(|keeper| keeper.0).collect(),
        replaced: Vec::new(),
        terminated: vec!["i-keeper-a".into(), "i-keeper-b".into()],
        statement: "both instances terminated by the operator".into(),
        confirmed: true,
    };
    let LifecycleOutcome::Lost { successor, end_position: surviving, .. } = node.declare_lost(lost, "orders", Db(uuid::Uuid::new_v4()), evidence).await.unwrap()
        else { panic!("the declaration makes a successor") };
    let time = node.seats().cut_time(lost, rtdb_value::coord::Version(surviving)).await.unwrap();

    node.session(successor).await.unwrap();
    let scope = node.serving_scope(successor).await.unwrap().r#ref;
    for written in [false, true] {
        if written { node.put(successor, &[(3, "after the loss")]).await.unwrap(); }
        let read = node.adapter_read_at(successor, scope.writer_epoch, surviving, AdapterReadEvidence::Exact).await.unwrap();
        let cut = pages::timed_cut_to_wire(rtdb_value::coord::DatabaseId::from(successor.0), read.cut).unwrap();
        assert_eq!((cut.position, cut.time_micros), (Some(surviving), time));
        assert!(read.frame.is_none() && read.exact_seal.is_none(), "no frame of this log is at the cut");
        let evidence = pages::birth_cut_evidence(read.birth.as_deref().expect("the signed birth")).unwrap();
        fields::read_provenance(&cut, Some(&evidence), true).unwrap();
        let opened = verify_birth_cut(&evidence, &cut, successor.0.into_bytes()).unwrap();
        assert_eq!(opened.succeeds_loss().unwrap().0, lost.0.into_bytes());
        assert!(opened.root.is_some());
    }
    // A reaction lane that starts at the beginning reads inherited pages, then the successor's own.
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
    use rtdb_cell_records::floor_evidence::FloorEvidence;
    use rtdb_value::coord::TerminalCut;
    use rtdb_history::lineage::restore::RestoreCutProof;

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let lost = cell.create("orders", &node).await.unwrap();
    node.put(lost, &[(1, "durable")]).await.unwrap();
    node.checkpoint(lost).await.unwrap();
    node.put(lost, &[(2, "lost")]).await.unwrap();
    let keepers: Vec<_> = segment_members(node.log(), lost).await.unwrap().into_iter().take(2).collect();
    for keeper in &keepers {
        cell.keepers().stop(*keeper);
    }
    let evidence = LossEvidence {
        keepers: keepers.iter().map(|keeper| keeper.0).collect(),
        replaced: Vec::new(),
        terminated: vec!["i-keeper-a".into(), "i-keeper-b".into()],
        statement: "both instances terminated by the operator".into(),
        confirmed: true,
    };
    let LifecycleOutcome::Lost { successor, end_position: surviving_pos, .. } = node.declare_lost(lost, "orders", Db(uuid::Uuid::new_v4()), evidence).await.unwrap()
        else { panic!("the declaration makes a successor"); };
    let surviving_time = node.seats().cut_time(lost, rtdb_value::coord::Version(surviving_pos)).await.unwrap();
    node.put(successor, &[(1, "changed by successor"), (3, "inserted by successor")]).await.unwrap();
    let destination = if move_pools {
        let destination = cell.start_node_in(OTHER_POOL).await.unwrap();
        let predecessor = node.log().database(lost.0);
        cell.move_to(successor, "orders", &destination).await.unwrap();
        logkeeper_proto::Bucket::delete(cell.head_objects(), &logkeeper::locator::head_key(&predecessor.db)).await.unwrap();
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
    let fork = birth.forked(&rtdb_history::frame_facts::AlignedFacts).unwrap().expect("declared-loss birth");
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
    assert_eq!(restored.mark.cap, rtdb_value::coord::Version(surviving_pos));
    assert_eq!(restored.proof, RestoreCutProof::DeclaredLoss);
    assert_eq!(serving.session(successor).await.unwrap().docs(None).await.unwrap(), docs(&[(1, "durable")]));
    if let Some(destination) = destination { destination.kill().await; }
    node.kill().await;
}

// A declared loss's objects, collected by reachability once its successor no longer reads them.
// Setup: one cell, one node whose writer jobs run every 200 ms.
// Actions and assertions:
// 1. Create D, write each id twice and checkpoint it, so a root holds D's own files; write again; stop two of its
//    segment's keepers and declare D lost: D's head is `End { cause: Lost }`, and D′ succeeds it.
// 2. No Dispose marker is armed for D, and firing every Dispose timer settles none of D's.
// 3. The release of D's roots, witnessed by D's checked `End`, waits for D′ to register a root of its own; D′ rewrites
//    every id each round until its compaction leaves none of D's files in its roots.
// 4. Collection passes over D′ and D then leave none of D's published files and no root object of D.
// 5. The stopped keepers come back with their copies. Nobody decided about legal holds, so the key of D's last segment is
//    still there, also after a decision about another end. The decision about exactly this loss lets a pass retire it.
// Must NOT happen: D disposed through a Dispose timer; a file D′ still reads deleted; D's prefix swept while D′ reads it;
// the key of the lost segment retired before the decision.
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
    let lost: Vec<_> = segment_members(node.log(), db).await.unwrap().into_iter().take(2).collect();
    let stopped = lost.clone();
    let Head::Hot { segment: last, .. } = head(&node, db).await else { panic!("the write kept it awake") };
    for keeper in &stopped {
        cell.keepers().stop(*keeper);
    }
    let evidence = LossEvidence {
        keepers: lost.iter().map(|keeper| keeper.0).collect(),
        replaced: Vec::new(),
        terminated: vec!["i-keeper-a".into(), "i-keeper-b".into()],
        statement: "both instances terminated by the operator".into(),
        confirmed: true,
    };
    let successor = match node.declare_lost(db, "orders", Db(uuid::Uuid::new_v4()), evidence).await.unwrap() {
        LifecycleOutcome::Lost { successor, .. } => successor,
        other => panic!("the declaration answered {other:?}"),
    };
    let ended = head(&node, db).await;
    assert!(matches!(ended, Head::End { cause: EndCause::Lost { .. }, .. }), "D is lost");
    let lost = LostEnd::checked(db.0, &ended).unwrap();
    assert_eq!(lost.successor(), successor.0, "D's End names D′");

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

    let erasure = node.collection().erasure(node.storage());
    let collector = node.collection().reclamation(&erasure, rtdb_log::KeeperTime::new(&node.log().database(db.0)));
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
        collector.collect_db(&node.log().database(successor.0)).await.unwrap();
        collector.collect_db(&node.log().database(db.0)).await.unwrap();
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

    for keeper in &stopped { cell.keepers().restart(*keeper); }
    let log = node.log().database(db.0);
    let heads = node.acts().heads();
    let named = LossNamed::of(lost, log.loss_line(&log.head().await.unwrap()).await.unwrap()).unwrap();
    let decision = LossHoldDecision::Released { statement: [7; 32] };
    collector.collect_db(&log).await.unwrap();
    assert!(matches!(heads.loss_holds(db).await.unwrap(), Some(LossHolds { loss, state: LossHoldState::Waiting { .. }, .. }) if loss == named));
    let other = LossNamed { end_version: rtdb_value::coord::Version(named.end_version.0 + 1), ..named };
    assert_eq!(heads.decide_loss_holds(other.admit(rtdb_history::disposal::Custody::Standalone, decision).unwrap()).await.unwrap(), LossHoldsAnswer::Refused(LossDecisionRefusal::OtherLoss));
    assert!(collector.collect_db(&log).await.unwrap().pending > 0, "the pass over D stays owed");
    assert!(matches!(cell.segment_key(POOL, db, last).await.unwrap(), SegmentKey::Present(_)), "nobody decided about this loss");

    assert!(matches!(heads.decide_loss_holds(named.admit(rtdb_history::disposal::Custody::Standalone, decision).unwrap()).await.unwrap(), LossHoldsAnswer::Holds(holds) if holds.settled()));
    for _ in 0..60 {
        collector.collect_db(&log).await.unwrap();
        if cell.segment_key(POOL, db, last).await.unwrap() == SegmentKey::Retired { break; }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    assert_eq!(cell.segment_key(POOL, db, last).await.unwrap(), SegmentKey::Retired, "the decision lets a pass retire the key");
    node.kill().await;
}

// A declared loss of the last two segments, whose remains wait for the decision about legal holds.
// Setup: one cell, nodes A and B.
// Actions and assertions:
// 1. A creates D, writes (1,"kept"), checkpoints it and writes (2,"given up"), acknowledged on S1. A dies. B seals S2 over S1
//    and opens no writer, so no checkpoint covers the end of S1.
// 2. Every member of S1 and of S2 stops. The declaration names all of them, S1's as `replaced`. D's End has no root and
//    stands at the end of S1, above the point where D′ starts. D′ serves (1,"kept") alone.
// 3. Once D′ is rooted, a pass over D opens the wait about the start of D′, and says that commits above it can exist. It
//    keeps the keys of both segments while the keepers are silent, and after they came back with their copies.
// 4. A decision that names the End instead of the start is refused, and so is one that claims to have read to the end.
//    Nothing goes. The decision about exactly this loss lets a pass retire both keys.
// Must NOT happen: the key of S1 retired before the decision because S1 ends at D's End; the wait ended as "nothing left"
// because no keeper answers.
#[tokio::test(flavor = "multi_thread")]
async fn a_loss_of_two_segments_keeps_both_keys_until_the_decision_about_it() {
    use logkeeper_contract::Sealed;
    use rtdb_cell::lifecycle::desk::{AboveEnd, NoneStandsBasis};

    let cell = Cell::new();
    let first = cell.start_node().await.unwrap();
    let node = cell.start_node().await.unwrap();
    let db = cell.create("orders", &first).await.unwrap();
    first.put(db, &[(1, "kept")]).await.unwrap();
    first.checkpoint(db).await.unwrap();
    let (given_up, _) = first.put_recorded(db, &[(2, "given up")]).await.unwrap();
    first.kill().await;

    let log = node.log().database(db.0);
    let before = log.head().await.unwrap();
    let older = before.value.segment().expect("A left D awake");
    let ids = |segment: &SegmentRef| segment.members().iter().map(|member| member.keeper).collect::<Vec<_>>();
    // S2 goes onto the keepers of S1, so that enough others are left for the witnessed time and for D′.
    let others: Vec<_> = cell.keepers().members().into_iter().map(|member| member.keeper).filter(|keeper| !ids(&older).contains(keeper)).collect();
    for keeper in &others { cell.keepers().stop(*keeper); }
    let mut sealed = None;
    for _ in 0..20 {
        match log.seal_hot_decided(&before).await {
            Ok(hot) => { sealed = Some(hot); break; }
            Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }
    let Some(Sealed::Hot { head: over, writer }) = sealed else { panic!("the quorum of S1 takes S2") };
    drop(writer);
    for keeper in &others { cell.keepers().restart(*keeper); }
    let last = over.value.segment().expect("D is awake on S2");
    assert!(matches!(&last.genesis.predecessor, Predecessor::Segment { id, .. } if *id == older.id));
    let stopped: std::collections::BTreeSet<KeeperId> = ids(&older).into_iter().chain(ids(&last)).collect();
    for keeper in &stopped { cell.keepers().stop(*keeper); }

    let evidence = LossEvidence {
        keepers: ids(&last).into_iter().map(|keeper| keeper.0).collect(),
        replaced: ids(&older).into_iter().map(|keeper| keeper.0).collect(),
        terminated: stopped.iter().map(|keeper| format!("i-keeper-{:x}", keeper.0)).collect(),
        statement: "every instance terminated and every volume deleted".into(),
        confirmed: true,
    };
    let LifecycleOutcome::Lost { successor, .. } = node.declare_lost(db, "orders", Db(uuid::Uuid::new_v4()), evidence).await.unwrap() else {
        panic!("the declaration made no successor")
    };
    let ended = log.head().await.unwrap();
    assert_eq!(ended.value.unrooted_segment().map(|header| header.id()), Some(older.id), "S1 was given up as well");
    let unread = LostEnd::checked(db.0, &ended.value).unwrap();
    let line = log.loss_line(&ended).await.unwrap();
    assert!(LossNamed::of(unread, line).is_err(), "the End alone does not say where D′ starts");
    let lost = log.surviving(&ended, unread).await.unwrap();
    let named = LossNamed::of(lost, line).unwrap();
    assert!(named.end_version.0 < given_up && given_up <= lost.end(), "{named:?} lies below the lost write {given_up}, the End does not: {lost:?}");
    assert_eq!(session_after_handoff(&node, successor).await.docs(None).await.unwrap(), docs(&[(1, "kept")]));

    let erasure = node.collection().erasure(node.storage());
    let collector = node.collection().reclamation(&erasure, rtdb_log::KeeperTime::new(&log));
    let heads = node.acts().heads();
    let both_kept = async |when: &str| {
        for segment in [older.id, last.id] {
            assert!(matches!(cell.segment_key(POOL, db, segment).await.unwrap(), SegmentKey::Present(_)), "{when}: {segment:?}");
        }
    };
    let waits = async || matches!(heads.loss_holds(db).await.unwrap(), Some(LossHolds { state: LossHoldState::Waiting { .. }, .. }));
    for round in 0..60 {
        node.put(successor, &[(3, if round % 2 == 0 { "even" } else { "odd" })]).await.unwrap();
        node.checkpoint(successor).await.unwrap();
        // The pass can fail while the keepers are silent. What it left is judged below.
        let _ = collector.collect_db(&log).await;
        if heads.loss_holds(db).await.unwrap().is_some() { break; }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let opened = heads.loss_holds(db).await.unwrap().expect("a rooted successor lets a pass open the wait");
    assert_eq!((opened.loss, opened.above_end), (named, AboveEnd::Unknown), "the wait is about the start of D′");
    let _ = collector.collect_db(&log).await;
    both_kept("no keeper answers").await;
    assert!(waits().await, "silence is not nothing left");

    for keeper in &stopped { cell.keepers().restart(*keeper); }
    let decision = LossHoldDecision::Released { statement: [7; 32] };
    let read = LossHoldDecision::NoneStands { database: db.0, version: rtdb_value::coord::Version(lost.end()), basis: NoneStandsBasis::ReadToEnd };
    for (about, answer, refusal) in [
        (LossNamed { end_version: rtdb_value::coord::Version(lost.end()), ..named }, decision, LossDecisionRefusal::OtherLoss),
        (named, read, LossDecisionRefusal::UnreadAboveEnd),
    ] {
        assert_eq!(heads.decide_loss_holds(about.admit(rtdb_history::disposal::Custody::Standalone, answer).unwrap()).await.unwrap(), LossHoldsAnswer::Refused(refusal));
        assert!(collector.collect_db(&log).await.unwrap().pending > 0, "the pass over D stays owed");
        both_kept("nobody decided about this loss").await;
        assert!(waits().await);
    }

    assert!(matches!(heads.decide_loss_holds(named.admit(rtdb_history::disposal::Custody::Standalone, decision).unwrap()).await.unwrap(), LossHoldsAnswer::Holds(holds) if holds.settled()));
    for segment in [older.id, last.id] {
        for _ in 0..60 {
            if cell.segment_key(POOL, db, segment).await.unwrap() == SegmentKey::Retired { break; }
            collector.collect_db(&log).await.unwrap();
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        assert_eq!(cell.segment_key(POOL, db, segment).await.unwrap(), SegmentKey::Retired, "the decision lets a pass retire {segment:?}");
    }
    node.kill().await;
}

// Erase.
// Setup: one cell, one node.
// Actions and assertions:
// 1. Create P, write (1,"personal"),(2,"kept"); take cut `written`; fork child C at the head (`Fork { parent: c_P,
//    cap }`). Copy every sealed unit from S3 to a backup store.
// 2. `erase(P, [1])`; take cut `erased`; run the erasure job: its ledger reaches P and C, punctures > 0 leaves, and
//    its audit finds no erased version.
// 3. P and C read `{2:"kept"}` at `written`, at `erased` and at the head.
// 4. Every backup copy whose leaf was punctured refuses `rtdb/unit-unreadable`; at least one does.
// 5. Log copies: the writer rolls P's segment within D_SEG, a checkpoint covers it, and the drop deletes its K_S
//    (`keys/e2e/db/<P>/seg/<S>` absent); the keepers' bytes of that segment then open under no key. That bounds the log copy
//    of the erased entity at D_SEG + flush + drop.
// Must NOT happen: row 1 readable at any cut in P or C; a K_S of the erased history surviving a covered drop.
#[tokio::test(flavor = "multi_thread")]
async fn an_erased_entity_reads_absent_at_every_cut_in_the_issuer_and_a_fork_child_and_its_key_bytes_are_gone() {
    let cell = Cell::new();
    let node = cell.start_node_with(NodeOptions { segment_lifetime: Some(Duration::from_secs(2)), ..NodeOptions::default() }).await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    let session = node.session(parent).await.unwrap();
    node.put(parent, &[(1, "personal"), (2, "kept")]).await.unwrap();
    let (Head::Hot { segment: logged, genesis, .. }, _) = node.head_version(parent).await.unwrap() else { panic!("the write woke it") };
    let written = cut().await;
    let (child, _) = node.fork(parent, "child", None, None).await.unwrap();

    let (backup, units) = cell.backup_units().await;

    node.erase(parent, &[1]).await.unwrap();
    let erased = cut().await;
    drop(session);

    let outcomes = Collector::over(&node.collection().erasure(node.storage()), rtdb_log::KeeperTime::new(&node.log().database(parent.0))).run_erasures(parent.0).await.unwrap();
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

    let (opened, _) = backup.open_with_retirement(&rtdb_blob::StorageRoot::root()).unwrap();
    let (copies, _) = rtdb_unit_store::unit_store::UnitStore::open_provider(opened, Arc::clone(node.keyrings()), rtdb_unit_store::unit_store::PlaintextTier::Off).unwrap();
    let mut unreadable = 0;
    for key in &units {
        if let Err(error) = copies.read_object(key, ObjectRead::Whole).await {
            assert_eq!(rtdb_value::error::Anomaly::from(error).code.name, "rtdb/unit-unreadable");
            unreadable += 1;
        }
    }
    assert!(unreadable > 0, "a copy taken before the erase no longer opens once its leaf is punctured");

    // One member is down through the drop, so it keeps whatever bytes of the erased row's segment it held.
    let kept = genesis.members[0].keeper;
    cell.keepers().stop(kept);
    rolled_past(&node, parent, logged).await;
    put_after_roll(&node, parent, &[(3, "after the roll")]).await;
    assert!(retired(&cell, parent, logged).await, "the drop under a covering checkpoint deletes the K_S of the erased row's segment");
    let reading = node.read_segment(&SegmentRef::new(genesis), Lsn(1)).await;
    assert!(reading.is_err(), "a reader of the erased row's log copy is refused once its key is gone: {reading:?}");
    cell.keepers().restart(kept);
    if let Ok(records) = cell.stored(POOL, kept, logged).await.unwrap() {
        assert!(records.iter().all(|(_, record)| !contains(&record.bytes, b"personal")), "what the keeper kept is ciphertext");
        assert_eq!(cell.segment_key(POOL, parent, logged).await.unwrap(), SegmentKey::Retired, "and no key opens it");
    }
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
    let (child, _) = node.fork(parent, "zebranamechild", None, None).await.unwrap();
    node.erase(parent, &[1]).await.unwrap();
    let outcomes = Collector::over(&node.collection().erasure(node.storage()), rtdb_log::KeeperTime::new(&node.log().database(parent.0))).run_erasures(parent.0).await.unwrap();
    let outcome = outcomes.values().next().expect("the erase has a ledger entry");
    assert!(outcome.reached.contains(&child.0) && outcome.punctured > 0, "{outcome:?}");

    node.put(parent, &[(9, "zebracorn awake")]).await.unwrap();
    node.seats().held(parent).expect("the healthy parent is held").maintenance().retained_root(None).await.unwrap();
    let evidence = LossEvidence {
        keepers: segment_members(node.log(), parent).await.unwrap().into_iter().take(2).map(|keeper| keeper.0).collect(),
        replaced: Vec::new(),
        terminated: vec!["i-zebrainstance-a".into(), "i-zebrainstance-b".into()],
        statement: "zebrastatement: both instances terminated by the operator".into(),
        confirmed: true,
    };
    let successor = Db(uuid::Uuid::new_v4());
    let refused = node.declare_lost(parent, "zebranameparent", successor, evidence).await.unwrap_err();
    assert_eq!(refused.code, rtdb_cell_records::errors::LOSS_REFUTED, "every keeper of a healthy database answers the fence");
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
    let payload = |bytes: &[u8]| [&b"zebraname"[..], b"zebrainstance", b"zebrastatement"].iter().any(|text| contains(bytes, text));
    let (ended, _) = node.head_version(successor).await.unwrap();
    let Head::End { end: _, root, chain: _, basis, cause, last_masking: _ } = &ended else { panic!("D′'s head ends: {ended:?}") };
    assert!(matches!(cause, EndCause::Terminal { memo, .. } if memo.is_empty()), "D′ ends by its drop, unlost, with no successor: {cause:?}");
    let RootBasis::Fork { parent: born_of, cap: _ } = basis else { panic!("D′ is born on its parent's checkpoint: {basis:?}") };
    assert_eq!(born_of.db.db.0, parent.0.as_u128(), "the head names the parent by id");
    let born = ColdRoot::decode(root.as_ref().expect("an ended Cold head keeps its root")).unwrap();
    let ColdRoot::Fork(ForkRoot { parent: from, cut, .. }) = &born else { panic!("D′'s root forks the parent: {born:?}") };
    assert_eq!((*from, cut), (parent.0, &ForkCut::DeclaredLoss { lost: parent.0, inherited: None }), "the root names the parent by id");
    let head_keys: Vec<String> = logkeeper_proto::Bucket::list(cell.head_objects(), logkeeper::locator::HEAD_ROOT).await.unwrap().into_iter().filter(|key| names(key)).collect();
    assert_eq!(head_keys.len(), 1, "{head_keys:?}");
    let (head_bytes, _) = logkeeper::Objects::get(cell.head_objects(), &head_keys[0]).await.unwrap().expect("the End head stays");
    assert!(!payload(&head_bytes), "D′'s End head holds a name or a label");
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
            Err(rtdb_blob::error::Error::MissingObject(_)) => continue,
            Err(error) => panic!("{} could not be read from the provider: {error}", object.key),
        };
        assert!(!contains(&bytes, b"zebracorn"), "{} holds a written value in plaintext", object.key);
        assert!(!raw_secret(object.key.as_str(), &bytes), "{} holds a raw secret", object.key);
        let sealed = rtdb_unit_store::unit::stored_length(&object.key, &bytes).is_ok_and(|length| length == bytes.len() as u64)
            && rtdb_unit_store::unit::UnitHeader::parse(&object.key, &bytes).is_ok();
        if sealed {
            units += 1;
        } else if !passthrough(object.key.as_str()) {
            stray.push(object.key.to_string());
        }
    }
    assert!(units > 0, "the store holds sealed units");
    assert!(stray.is_empty(), "objects neither sealed nor in a passthrough family: {stray:#?}");
    assert_eq!(node.incidents.count(rtdb_erasure::incidents::UNSEALED_TOTAL), 0, "no erase or audit reached an unsealed object");
    node.kill().await;
}

// Segment-key drop.
// A park supplies a sealed checkpoint through the exact recovered end.
// Drop the segment with one keeper missing the ciphertext deletion request.
// The key must retire even though that keeper retains the bytes.
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_segments_key_leaves_its_keeper_bytes_unreadable() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let db = cell.create("orders", &node).await.unwrap();
    node.put(db, &[(1, "plaintext-one"), (2, "plaintext-two")]).await.unwrap();
    let (Head::Hot { segment, genesis, .. }, version) = node.head_version(db).await.unwrap() else { panic!("the write woke it") };
    assert_eq!(version, HeadVersion(2));
    assert!(matches!(cell.segment_key(POOL, db, segment).await.unwrap(), SegmentKey::Present(_)));
    let kept = genesis.members[0].keeper;
    let before = cell.stored(POOL, kept, segment).await.unwrap().unwrap();
    assert!(!before.is_empty(), "the keeper has records to retain");
    assert!(before.iter().all(|(_, record)| !contains(&record.bytes, b"plaintext-one")
        && !contains(&record.bytes, b"plaintext-two")), "keepers hold ciphertext only");

    cell.omit_keeper_drop(kept, segment);
    node.park(db).await.unwrap();
    assert!(matches!(head(&node, db).await, Head::Cold(_)));
    assert_eq!(cell.segment_key(POOL, db, segment).await.unwrap(), SegmentKey::Retired);
    let segment_ref = SegmentRef::new(genesis);
    assert_eq!(node.read_segment(&segment_ref, Lsn(1)).await, Err(Refusal::Punctured));

    let after = cell.stored(POOL, kept, segment).await.unwrap().unwrap();
    assert!(
        after.len() >= before.len() && after.iter().zip(&before).all(|((at, kept), (original_at, original))|
            at == original_at && kept.bytes == original.bytes),
        "the keeper retained the original ciphertext through the park's additional appends",
    );
    // The missed keeper is still owed, however often it is asked in vain, and its bytes go once it answers.
    let releases = node.keeper_releases();
    let pass = releases.pass(None).await.unwrap();
    assert_eq!((pass.visited, pass.settled), (1, 0), "a keeper that missed the drop keeps the row");
    assert!(holds(&cell, kept, segment).await);
    cell.deliver_keeper_drops();
    settle_one(&releases).await;
    assert!(!holds(&cell, kept, segment).await, "the keeper freed the segment");
    assert_eq!(releases.pass(pass.after.as_ref()).await.unwrap().visited, 0);
    assert_eq!(written(&node, db).await, docs(&[(1, "plaintext-one"), (2, "plaintext-two")]), "every row reads from the checkpoint");
    node.kill().await;
}

/// Asks the keepers until one row settles. A keeper that dropped the segment signs it only after its next checkpoint, when
/// none of its files holds the records.
async fn settle_one(releases: &rtdb_cell::keeper_releases::KeeperReleases) {
    let patience = tokio::time::Instant::now() + Duration::from_secs(60);
    let mut after = None;
    loop {
        let pass = releases.pass(after.as_ref()).await.unwrap();
        if pass.settled > 0 { return; }
        after = pass.after;
        assert!(tokio::time::Instant::now() < patience, "the keepers never signed the drop");
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// Whether `keeper` still stores a record of `segment`.
async fn holds(cell: &Cell, keeper: KeeperId, segment: SegmentId) -> bool {
    cell.stored(POOL, keeper, segment).await.unwrap().is_ok_and(|records| !records.is_empty())
}

fn contains(haystack: &[u8], needle: &[u8]) -> bool { haystack.windows(needle.len()).any(|window| window == needle) }

// ---------------------------------------------------------------------------------------------------------------------
// M4 plan: scenarios not yet written. Each body is `todo!()` until the hooks in the end-to-end harness's M4 plan exist.
// ---------------------------------------------------------------------------------------------------------------------

/// A birth that has not bound its database yet can still finish, so a wake of it is told to ask again and not that it is gone.
#[tokio::test(flavor = "multi_thread")]
async fn a_wake_of_a_database_whose_birth_is_under_way_asks_again() {
    use rtdb_cell_records::records::NamedRecord;

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let db = Db(uuid::Uuid::new_v4());
    assert_eq!(node.wake(db).await.unwrap(), Verdict::Gone, "nobody created it");
    let statement = rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap();
    let birth = NamedRecord { name: None, ..NamedRecord::new("unused", statement) };
    let at = rtdb_cell_records::records::Cell::new(support::CELL);
    node.registers().control_records().create_named(&at, db, &birth).await.unwrap();
    assert_eq!(node.wake(db).await.unwrap_err().code, rtdb_cell_records::errors::DATABASE_UNDER_WAY);
    node.kill().await;
}

// A pool move parks the database, transfers the single head, and publishes
// the route. The destination wakes it in the next head version. Both pools
// observe the same head throughout, and the old placement redirects.
#[tokio::test(flavor = "multi_thread")]
async fn a_pool_move_rehomes_one_head_with_continuous_versions() {
    let cell = Cell::new();
    let first = cell.start_node().await.unwrap();
    let second = cell.start_node_in(OTHER_POOL).await.unwrap();
    let db = cell.create("orders", &first).await.unwrap();
    first.put(db, &[(1, "moved")]).await.unwrap();
    let (Head::Hot { segment: s1, writer, .. }, version) = first.head_version(db).await.unwrap() else { panic!("the write woke it") };
    assert_eq!((writer, version), (first.writer_key(), HeadVersion(2)));

    let route = cell.move_to(db, "orders", &second).await.unwrap();
    let (adopted, version) = second.head_version(db).await.unwrap();
    assert_eq!(first.head_version(db).await.unwrap(), (adopted.clone(), version));
    assert!(matches!(adopted, Head::Cold(_)));
    assert_eq!(route.pool, second.pool());

    let session = second.session(db).await.unwrap();
    let serving = second.log().database(db.0).observe_head().await.unwrap();
    let Head::Hot { segment: s2, writer, genesis } = &serving.head.value else { panic!("the session woke it") };
    assert_eq!((*writer, genesis.db.pool.name.as_str()), (second.writer_key(), OTHER_POOL));
    assert_eq!(serving.last_seal.0, version.0 + 1, "the destination wakes from the adopted head");
    let revisions = cell.head_cases(db);
    assert_eq!(revisions.applied.first().unwrap().version, HeadVersion(1));
    assert!(revisions.applied.windows(2).all(|pair| pair[1].version.0 == pair[0].version.0 + 1),
        "both pools advance the one head without gaps");
    assert!(matches!(cell.segment_key(OTHER_POOL, db, *s2).await.unwrap(), SegmentKey::Present(_)), "the woken segment has its K_S");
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
    let written = second.head_version(db).await.unwrap();
    assert_eq!(cell.move_to(db, "orders", &second).await.unwrap().generation, route.generation);
    assert_eq!(second.head_version(db).await.unwrap(), written, "repeating the placement changes nothing");
    assert_eq!(cell.segment_key(POOL, db, s1).await.unwrap(), SegmentKey::Retired, "the park dropped S1 under its checkpoint");

    // S1 is still on the old pool's keepers, so that pool may not retire until its own node has freed it.
    let (records, old) = (first.registers().control_records(), first.pool());
    assert!(records.pool_holds_segments(&old).await.unwrap());
    let elsewhere = second.keeper_releases();
    assert_eq!(elsewhere.pass(None).await.unwrap().visited, 0, "the new pool never answers for the old pool's keepers");
    let releases = first.keeper_releases();
    releases.holds().pass().await.unwrap();
    assert!(records.pool_holds_segments(&old).await.unwrap(), "a row still names the old pool");
    settle_one(&releases).await;
    releases.holds().pass().await.unwrap();
    assert!(!records.pool_holds_segments(&old).await.unwrap());
    first.kill().await;
    second.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pool_move_creates_the_destination_with_the_committed_floor() {
    use rtdb_cell::head_evidence::ConfirmedKind;
    use rtdb_cell_records::floor_evidence::FloorEvidence;
    use rtdb_log::restorable_floor::RestorableFloor;

    let cell = Cell::new();
    let first = cell.start_node().await.unwrap();
    let second = cell.start_node_in(OTHER_POOL).await.unwrap();
    let db = cell.create("orders", &first).await.unwrap();
    let (position, time) = first.put_recorded(db, &[(1, "kept")]).await.unwrap();
    first.put(db, &[(2, "later")]).await.unwrap();
    first.park(db).await.unwrap();
    let source = first.log().database(db.0);
    let floor = RestorableFloor { position, time_micros: Some(time) };
    let raised = source.raise_restorable_floor(source.observe_head().await.unwrap(), floor, logkeeper_contract::Lsn(floor.position)).await.unwrap();

    cell.move_to(db, "orders", &second).await.unwrap();
    let shared = source.observe_head().await.unwrap();
    let adopted = second.log().database(db.0).observe_head().await.unwrap();
    assert_eq!(adopted.head, shared.head);
    assert_eq!(adopted.head.pool.name.as_str(), OTHER_POOL);
    assert!(adopted.head.version.0 > raised.version.0);
    assert_eq!(RestorableFloor::from_head(&adopted.head).unwrap(), floor);
    assert_eq!(RestorableFloor::recorded_lsn(&adopted.head).unwrap(), RestorableFloor::recorded_lsn(&raised).unwrap());
    let observed = second.head_evidence(db).await.unwrap();
    let ConfirmedKind::Parked { restorable_floor: FloorEvidence::Exact { floor: reported, boundary }, .. } = observed.kind
        else { panic!("Heads reports the raised floor"); };
    assert_eq!(reported, floor);
    assert_eq!(boundary.position(), Lsn(position));
    assert_eq!(boundary.cut().version(), rtdb_value::coord::Version(position));
    assert_eq!(boundary.frame().position().unwrap(), boundary.position());
    assert_eq!(boundary.frame().home_version(&rtdb_history::frame_facts::AlignedFacts).unwrap(), boundary.cut().version());
    first.kill().await;
    second.kill().await;
}

// Planned handoff.
// Setup: one cell, nodes A and B, both live.
// Actions and assertions:
// 1. A creates D (v=1), writes (1,"handed off"): `Hot { S1, writer: A }`, v=2.
// 2. Hand D from A to B. Fence first: A's S1 is fenced by a quorum (E = S1's end) before anything else changes, and A
//    acknowledges no write after the fence.
// 3. B seals in the revision immediately after its fenced predecessor. S2's genesis contains S1's fence
//    certificate at E(S1), and `keys/e2e/db/<D>/seg/<S2>` exists before the seal.
// 4. A redirects: a session or write sent to A for D is redirected to B (not served, not refused as unavailable).
// 5. B reads `{1:"handed off"}`; a write through the redirected client lands on B.
// Must NOT happen: two `Hot` writers acknowledging writes at once; a gap before B's seal; A writing after
//    the fence; a member-record timeout being needed (no MEMBER_TTL wait).
#[tokio::test(flavor = "multi_thread")]
async fn a_planned_handoff_fences_first_and_the_successor_claims_at_the_next_version_while_the_old_node_redirects() {
    let cell = Cell::new();
    let first = cell.start_node().await.unwrap();
    let second = cell.start_node().await.unwrap();
    let db = cell.create("orders", &first).await.unwrap();
    first.put(db, &[(1, "handed off")]).await.unwrap();
    let (Head::Hot { segment: s1, writer, genesis: g1 }, version) = first.head_version(db).await.unwrap() else { panic!("the write woke it") };
    assert_eq!((writer, version), (first.writer_key(), HeadVersion(2)));

    let started = std::time::Instant::now();
    let mut phases = Vec::new();
    first.agent().mover().move_to(rtdb_value::coord::DatabaseId::from(db.0), &second.identity().node().to_string()).await.unwrap();
    phases.push(("handoff", started.elapsed()));
    let fenced = g1.members.iter().filter(|member| cell.keepers().state(member.keeper, s1).is_some_and(|state| state.is_fenced())).count();
    assert!(fenced >= 2, "a quorum fenced S1 ({fenced} of 3)");

    let claimed = second.log().database(db.0).observe_head().await.unwrap();
    let Head::Hot { segment: s2, writer, ref genesis } = claimed.head.value else { panic!("the claim sealed a Hot head") };
    assert_eq!(writer, second.writer_key());
    let version = claimed.last_seal;
    let revisions = cell.head_cases(db);
    let at = revisions.applied.iter().position(|revision| revision.version == version).expect("the claim has a recorded seal");
    let predecessor = &revisions.applied[at - 1];
    assert_eq!(version.0, predecessor.version.0 + 1);
    assert!(matches!(predecessor.head, Head::Hot { segment, .. } if segment == s1));
    let Predecessor::Segment { id, fence, .. } = &genesis.predecessor else { panic!("S2 continues S1: {:?}", genesis.predecessor) };
    assert_eq!(*id, s1);
    assert!(fence.replies.len() >= 2, "S2's predecessor carries S1's fence certificate");
    assert!(matches!(cell.segment_key(POOL, db, s2).await.unwrap(), SegmentKey::Present(_)), "S2's K_S exists");

    phases.push(("head checks", started.elapsed()));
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
    assert!(retired(&cell, db, s1).await, "S1's K_S is retired once the claim's boundary root registers");
    let serving = second.log().database(db.0).observe_head().await.unwrap();
    assert_eq!(serving.last_seal, version, "writes preserve the serving seal");
    assert_eq!(serving.writer_epoch.0, 3);
    assert!(matches!(serving.head.value, Head::Hot { segment, writer, .. } if segment == s2 && writer == second.writer_key()));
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
            let Head::Hot { writer, .. } = head(&roomy, db).await else { panic!("the drain hands the database over") };
            assert_eq!(writer, roomy.writer_key(), "dead: {dead}");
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
        let Head::Hot { writer, .. } = head(&roomy, db).await else { panic!("the drain hands the database over") };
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
    let before = holder.head_version(db).await.unwrap().1;

    let moved = other.agent().mover().move_to(rtdb_value::coord::DatabaseId::from(db.0), &holder.identity().node().to_string()).await;
    let refused = moved.unwrap_err();
    assert_eq!(refused.code, rtdb_cell_records::errors::MOVE_TO);
    assert_eq!(refused.effect(), rtdb_value::error::OutcomeEffect::NotApplied);
    assert_eq!(holder.head_version(db).await.unwrap().1, before);
    holder.kill().await;
    other.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_explicit_handoff_to_the_source_node_reseats_through_the_pinned_frame() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let db = cell.create("orders", &node).await.unwrap();
    node.put(db, &[(1, "same node")]).await.unwrap();
    let log = node.log().database(db.0);
    let original = log.observe_head().await.unwrap();

    node.agent().mover().move_to(rtdb_value::coord::DatabaseId::from(db.0), &node.identity().node().to_string()).await.unwrap();
    let successor = log.observe_head().await.unwrap();
    assert!(successor.writer_epoch > original.writer_epoch);
    assert_ne!(successor.head.value.segment().unwrap().id, original.head.value.segment().unwrap().id);
    assert_eq!(successor.head.value.segment().unwrap().genesis.writer, node.writer_key());
    node.kill().await;
}

// A node's writer key outlives a tenure (13 C03-1).
// Setup: one cell, one node, the writer tick stalled at an hour.
// Actions and assertions:
// 1. Create D and write on it: the node holds tenure E1's seat.
// 2. Seal D's head onward under the node's own identity, outside the seat, as a later tenure E2 of the same node. Its
//    writer is dropped.
// 3. Wake D on the node. The held seat is not E2's, so it is released and the wake seals onward: the answer accepts at
//    the epoch the head now records, above E2, over a fresh seat that accepts a write.
// Must NOT happen: an accept that names E2 while it holds E1's seat; the stale seat held on until the next writer tick.
#[tokio::test(flavor = "multi_thread")]
async fn a_wake_never_accepts_over_a_held_seat_of_an_earlier_tenure_of_its_node() {
    use rtdb_cell::agent::residency::WakeKind;
    use rtdb_value::coord::DatabaseId;

    let cell = Cell::new();
    let node = cell.start_node_with(NodeOptions { writer_tick: Some(Duration::from_secs(3600)), ..NodeOptions::default() }).await.unwrap();
    let db = cell.create("orders", &node).await.unwrap();
    node.put(db, &[(1, "first tenure")]).await.unwrap();
    let session = node.session(db).await.unwrap();
    assert_eq!(session.docs(None).await.unwrap(), docs(&[(1, "first tenure")]));
    let held = node.seats().held(db).expect("the write seated D");
    let log = node.log().database(db.0);
    let first = log.observe_head().await.unwrap();

    // An idle writer appends nothing, so a fence that carries no holder proof lands once `q` has passed.
    tokio::time::sleep(Q + Duration::from_millis(200)).await;
    drop(log.seal_hot_at(first.head.version).await.unwrap());
    let later = log.observe_head().await.unwrap();
    assert!(later.writer_epoch > first.writer_epoch);
    assert!(matches!(later.head.value, Head::Hot { writer, .. } if writer == node.writer_key()), "the head still names this node");

    let (verdict, hold) = node.agent().residency().wake(DatabaseId::from(db.0), WakeKind::Demand).await.unwrap();
    let Verdict::Accept { scope } = verdict else { panic!("the node wins its own head again: {verdict:?}") };
    let seated = log.observe_head().await.unwrap();
    assert!(seated.writer_epoch > later.writer_epoch, "the wake sealed onward");
    assert_eq!(scope.r#ref.writer_epoch, seated.writer_epoch.0, "the scope names the tenure of the seat it holds");
    assert!(!Arc::ptr_eq(&held, &node.seats().held(db).expect("the wake seated D")));
    placement_ended(&session, "the same node won the database again in another tenure").await;
    drop((held, hold));
    node.put(db, &[(2, "last tenure")]).await.unwrap();
    assert_eq!(written(&node, db).await, docs(&[(1, "first tenure"), (2, "last tenure")]));
    node.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_delayed_handoff_cannot_seat_over_an_annex_revision() {
    let cell = Cell::new();
    let first = cell.start_node().await.unwrap();
    let second = cell.start_node().await.unwrap();
    let db = cell.create("orders", &first).await.unwrap();
    first.put(db, &[(1, "before handoff")]).await.unwrap();
    let budget = &rtdb_cell_membership::dispatch::DispatchBudget::within(&rtdb_effects::system::monotonic(), Duration::from_secs(30));
    let handed = first.acts().move_writer(db, budget).await.unwrap().unwrap();
    let log = second.log().database(db.0);
    let before = log.observe_head().await.unwrap();
    assert_eq!(before.head.version.0, handed.version);

    let standing = rtdb_cell_records::standing::Standing::read_live(&log, &before.head).await.unwrap();
    let writer_epoch = before.writer_epoch;
    let revised = log.compare_control_annex(before.into_head(), standing.encode().unwrap()).await.unwrap();
    assert!(revised.version.0 > handed.version);
    assert_eq!(log.observe_head().await.unwrap().writer_epoch, writer_epoch);

    let expected = HeadVersion(handed.version);
    let error = second.agent().residency().seal_handoff(
        rtdb_value::coord::DatabaseId::from(db.0), expected, handed.last_writer,
    ).await.err().unwrap();
    assert!(error.is(&rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::HeadMoved)));
    assert!(matches!(log.seal_hot_at(expected).await,
        Err(WriteError::Definite(Refusal::HeadMoved { current })) if *current == revised
    ));
    assert_eq!(log.head().await.unwrap(), revised);
    assert!(second.seats().held(db).is_none());
    first.kill().await;
    second.kill().await;
}

/// Quarantines the head of `db` as `node` reads it, and answers the head before and after the mark.
async fn quarantined(node: &Node, db: Db) -> (logkeeper_contract::Versioned<Head>, logkeeper_contract::Versioned<Head>) {
    use rtdb_cell_records::standing::{Quarantine, Standing, StandingEvent};

    let log = node.log().database(db.0);
    let judged = log.observe_head().await.unwrap().into_head();
    let marked = Standing::read_live(&log, &judged).await.unwrap()
        .step(StandingEvent::RecordQuarantine(Quarantine { evidence_digest: [7; 32], verified_through: None })).unwrap();
    let after = log.compare_control_annex(judged.clone(), marked.encode().unwrap()).await.unwrap();
    (judged, after)
}

// A takeover and a late quarantine.
// Setup: one cell, nodes A and B. A serves D and dies.
// Actions and assertions:
// 1. B reads D's head at version v, unmarked. That read is what its takeover is decided on.
// 2. A quarantine lands at v+1.
// 3. A is absent and its keepers are silent, so nothing but the mark stands in B's way. B's seal, decided at v, answers
//    HeadMoved and leaves the marked head as it is.
// 4. B wakes D from the head as it is now: refused as quarantined, no seat, the same head.
// Must NOT happen: a head without the mark; a writer on B.
#[tokio::test(flavor = "multi_thread")]
async fn a_takeover_decided_before_a_quarantine_never_erases_it() {
    let cell = Cell::new();
    let first = cell.start_node().await.unwrap();
    let second = cell.start_node().await.unwrap();
    let db = cell.create("orders", &first).await.unwrap();
    first.put(db, &[(1, "acknowledged")]).await.unwrap();
    first.kill().await;

    let (judged, marked) = quarantined(&second, db).await;
    assert!(marked.version > judged.version);
    tokio::time::sleep(MEMBER_TTL + Q * 2).await;

    let log = second.log().database(db.0);
    assert!(matches!(log.seal_hot_decided(&judged).await,
        Err(WriteError::Definite(Refusal::HeadMoved { current })) if *current == marked
    ));
    let refused = second.wake(db).await.err().expect("a quarantined database seats no writer");
    assert_eq!(refused.code.name, rtdb_value::error::WRITER_QUARANTINED);
    assert_eq!(log.head().await.unwrap(), marked, "the mark stands");
    assert!(second.seats().held(db).is_none());
    second.kill().await;
}

// A mark over a live writer: the next wake answers for the marked head, not for the seat it still holds.
#[tokio::test(flavor = "multi_thread")]
async fn a_wake_never_accepts_over_a_held_seat_whose_head_is_quarantined() {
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
    assert_eq!(node.log().database(db.0).head().await.unwrap(), marked);
    node.kill().await;
}

async fn standing(node: &Node, db: Db) -> rtdb_cell_records::standing::Standing {
    let log = node.log().database(db.0);
    let head = log.head().await.unwrap();
    rtdb_cell_records::standing::Standing::read_live(&log, &head).await.unwrap()
}

/// Waits, without waking `db`, until `node` holds no writer of it.
async fn released(node: &Node, db: Db) {
    tokio::time::timeout(Duration::from_secs(30), async {
        while node.seats().held(db).is_some() { tokio::time::sleep(Duration::from_millis(50)).await; }
    }).await.expect("the writer tick releases the held writer");
}

/// Clears `db`'s quarantine at `held` once the keepers find its last writer silent.
async fn cleared(node: &Node, db: Db, held: &[u8]) {
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            match node.acts().clear_quarantine(db, held).await {
                Ok(outcome) => return assert_eq!(outcome, LifecycleOutcome::QuarantineCleared { database: db }),
                Err(_) => tokio::time::sleep(Duration::from_millis(200)).await,
            }
        }
    }).await.expect("the quarantine clears at the held batch");
}

// A due that waits for a live node which holds no writer.
// Setup: the first node serves a fork, and its seat is released. The head still names it, and its member record is live.
// Actions and assertions: the second node fires the fork's awake due. The first node seats the fork again and the due is done.
// Must NOT happen: a due that answers done while nothing writes the fork; a seal by the second node.
#[tokio::test(flavor = "multi_thread")]
async fn an_awake_due_ends_only_after_the_live_node_that_the_head_names_writes_again() {
    use rtdb_cell_due::due_runner::FireOutcome;

    let cell = Cell::new();
    let first = cell.start_node().await.unwrap();
    let parent = cell.create("orders", &first).await.unwrap();
    first.put(parent, &[(1, "parent")]).await.unwrap();
    let (fork, _) = first.fork(parent, "fork", None, None).await.unwrap();
    first.put(fork, &[(2, "fork")]).await.unwrap();
    let second = cell.start_node().await.unwrap();
    let log = second.log().database(fork.0);
    let before = log.observe_head().await.unwrap();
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
    let after = log.observe_head().await.unwrap();
    assert!(after.writer_epoch > before.writer_epoch);
    assert!(matches!(after.head.value, Head::Hot { writer, .. } if writer == first.writer_key()));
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
    use rtdb_cell_due::{due_queue::DueKind, due_runner::FireOutcome};

    let cell = Cell::new();
    let first = cell.start_node().await.unwrap();
    let second = cell.start_node().await.unwrap();
    let db = cell.create("orders", &first).await.unwrap();
    let expires = cell.witness(POOL).await.unwrap().hi + 3_600_000_000;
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

// A second holder of the writer's key.
// Setup: one node serves D. Two of D's three keepers take a batch the key's thief signed just before they see the
// writer's own batch at the same positions.
// Actions and assertions:
// 1. Writes run until one is refused. At that answer the head is already marked and the evidence is stored.
// 2. With no wake, the writer tick lets the writer go.
// 3. The operator accepts the held batch. The register admits that one seal over the marked head, and D serves again
//    with every acknowledged write.
// Must NOT happen: an answered equivocation without its mark; a lost acknowledged write.
#[tokio::test(flavor = "multi_thread")]
async fn an_equivocating_writer_is_marked_before_it_answers_and_released_by_its_tick() {
    use rtdb_cell_records::standing::Standing;

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let db = cell.create("orders", &node).await.unwrap();
    node.put(db, &[(1, "row")]).await.unwrap();
    let segment = head(&node, db).await.segment().expect("a serving database");
    let robbed: Vec<_> = segment_members(node.log(), db).await.unwrap().into_iter().take(2).collect();
    cell.keepers().forge_appends(segment.id, cell.writer_key(&segment), &robbed);

    // A keeper forges only before a batch of two records or more, so the writes of a round are sent together.
    let mut acknowledged = docs(&[(1, "row")]);
    let mut next = 2;
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let ids: Vec<i64> = (next..next + 16).collect();
            next += 16;
            let answers = futures::future::join_all(ids.iter().map(|id| {
                let node = &node;
                async move { node.put_held(db, &[(*id, "row")]).await }
            })).await;
            let mut refused = false;
            for (id, answer) in ids.into_iter().zip(answers) {
                match answer {
                    Ok(()) => { acknowledged.insert(id, "row".to_owned()); }
                    Err(_) => refused = true,
                }
            }
            if refused { return; }
        }
    }).await.expect("a batch of two records meets the forged one");

    let Standing::Live { quarantine: Some(mark), .. } = standing(&node, db).await else { panic!("the answer came before the mark") };
    let evidence = node.registers().control_records()
        .read_quarantine_evidence(node.acts().cell(), db, &mark.evidence_digest).await.unwrap();
    assert_eq!(evidence.genesis, segment.genesis.bytes());
    released(&node, db).await;
    assert!(standing(&node, db).await.is_quarantined(), "letting the writer go resolves nothing");

    cleared(&node, db, &evidence.held.expect("the keepers' batch bounds what was acknowledged")).await;
    node.put(db, &[(0, "after")]).await.unwrap();
    let rows = node.session(db).await.unwrap().docs(None).await.unwrap();
    for (id, value) in acknowledged {
        assert_eq!(rows.get(&id), Some(&value), "row {id}");
    }
    node.kill().await;
}

// A mark over a live successor.
// Setup: A serves D and dies. B takes over at A's last batch and serves. An incident of A then names that batch as the
// one the keepers hold, so B's history continues it and B's head is marked. B is not told.
// Actions and assertions:
// 1. B's writer still acknowledges, until its own tick reads the mark and lets it go. No wake runs.
// 2. A fork of D is refused: it would carry the disputed history on.
// 3. Clear installs nothing, because B's genesis continues the held batch. Every write B acknowledged is kept.
// 4. A second incident marks D again. The Drop waits for the writer's silence and ends D from its Hot head.
// 5. A sealed read of D says that it was dropped, although the record of the quarantine still stands.
#[tokio::test(flavor = "multi_thread")]
async fn a_live_successor_stops_at_its_next_standing_read_and_clear_keeps_what_it_acknowledged() {
    use rtdb_cell::lifecycle::desk::DropScope;
    use rtdb_cell::{head_access::{AdmittedDatabase, SealedChangesError, SealedChangesReader}, head_evidence::NameGone};
    use rtdb_cell_records::records::{DropHolds, DropRecord, QuarantineEvidenceRecord, QuarantineRecord, QuarantineStatus};
    use rtdb_cell_records::standing::{Quarantine, Standing, StandingEvent, TerminalDecision};

    let cell = Cell::new();
    let first = cell.start_node().await.unwrap();
    let second = cell.start_node().await.unwrap();
    let db = cell.create("orders", &first).await.unwrap();
    first.put(db, &[(1, "row")]).await.unwrap();
    let segment = head(&first, db).await.segment().expect("a serving database");
    first.kill().await;
    let held = second.log().segments().latest_seal(&segment).await.unwrap().expect("a committed batch");
    let mut acknowledged = docs(&[(1, "row"), (2, "row")]);
    tokio::time::timeout(Duration::from_secs(60), async {
        while second.put(db, &[(2, "row")]).await.is_err() { tokio::time::sleep(Duration::from_millis(200)).await; }
    }).await.expect("the second node takes over");

    let bytes = |seal: logkeeper_contract::BatchSeal| {
        let mut bytes = Vec::new();
        seal.put(&mut bytes);
        bytes
    };
    let records = second.registers().control_records();
    let mark = async |chain: [u8; 32]| {
        let incident = QuarantineEvidenceRecord {
            database: db, genesis: segment.genesis.bytes(), held: Some(bytes(held)),
            sent: bytes(logkeeper_contract::BatchSeal { chain, ..held }),
        };
        let evidence_digest = incident.digest();
        let key = records.quarantine_evidence_key(second.acts().cell(), db, &evidence_digest).unwrap();
        records.quarantine_evidence().create(&key, &incident).await.unwrap().applied().unwrap();
        // The annex write another node's report makes. A checkpoint of the live writer can move the head under it.
        let log = second.log().database(db.0);
        loop {
            let judged = log.head().await.unwrap();
            let marked = Standing::read_live(&log, &judged).await.unwrap()
                .step(StandingEvent::RecordQuarantine(Quarantine { evidence_digest, verified_through: None })).unwrap();
            if log.compare_control_annex(judged, marked.encode().unwrap()).await.is_ok() { return evidence_digest; }
        }
    };

    mark([8; 32]).await;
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

    let refused = second.fork(db, "copy", None, None).await.unwrap_err();
    assert_eq!(refused.code.name, rtdb_value::error::WRITER_QUARANTINED);

    cleared(&second, db, &bytes(held)).await;
    let rows = second.session(db).await.unwrap().docs(None).await.unwrap();
    for (id, value) in &acknowledged {
        assert_eq!(rows.get(id), Some(value), "row {id}");
    }

    let evidence_digest = mark([9; 32]).await;
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let (_, version) = second.head_version(db).await.unwrap();
            let record = DropRecord { admitted_at_micros: None, unreadable_by_micros: now_micros() + 60_000_000, counters: Default::default(), origin: Default::default(), holds: DropHolds::Unbound };
            let scope = DropScope::Quarantined { version: version.0, evidence_digest };
            match second.acts().drop_database(db, &DatabaseName::parse("orders").unwrap(), record, scope, None).await {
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
        pool.clone(), second.log().clone(), second.storage().clone(),
        rtdb_budget::memory::MemoryBudget::new(64 << 20), 1 << 20, 64,
    );
    let told = second.head_access().confirm_sealed_hold(&SealedChangesReader::new(views), pool.as_str(), AdmittedDatabase::unasked(db.0)).await;
    assert!(matches!(told, Err(SealedChangesError::Gone(NameGone::Dropped))));
    second.kill().await;
}

// An operator's drop of a quarantined database.
// Setup: one parked database whose head is marked, and nothing recorded the evidence of the incident.
// Actions and assertions:
// 1. `read_quarantine` answers the digest from the head and no incident.
// 2. A drop that names no quarantine, or another one, is refused and leaves the head as it is.
// 3. A drop that names it ends the database, and the same order sent again gets the same answer.
// 4. A drop of a healthy database that names a quarantine is refused.
#[tokio::test(flavor = "multi_thread")]
async fn an_operator_drops_a_quarantined_database_only_by_naming_its_quarantine() {
    use rtdb_cell::admin::{Reply, Request};
    use rtdb_cell_records::records::{HoldDecision, HoldStatement};

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let db = cell.create("disputed", &node).await.unwrap();
    let healthy = cell.create("healthy", &node).await.unwrap();
    node.put(db, &[(1, "row")]).await.unwrap();
    node.park(db).await.unwrap();
    let (_, marked) = quarantined(&node, db).await;

    let read = cell.admin(Request::ReadQuarantine { name: "disputed".into() }).await.unwrap();
    let Reply::Quarantine { db: read, writer_epoch, digest, incident: None } = read else { panic!("no evidence was recorded: {read:?}") };
    assert_eq!((read, digest), (db, Some([7; 32])));
    let order = |name: &str, dropped, quarantine| Request::Drop {
        name: name.into(), writer_epoch: writer_epoch.try_into().unwrap(),
        holds: HoldStatement {
            dropped, listed: dropped, restore: None, decision: HoldDecision::NoneStands { database: Db(uuid::Uuid::from_u128(0x1ed9e2)), position: 9, fence_version: None },
        },
        holds_read_after_quarantine: quarantine, lost_keepers: None, owed_counters_abandoned: false,
    };
    let code = rtdb_cell_records::errors::DROP_QUARANTINE.name;
    for named in [None, Some([8; 32])] {
        assert_eq!(cell.admin(order("disputed", db, named)).await.unwrap_err().code.name, code);
    }
    assert_eq!(node.log().database(db.0).head().await.unwrap(), marked);
    assert_eq!(cell.admin(order("healthy", healthy, Some([7; 32]))).await.unwrap_err().code.name, code);
    for sent in ["first", "again"] {
        assert_eq!(cell.admin(order("disputed", db, digest)).await.unwrap(), Reply::Done, "{sent}");
    }
    assert!(matches!(head(&node, db).await, Head::End { .. }));
    node.kill().await;
}

// PinExpiry on a parked database.
// Setup: one cell, one node A. A founder F and a fork family {F, C1, C2} pinned until expiry T.
// Actions and assertions:
// 1. Create F, write, fork C1 and C2 from F's checkpoint, park all three: each head `Cold`, versions noted.
// 2. Advance keeper-witnessed time: `LogApi::witness` returns a time below T. The PinExpiry timer runs: nothing is
//    collected; every head is unchanged.
// 3. Advance witnessed time past T (the node's wall clock stays below T, and a node clock ahead of T with witnessed
//    time below T collects nothing: only witnessed time judges expiry).
// 4. PinExpiry runs: it collects the family exactly once (F, C1, C2 together), and running it again collects nothing.
// 5. During and after collection: every head's kind and version are unchanged by the timer itself; no segment is
//    created; no `keys/e2e/db/<db>/seg/` entry is created.
// Must NOT happen: a wake (no `Hot` head, no new K_S); a write (no version moves on a timer step); a collection judged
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
        let (db, _) = node.fork(founder, child, None, None).await.unwrap();
        family.push(db);
    }
    node.park(founder).await.unwrap();
    drop(session);
    let mut before = Vec::new();
    for db in &family {
        let (head, version) = node.head_version(*db).await.unwrap();
        assert!(matches!(head, Head::Cold(..)), "{db} is parked");
        before.push((head, version));
    }
    let keys = cell.segment_keys().await.unwrap();

    // T, in keeper-witnessed time: a minute past what the keepers witness now. The node's clock is far below it, so
    // only witnessed time can expire the pins.
    let expiry = cell.witness(POOL).await.unwrap().hi / 1_000 + 60_000;
    for db in &family {
        node.arm_due_purpose(*db, DuePurpose::PinExpiry { at_micros: expiry * 1_000 }).await.unwrap();
    }

    cell.advance_witness(Duration::from_secs(30));
    assert!(cell.witness(POOL).await.unwrap().hi / 1_000 < expiry);
    assert!(node.pin_expiry().await.unwrap().is_empty(), "nothing expires below T by witnessed time");

    cell.advance_witness(Duration::from_secs(60));
    assert!(cell.witness(POOL).await.unwrap().lo / 1_000 > expiry);
    let mut collected = node.pin_expiry().await.unwrap();
    collected.sort();
    let mut expected = family.clone();
    expected.sort();
    assert_eq!(collected, expected, "the family is collected together, once");
    assert!(node.pin_expiry().await.unwrap().is_empty(), "a second run collects nothing");

    for (db, before) in family.iter().zip(before) {
        assert_eq!(node.head_version(*db).await.unwrap(), before, "the timer neither woke nor wrote {db}");
    }
    assert_eq!(cell.segment_keys().await.unwrap(), keys, "no segment and no K_S was created");
    assert!(node.agent().residency().held_databases().is_empty(), "no writer opened");
    node.kill().await;
}

// The writer rolls onto fresh keys, and each roll's boundary cut produces the exact replay basis at the rolled
// segment's end, below which the rolled segment and its K_S retire.
#[tokio::test(flavor = "multi_thread")]
async fn the_writer_rolls_onto_fresh_keys_and_retires_each_rolled_segment_below_its_boundary_root() {
    const D_SEG: Duration = Duration::from_secs(2);
    let cell = Cell::new();
    let node = cell.start_node_with(NodeOptions { segment_lifetime: Some(D_SEG), ..NodeOptions::default() }).await.unwrap();
    let db = cell.create("orders", &node).await.unwrap();
    node.put(db, &[(1, "first segment")]).await.unwrap();
    let (Head::Hot { segment: s1, .. }, version) = node.head_version(db).await.unwrap() else { panic!("the write woke it") };
    assert_eq!(version, HeadVersion(2));
    assert!(matches!(cell.segment_key(POOL, db, s1).await.unwrap(), SegmentKey::Present(_)), "S1 has its K_S");
    let _session = node.session(db).await.unwrap();

    // A loaded run may reseal a segment onto fresh members as soon as it is installed: the poll may see a later
    // segment than the roll's, so S2 is the segment the CAS after S1's installed.
    rolled_past(&node, db, s1).await;
    let cases = head_cases(&cell, &node, db).await;
    assert_eq!(installed(&cases)[0], s1);
    let s2 = installed(&cases)[1];
    assert_hot_after_install(&cases, s1);
    assert!(cell.segment_keys().await.unwrap().contains(&(db, s2)), "S2 has its K_S");
    assert_ne!(created_key(&cell, s1), created_key(&cell, s2), "a roll takes a fresh K_S");
    put_after_roll(&node, db, &[(2, "second segment")]).await;
    assert!(retired(&cell, db, s1).await, "S1 retires below the roll's boundary root");
    assert_eq!(written(&node, db).await, docs(&[(1, "first segment"), (2, "second segment")]));

    rolled_past(&node, db, s2).await;
    let cases = head_cases(&cell, &node, db).await;
    let s3 = installed(&cases)[2];
    assert_hot_after_install(&cases, s1);
    assert!(cell.segment_keys().await.unwrap().contains(&(db, s3)), "S3 has its K_S");
    put_after_roll(&node, db, &[(3, "third segment")]).await;
    assert_ne!(created_key(&cell, s2), created_key(&cell, s3), "the second roll also takes a fresh K_S");
    assert!(retired(&cell, db, s2).await, "S2 retires below the second roll's boundary root");
    assert_eq!(written(&node, db).await, docs(&[(1, "first segment"), (2, "second segment"), (3, "third segment")]));
    node.kill().await;
}

// Reads across a roll.
// Setup: one cell, one node, D_SEG 2s.
// Actions and assertions:
// 1. Create D, write (1,"kept"), open a session on D.
// 2. Read D every 20ms, on that session and on a session opened for each read, until the writer has rolled S1 and
//    another second has passed: every read answers (1,"kept").
// Must NOT happen: a read or a connection told the node no longer holds D while a roll on the same node reopens it.
#[tokio::test(flavor = "multi_thread")]
async fn a_session_reads_on_across_a_roll_on_its_node() {
    let cell = Cell::new();
    let node = cell.start_node_with(NodeOptions { segment_lifetime: Some(Duration::from_secs(2)), ..NodeOptions::default() }).await.unwrap();
    let db = cell.create("orders", &node).await.unwrap();
    let session = node.session(db).await.unwrap();
    node.put(db, &[(1, "kept")]).await.unwrap();
    let (Head::Hot { segment: s1, .. }, _) = node.head_version(db).await.unwrap() else { panic!("the write woke it") };
    let serving = node.serving_scope(db).await.unwrap();
    let writer_epoch = serving.r#ref.writer_epoch;
    let cut = node.adapter_read_at_head(db, writer_epoch).await.unwrap();
    let kept = docs(&[(1, "kept")]);
    let mut rolled_at = None;
    for _ in 0..500 {
        assert_eq!(session.docs(None).await.unwrap(), kept, "the session opened before the roll");
        assert_eq!(node.session(db).await.unwrap().docs(None).await.unwrap(), kept, "a session opened for this read");
        if rolled_at.is_none() && matches!(node.head_version(db).await.unwrap().0, Head::Hot { segment, .. } if segment != s1) {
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
    panic!("the writer did not roll off {s1:?} within the reads");
}

// A self-seal by teardown keeps the session's placement.
// Setup: one cell, one node.
// Actions and assertions:
// 1. Create D, write (1,"before"), open a session on D, and note the tenure's writer epoch.
// 2. Once the writer has been silent past `q`, fence its segment, as a maintenance fence does. The writer may not roll in
//    place any more: it is torn down, reseals as the same writer and a fresh seat opens.
// 3. The head names a fresh segment under the same writer epoch, and the session opened in step 1 reads on.
// Must NOT happen: a session of the tenure refused because its own writer reopened the attachment.
#[tokio::test(flavor = "multi_thread")]
async fn a_session_reads_on_across_a_fenced_self_seal() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let db = cell.create("orders", &node).await.unwrap();
    node.put(db, &[(1, "before")]).await.unwrap();
    let session = node.session(db).await.unwrap();
    assert_eq!(session.docs(None).await.unwrap(), docs(&[(1, "before")]));
    let log = node.log().database(db.0);
    let before = log.observe_head().await.unwrap();
    let fenced = before.head.value.segment().unwrap();
    let held = node.seats().held(db).expect("the write seated D");

    tokio::time::sleep(Q + Duration::from_millis(200)).await;
    log.fence(&fenced).await.expect("a silent writer's segment is fenced");
    rolled_past(&node, db, fenced.id).await;

    let after = log.observe_head().await.unwrap();
    assert_eq!(after.writer_epoch, before.writer_epoch, "a self-seal stays in its tenure");
    assert!(after.head.version > before.head.version);
    let rows = written(&node, db).await;
    assert!(!Arc::ptr_eq(&held, &node.seats().held(db).expect("the writer reopened")), "the fenced seat was torn down");
    let mut read = session.docs(None).await.expect("the session's tenure never ended");
    read.remove(&100);
    assert_eq!(read, rows);
    drop(held);
    node.kill().await;
}

// A wake outlives the request that asked for it.
// Setup: one cell, one node, D parked.
// Actions and assertions:
// 1. Wake D and drop the request the moment its writer is seated, before the wake answers.
// 2. The node still comes to serve D, so the seat has an idle tick that parks it, and a write lands.
// Must NOT happen: a `Hot` writer seated with no serving region, which nothing would serve or park.
#[tokio::test(flavor = "multi_thread")]
async fn a_wake_dropped_after_its_seat_still_serves() {
    use rtdb_cell::agent::residency::WakeKind;
    use rtdb_value::coord::DatabaseId;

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
    let Head::Hot { segment: s1, .. } = head(&first, db).await else { panic!("the write woke it") };
    assert!(matches!(first.handoff(db, &second).await.unwrap(), Verdict::Accept { .. }));
    assert!(matches!(second.handoff(db, &first).await.unwrap(), Verdict::Accept { .. }));
    placement_ended(&session, "the handoff back is a new placement").await;
    assert_eq!(written(&first, db).await, docs(&[(1, "before")]));
    assert!(retired(&cell, db, s1).await, "the handed-off segment's K_S is retired once a boundary root registers");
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
    let to = rtdb_value::coord::TerminalCut { position, time_micros: Some(time_micros) };
    let receipt = node.restore(db, to.position, None).await.unwrap().unwrap();
    assert_eq!(receipt.restored.unwrap().mark.cap, rtdb_value::coord::Version(to.position));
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

// An idle awake database's roll drops the old segment, and with it the erased row's log copy.
// Setup: one cell, one node, D_SEG shortened through the harness.
// Actions and assertions:
// 1. Create D, write (1,"erased"), erase row 1: `Hot { S1 }`.
// 2. Let D_SEG pass: the writer rolls S1 -> S2. Nothing is written after the roll.
// 3. Within D_SEG + flush + drop, S1's K_S is retired as an independent key-home reader sees it, and a read of S1
//    through the log is `Punctured`: the erased row's log copy is gone with no further write and no park.
// Must NOT happen: S1's K_S kept until the database's next write or its park; the erased row read back.
#[tokio::test(flavor = "multi_thread")]
async fn an_idle_awake_databases_roll_drops_the_old_segment_and_its_log_copy() {
    let cell = Cell::new();
    let node = cell.start_node_with(NodeOptions { segment_lifetime: Some(Duration::from_secs(2)), ..NodeOptions::default() }).await.unwrap();
    let db = cell.create("orders", &node).await.unwrap();
    node.put(db, &[(1, "erased")]).await.unwrap();
    node.erase(db, &[1]).await.unwrap();
    let (Head::Hot { segment: s1, genesis: g1, .. }, _) = node.head_version(db).await.unwrap() else { panic!("the write woke it") };

    // Only the roll's own writes: none once the head names S2.
    let s2 = rolled_past(&node, db, s1).await;
    assert!(retired(&cell, db, s1).await, "the roll's flush covers and drops S1, with no write after it");
    assert!(serving_keeps_its_key(&cell, &node, db, s2).await, "S2, or the segment a later roll put in its place, keeps its K_S");
    assert_eq!(node.read_segment(&SegmentRef::new(g1), Lsn(1)).await, Err(Refusal::Punctured), "the erased row's log copy is unreadable");
    assert_eq!(written(&node, db).await, BTreeMap::new(), "the erased row reads absent, from the root");
    node.kill().await;
}

/// How many system-time versions of row `id` a fresh session on `node` reads.
async fn versions(node: &Node, db: Db, id: i64) -> usize {
    session_after_handoff(node, db).await.versions(id).await.unwrap()
}

/// `docs` as a fresh session on `node` reads it, without row 100, which [`rolled_past`] keeps rewriting.
async fn written(node: &Node, db: Db) -> BTreeMap<i64, String> {
    let mut read = session_after_handoff(node, db).await.docs(None).await.unwrap();
    read.remove(&100);
    read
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

/// Waits for `db`'s writer to roll off `from`, rewriting row 100 meanwhile (a rewrite the roll interrupts is let go), and returns the segment it rolled to.
async fn rolled_past(node: &Node, db: Db, from: SegmentId) -> SegmentId {
    for at in 0..100 {
        if let (Head::Hot { segment, .. }, _) = node.head_version(db).await.unwrap() && segment != from {
            return segment;
        }
        let value = format!("while rolling {at}");
        // A write the self-seal fences mid-flight, or one a lost member leaves short of a quorum, is interrupted with
        // its outcome unknown, one the pipeline speculated on is withdrawn when the segment seals, and one sent while
        // the node reopens the database on the new segment finds no writer: a client recovers or retries each.
        if let Err(error) = node.put(db, &[(100, value.as_str())]).await {
            assert!(
                [rtdb_writer::errors::WRITE_OUTCOME_UNKNOWN, rtdb_database::errors::DATABASE_NOT_HELD].contains(&error.code)
                    || roll_refusal(&error),
                "{error:?}"
            );
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("the writer did not roll off {from} within 10s");
}

/// Every head CAS `db` has had, once the head `node` reads is the last of them (within 2s). Asserts what holds of
/// them under any load: no CAS lost its condition, versions rise by one, each `Hot` CAS installs a segment no earlier
/// CAS named and, when it continues a segment, continues the one the CAS before it installed, and a `Cold` CAS seals
/// the segment before it. Every key file of the cell is then a segment's `K_S` that a node created and that a `Hot`
/// CAS installed, a lost CAS named, or no CAS named: a genesis attempt short of its quorum, or a seal whose CAS is still
/// in flight.
async fn head_cases(cell: &Cell, node: &Node, db: Db) -> Vec<HeadRecord> {
    let mut seen = None;
    for _ in 0..100 {
        let version = node.head_version(db).await.unwrap().1;
        let cases = cell.head_cases(db);
        if cases.applied.last().is_some_and(|last| last.version.0 == version.0) {
            assert!(cases.lost.is_empty(), "no head CAS lost its condition: {:?}", cases.lost);
            let mut installed = std::collections::BTreeSet::new();
            for (at, case) in cases.applied.iter().enumerate() {
                let before = at.checked_sub(1).map(|at| &cases.applied[at]);
                if let Some(before) = before {
                    assert_eq!(case.version.0, before.version.0 + 1, "versions rise by one per CAS");
                    // A recorded-cut update advances the head version without installing another segment.
                    if case.head == before.head && case.nonce == before.nonce {
                        continue;
                    }
                }
                let segment_before = before.and_then(|before| match &before.head {
                    Register::Hot { segment, .. } => Some(*segment),
                    _ => None,
                });
                match &case.head {
                    Register::Hot { segment, genesis, .. } => {
                        assert!(installed.insert(*segment), "{segment:?} is installed by one CAS: {:?}", cases.applied);
                        match &genesis.predecessor {
                            Predecessor::Segment { id, .. } => assert_eq!(Some(*id), segment_before, "a roll continues the segment before it"),
                            _ => assert_eq!(segment_before, None, "only a roll follows a hot head"),
                        }
                    }
                    Register::Cold(..) => assert!(before.is_none() || segment_before.is_some(), "a park seals a hot head"),
                    Register::End { .. } => panic!("no scenario here ends {db:?}"),
                }
            }
            key_files_are_created_segments(cell, &installed, &cases.lost).await;
            return cases.applied;
        }
        seen = Some((version, cases));
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the head never settled on its last CAS: (version, CASes) {seen:?}");
}

/// Asserts that every key file of the cell holds a `K_S` some node created, and sorts each into the installed
/// segments' and the orphans', the orphans into those a lost CAS named and those no CAS named.
async fn key_files_are_created_segments(
    cell: &Cell, installed: &std::collections::BTreeSet<SegmentId>, lost: &[HeadRecord],
) -> (Vec<SegmentId>, Vec<SegmentId>, Vec<SegmentId>) {
    let created: std::collections::BTreeSet<SegmentId> = cell.created_keys().into_iter().map(|(segment, _)| segment).collect();
    let lost: std::collections::BTreeSet<SegmentId> = lost.iter().filter_map(|case| match &case.head {
        Register::Hot { segment, .. } => Some(*segment),
        _ => None,
    }).collect();
    let (mut ours, mut named_lost, mut unnamed) = (Vec::new(), Vec::new(), Vec::new());
    for (_, file) in cell.segment_keys().await.unwrap() {
        assert!(created.contains(&file), "{file:?}'s key file holds a K_S a node created");
        if installed.contains(&file) {
            ours.push(file);
        } else if lost.contains(&file) {
            named_lost.push(file);
        } else {
            unnamed.push(file);
        }
    }
    (ours, named_lost, unnamed)
}

/// The data key `segment`'s `K_S` was created with.
fn created_key(cell: &Cell, segment: SegmentId) -> [u8; 32] {
    cell.created_keys().into_iter().find(|(created, _)| *created == segment).expect("a K_S a node created").1
}

fn assert_hot_after_install(cases: &[HeadRecord], first: SegmentId) {
    let install = cases.iter().position(|case| matches!(case.head, Register::Hot { segment, .. } if segment == first))
        .expect("the initial segment was installed");
    assert!(cases[install..].iter().all(|case| matches!(case.head, Register::Hot { .. })),
        "the database stays Hot through rolls and recorded-cut revisions");
}

/// The segments installed by the head transitions, in order.
fn installed(cases: &[HeadRecord]) -> Vec<SegmentId> {
    let mut previous = None;
    cases.iter().filter_map(|case| {
        let segment = match &case.head {
            Register::Hot { segment, .. } => Some(*segment),
            _ => None,
        };
        let changed = segment != previous;
        previous = segment;
        segment.filter(|_| changed)
    }).collect()
}

/// Writes `rows` to `db` just after a roll, retrying within 10s: one sent while the node reopens the database on the new
/// segment finds no writer, and one the next roll's self-seal fences mid-flight is interrupted with its outcome unknown.
/// A client retries each under the same idempotency key, so an interrupted attempt that did commit is answered from its
/// receipt rather than applied again: a further retry of the acknowledged key changes no row.
async fn put_after_roll(node: &Node, db: Db, rows: &[(i64, &str)]) {
    let key = uuid::Uuid::new_v4().into_bytes();
    write_through_roll(node, db, rows, key).await;
    let id = rows[0].0;
    let landed = versions(node, db, id).await;
    write_through_roll(node, db, rows, key).await;
    assert_eq!(versions(node, db, id).await, landed, "a retry of the acknowledged key applies nothing");
}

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
        let head = node.head_version(db).await;
        let writer = match node.seats().held(db) {
            Some(seat) => Some(seat.handle().adapter_writer().await.map(|bound| bound.epoch)),
            None => None,
        };
        panic!("the keyed write for {rows:?} timed out after the roll: {last_refusal:?}; latest head: {head:?}; local writer: {writer:?}");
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

/// Whether `segment`'s K_S is deleted within 10s.
/// Whether the segment the head names keeps its K_S, starting from `segment`: a D_SEG roll under load may have moved
/// the head past it since, and then retired its key with it.
async fn serving_keeps_its_key(cell: &Cell, node: &Node, db: Db, mut segment: SegmentId) -> bool {
    loop {
        if matches!(cell.segment_key(POOL, db, segment).await.unwrap(), SegmentKey::Present(_)) { return true; }
        let (Head::Hot { segment: serving, .. }, _) = node.head_version(db).await.unwrap() else { return false };
        if serving == segment { return false; }
        segment = serving;
    }
}

async fn retired(cell: &Cell, db: Db, segment: SegmentId) -> bool {
    for _ in 0..100 {
        if cell.segment_key(POOL, db, segment).await.unwrap() == SegmentKey::Retired { return true; }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    false
}

// Expired write.
// Setup: one cell, one node, D_SEG 2s, the writer tick stalled at an hour.
// Actions and assertions:
// 1. Create D and write on S1; wait past D_SEG, so Logkeeper expires S1 before any tick rolls it.
// 2. A keyed write is refused `rtdb/segment-expired`, Unavailable: definite, nothing of it was appended.
// 3. The refusal rolls S1 at once, without the tick, by a self-seal of this node: one head CAS, no failover.
// 4. The retry under the same key lands, and applies exactly once.
// Must NOT happen: the refusal reported as an unknown outcome; the writer withdrawn and the database failed over.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_an_expired_segment_refuses_is_definite_and_rolls_without_the_writer_tick() {
    let cell = Cell::new();
    let node = cell.start_node_with(NodeOptions {
        segment_lifetime: Some(Duration::from_secs(2)), writer_tick: Some(Duration::from_secs(3600)), ..NodeOptions::default()
    }).await.unwrap();
    let db = cell.create("orders", &node).await.unwrap();
    let _session = node.session(db).await.unwrap();
    node.put(db, &[(1, "one")]).await.unwrap();
    let (Head::Hot { segment: s1, writer, .. }, _) = node.head_version(db).await.unwrap() else { panic!("the write woke it") };
    tokio::time::sleep(Duration::from_millis(2200)).await;
    let log = node.log().database(db.0);
    let expired = log.observe_head().await.unwrap();
    assert!(matches!(expired.head.value, Head::Hot { segment, .. } if segment == s1), "the stalled tick rolled nothing");

    let key = uuid::Uuid::new_v4().into_bytes();
    let refused = node.put_keyed(db, &[(2, "two")], key).await.expect_err("S1 expired");
    assert_eq!((refused.category(), refused.code.name), (rtdb_value::error::AnomalyCategory::Unavailable, "rtdb/segment-expired"),
        "{refused:?}");
    let mut rolled = None;
    for _ in 0..100 {
        if let (Head::Hot { segment, writer: now, .. }, at) = node.head_version(db).await.unwrap() && segment != s1 {
            rolled = Some((now, at));
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let (successor, version) = rolled.expect("this node's self-seal rolled S1 within 2s");
    assert_eq!(successor, writer);
    assert!(version.0 > expired.head.version.0);
    assert_eq!(log.observe_head().await.unwrap().writer_epoch, expired.writer_epoch);

    for _ in 0..100 {
        match node.put_keyed(db, &[(2, "two")], key).await {
            Ok(()) => break,
            Err(error) if error.code.name == "rtdb/no-writer" => tokio::time::sleep(Duration::from_millis(20)).await,
            Err(error) => panic!("{error:?}"),
        }
    }
    node.put_keyed(db, &[(2, "two")], key).await.expect("a retry of the acknowledged key");
    assert_eq!(versions(&node, db, 2).await, 1, "the keyed retry applied exactly once");
    node.kill().await;
}

// A second process under the writer's node identity (13 C02-2).
// Setup: one cell, one node, the writer tick stalled at an hour.
// Actions and assertions:
// 1. Create D and write on S1, whose members are m1, m2, m3.
// 2. Delay delivery to m2 and m3, then wait for m1 to accept a keyed write.
// 3. Fence m2 and m3 under the node's own certificate, without the segment key's proof, while the appends are in
//    flight. A restarted or duplicate process presents exactly this: the keepers refuse it `NotSilent`.
// 4. The write commits on all three members and the segment stays the head.
// Must NOT happen: the node identity alone ending a live writer's tenure before `q` of silence, while that writer may
// still serve reads under its head lease.
#[tokio::test(flavor = "multi_thread")]
async fn the_writer_identity_alone_cannot_fence_its_live_segment() {
    use rtdb_cell::agent::residency::WakeKind;
    use rtdb_value::coord::DatabaseId;

    let cell = Cell::new();
    let node = cell.start_node_with(NodeOptions { writer_tick: Some(Duration::from_secs(3600)), ..NodeOptions::default() }).await.unwrap();
    let db = cell.create("orders", &node).await.unwrap();
    let db_id = DatabaseId::from(db.0);
    let residency = node.agent().residency();
    let (_, hold) = residency.wake(db_id, WakeKind::Demand).await.unwrap();
    let hold = hold.expect("a second operation keeps the seat in use");
    node.put(db, &[(1, "one")]).await.unwrap();
    // Complete the initial publication before the fixture starts watching for the write's append.
    let seat = node.seats().held(db).expect("the preceding write holds the local seat");
    seat.maintenance().retained_root(None).await.unwrap();
    let (Head::Hot { segment: s1, genesis, .. }, _) = node.head_version(db).await.unwrap() else { panic!("the write woke it") };

    let own = cell.certificate(POOL, node.identity().key()).await.unwrap();
    let raw = cell.raw_keeper(&own).unwrap();
    let first_keeper = genesis.members[0].keeper;
    let accepted = async || {
        let reply = raw.call(first_keeper, SegRequest::Read { segment: s1, from: genesis.base, max: 256 }).await.unwrap();
        let SegReply::Records { records, .. } = reply else { panic!("read from the segment base: {reply:?}") };
        records.last().map(|(at, _)| *at)
    };
    let before_append = accepted().await;
    assert!(before_append.is_some(), "the first keeper has the acknowledged write");
    let remaining_keepers = &genesis.members[1..];
    for member in remaining_keepers {
        // Keep delivery within the fixture's 300 ms call deadline.
        cell.keepers().delay(member.keeper, Duration::from_millis(200));
    }

    let key = uuid::Uuid::new_v4().into_bytes();
    let rows = [(2, "two")];
    let write = node.put_keyed(db, &rows, key);
    let fence = async {
        tokio::time::timeout(Duration::from_secs(10), async {
            while accepted().await <= before_append {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }).await.expect("one keeper accepted the new write");
        for member in remaining_keepers {
            // The pending Append already took its delay; let the Fence overtake it.
            cell.keepers().delay(member.keeper, Duration::ZERO);
            let reply = raw.call(member.keeper, SegRequest::Fence { segment: s1, holder: None }).await.unwrap();
            assert!(matches!(reply, SegReply::Refused(SegRefusal::NotSilent { .. })),
                "the node identity without the segment key waits out q at {:?}: {reply:?}", member.keeper);
        }
    };
    let (first, ()) = tokio::join!(write, fence);
    first.expect("no fence landed, so the write commits");
    let (Head::Hot { segment, .. }, _) = node.head_version(db).await.unwrap() else { panic!("the segment stays hot") };
    assert_eq!(segment, s1, "no successor installed");
    assert_eq!(versions(&node, db, 2).await, 1);
    drop(hold);
    node.kill().await;
}

// Fenced after send by a successor after silence (API-v1 §5.2, OQ-7; 13 C03-4).
// Setup: one cell, one node, the writer tick stalled at an hour.
// Actions and assertions:
// 1. Create D and write row 1 on S1, whose members are m1, m2, m3, then let the writer be silent past `q`.
// 2. Delay delivery to m2 and m3, send a keyed write of row 2, and wait for m1 to accept it.
// 3. While its appends to m2 and m3 are in flight, fence m2 and m3 under the node's own certificate with no holder
//    proof: a restarted process or any successor, admitted because those members heard nothing for `q`. The appends
//    then arrive fenced, and the write answers the outcome-unknown `rtdb/write-outcome-unknown`, MayHaveApplied.
// 4. The writer reseals: its own fence recovers E across the members, and E decides whether the batch landed.
// 5. The retry under the same key answers from the receipt if the batch landed, or applies it if not: exactly once.
// Must NOT happen: a write reported "not applied" whose batch the reseal recovered; a keyed retry applying twice; a
// fence without the segment key's proof admitted before `q` of silence.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_fenced_after_send_by_a_successor_after_silence_is_unknown_and_its_keyed_retry_applies_once() {
    use rtdb_cell::agent::residency::WakeKind;
    use rtdb_value::coord::DatabaseId;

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
    let (Head::Hot { segment: s1, genesis, .. }, before) = node.head_version(db).await.unwrap() else { panic!("the write woke it") };

    let own = cell.certificate(POOL, node.identity().key()).await.unwrap();
    let raw = cell.raw_keeper(&own).unwrap();
    let first_keeper = genesis.members[0].keeper;
    let accepted = async || {
        let reply = raw.call(first_keeper, SegRequest::Read { segment: s1, from: genesis.base, max: 256 }).await.unwrap();
        let SegReply::Records { records, .. } = reply else { panic!("read from the segment base: {reply:?}") };
        records.last().map(|(at, _)| *at)
    };
    let before_append = accepted().await;
    assert!(before_append.is_some(), "the first keeper has the acknowledged write");
    // The writer appends nothing while idle, so every member's silence passes `q` before the next write.
    tokio::time::sleep(Q + Duration::from_millis(200)).await;
    let remaining_keepers = &genesis.members[1..];
    for member in remaining_keepers {
        // Keep delivery within the fixture's 300 ms call deadline.
        cell.keepers().delay(member.keeper, Duration::from_millis(200));
    }

    let key = uuid::Uuid::new_v4().into_bytes();
    let write = node.put_keyed(db, &[(2, "two")], key);
    let fence = async {
        tokio::time::timeout(Duration::from_secs(10), async {
            while accepted().await <= before_append {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }).await.expect("one keeper accepted the new write");
        for member in remaining_keepers {
            // The pending Append already took its delay; let the Fence overtake it.
            cell.keepers().delay(member.keeper, Duration::ZERO);
            let reply = raw.call(member.keeper, SegRequest::Fence { segment: s1, holder: None }).await.unwrap();
            assert!(matches!(&reply, SegReply::State(state) if state.is_fenced()),
                "a fence without the holder's proof lands once {:?} heard nothing for q: {reply:?}", member.keeper);
        }
    };
    let (first, ()) = tokio::join!(write, fence);
    let error = first.expect_err("the two fenced keepers cannot acknowledge the write");
    assert_eq!(error.code, rtdb_writer::errors::WRITE_OUTCOME_UNKNOWN, "sent and refused Fenced is unknown: {error:?}");
    assert_eq!(error.effect(), rtdb_value::error::OutcomeEffect::MayHaveApplied);

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match node.head_version(db).await.unwrap() {
                (Head::Hot { segment, .. }, _) if segment != s1 => break,
                (Head::Cold(..), version) if version > before => break,
                _ => tokio::time::sleep(Duration::from_millis(50)).await,
            }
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
// Setup: one cell, one node, D_SEG 2s, the writer tick stalled at an hour.
// Actions and assertions:
// 1. Create P and write on S1; wait past D_SEG, so Logkeeper expires S1 before any tick rolls it.
// 2. A fork of P is created: it rolls P off S1 and forks from the new segment.
// 3. The child reads P's row.
// Must NOT happen: the fork refused `rtdb/segment-expired`.
#[tokio::test(flavor = "multi_thread")]
async fn a_fork_of_a_parent_whose_segment_expired_rolls_it_and_forks() {
    let cell = Cell::new();
    let node = cell.start_node_with(NodeOptions {
        segment_lifetime: Some(Duration::from_secs(2)), writer_tick: Some(Duration::from_secs(3600)), ..NodeOptions::default()
    }).await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    let _session = node.session(parent).await.unwrap();
    node.put(parent, &[(1, "one")]).await.unwrap();
    let (Head::Hot { segment: s1, .. }, _) = node.head_version(parent).await.unwrap() else { panic!("the write woke it") };
    tokio::time::sleep(Duration::from_millis(2200)).await;
    assert!(matches!(head(&node, parent).await, Head::Hot { segment, .. } if segment == s1), "the stalled tick rolled nothing");

    let (child, _) = node.fork(parent, "child", None, None).await.unwrap();
    let (Head::Hot { segment, .. }, _) = node.head_version(parent).await.unwrap() else { panic!("the parent stays awake") };
    assert_ne!(segment, s1, "the fork rolled the parent off S1");
    assert_eq!(written(&node, child).await, BTreeMap::from([(1, "one".to_owned())]), "the child reads the parent's row");
    node.kill().await;
}

// An append in flight on the parent while a fork rolls its expired segment.
// Setup: one cell, one node, D_SEG 2s, the writer tick stalled at an hour.
// Actions and assertions:
// 1. Create P and write on S1; wait past D_SEG, so S1 expires before any tick rolls it.
// 2. Send a keyed write (2,"in flight") on P while a fork of P rolls P's writer onto a fresh segment in place.
// 3. The write ends acknowledged, refused definitely, or with its outcome unknown; replaying its key until it is
//    acknowledged applies it exactly once, and the fork is created.
// Must NOT happen: the write acknowledged and then absent; the write applied twice.
#[tokio::test(flavor = "multi_thread")]
async fn an_append_in_flight_while_a_fork_rolls_the_parent_is_never_lost() {
    let cell = Cell::new();
    let node = cell.start_node_with(NodeOptions {
        segment_lifetime: Some(Duration::from_secs(2)), writer_tick: Some(Duration::from_secs(3600)), ..NodeOptions::default()
    }).await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    node.put(parent, &[(1, "one")]).await.unwrap();
    node.seats().held(parent).unwrap().maintenance().retained_root(None).await.unwrap();
    tokio::time::sleep(Duration::from_millis(2200)).await;

    let key = uuid::Uuid::new_v4().into_bytes();
    let (written_first, forked) = tokio::join!(
        node.put_keyed(parent, &[(2, "in flight")], key),
        node.fork(parent, "child", None, None),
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
// Setup: one cell, one node, D_SEG 2s, the writer tick stalled at an hour.
// Actions and assertions:
// 1. Create P and write on S1; wait past D_SEG, so S1 expires before any tick rolls it.
// 2. Fork P: P's segment rolls off S1.
// 3. P's writer is the one it had before the fork, never withdrawn, and it writes on.
// Must NOT happen: the fork dropping P's writer and waking P onto a new one.
#[tokio::test(flavor = "multi_thread")]
async fn a_fork_rolls_its_parent_in_place_and_the_parent_keeps_its_writer() {
    let cell = Cell::new();
    let node = cell.start_node_with(NodeOptions {
        segment_lifetime: Some(Duration::from_secs(2)), writer_tick: Some(Duration::from_secs(3600)), ..NodeOptions::default()
    }).await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    let _session = node.session(parent).await.unwrap();
    node.put(parent, &[(1, "one")]).await.unwrap();
    let (Head::Hot { segment: s1, .. }, _) = node.head_version(parent).await.unwrap() else { panic!("the write woke it") };
    let before = node.seats().held(parent).expect("the parent is written here");
    let opened = node.serving_scope(parent).await.unwrap().r#ref.writer_epoch;
    tokio::time::sleep(Duration::from_millis(2200)).await;

    let _ = node.fork(parent, "child", None, None).await.unwrap();
    let (Head::Hot { segment, .. }, _) = node.head_version(parent).await.unwrap() else { panic!("the parent stays awake") };
    assert_ne!(segment, s1, "the fork rolled the parent off S1");
    let after = node.seats().held(parent).expect("the parent is still written here");
    assert!(Arc::ptr_eq(&before, &after), "the same writer before and after the fork");
    assert!(matches!(after.handle().status(), rtdb_database::AttachmentHealth::Writing { .. }));
    assert_eq!(node.serving_scope(parent).await.unwrap().r#ref.writer_epoch, opened, "no wake installed another writer");
    node.put(parent, &[(2, "after the fork")]).await.unwrap();
    assert_eq!(written(&node, parent).await, BTreeMap::from([(1, "one".to_owned()), (2, "after the fork".to_owned())]));
    node.kill().await;
}

// Concurrent appends while a fork rolls the parent.
// Setup: one cell, one node, D_SEG 2s, the writer tick stalled at an hour.
// Actions and assertions:
// 1. Create P and write on S1; wait past D_SEG, so S1 expires before any tick rolls it.
// 2. Send four keyed writes on P together with a fork of P, which rolls P in place.
// 3. Replaying each write's key until it is acknowledged applies each exactly once, and the fork is created.
// Must NOT happen: a write acknowledged and then absent; a write applied twice.
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_appends_while_a_fork_rolls_the_parent_each_land_exactly_once() {
    let cell = Cell::new();
    let node = cell.start_node_with(NodeOptions {
        segment_lifetime: Some(Duration::from_secs(2)), writer_tick: Some(Duration::from_secs(3600)), ..NodeOptions::default()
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
        node.fork(parent, "child", None, None),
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

// Drop refused without coverage.
// Setup: one cell, one node.
// Actions and assertions:
// 1. Create D, write, roll S1 -> S2 (v=3). The newest checkpoint c has `c.through < E(S1)`.
// 2. Ask the log to drop S1 under c: refused (no checkpoint covers E(S1)).
// 3. Ask with no checkpoint at all: refused.
// 4. Neither refusal drops anything. S1's K_S goes only by the writer's own drop, once the roll's flush cuts a root
//    that covers E(S1) (IDEAL §0.1: within D_SEG + flush + drop), so it may already be gone by step 2, and it is gone
//    soon after.
// Must NOT happen: a drop under a checkpoint short of E(S1), or under one whose root cannot be fetched.
#[tokio::test(flavor = "multi_thread")]
async fn a_segment_drop_without_a_covering_checkpoint_is_refused_and_the_writer_drops_it_under_its_own() {
    let cell = Cell::new();
    let node = cell.start_node_with(NodeOptions { segment_lifetime: Some(Duration::from_secs(2)), ..NodeOptions::default() }).await.unwrap();
    let db = cell.create("orders", &node).await.unwrap();
    node.put(db, &[(1, "kept")]).await.unwrap();
    let (Head::Hot { segment: s1, genesis: g1, .. }, _) = node.head_version(db).await.unwrap() else { panic!("the write woke it") };
    let segment = SegmentRef::new(g1.clone());
    // A checkpoint of S1 at its first write, which later writes pass: it stops short of E(S1). Only the writer's
    // capability makes checkpoints (API-v1), so the harness takes the one its first flush's root object carries.
    let short = newest_checkpoint_from(&cell, db, Lsn(1)).await;
    assert_eq!(short.db.db.0, db.0.as_u128());

    rolled_past(&node, db, s1).await;
    put_after_roll(&node, db, &[(2, "on S2")]).await;
    // A loaded run may roll S2 too before this point: the test goes on with the segment the writer's last CAS installed.
    let cases = head_cases(&cell, &node, db).await;
    assert_eq!(installed(&cases)[0], s1);
    let Register::Hot { genesis: g2, .. } = &cases.last().unwrap().head else { panic!("the roll keeps it awake") };
    let g2 = g2.clone();
    let end = g2.predecessor_end();
    assert!(short.through < end, "S1 was written past the short checkpoint");
    // Logkeeper verifies the checkpoint, fetching its root, before it weighs its coverage.
    let refused = node.drop_segment(&cell, &segment, &short).await;
    assert!(matches!(refused, Err(WriteError::Definite(Refusal::Needed { .. } | Refusal::RootAbsent))),
        "no checkpoint covers E(S1), and the refusal is definite: {refused:?}");

    // At or past E(S1), on S2, naming a root no root object holds: its root cannot be fetched, so it verifies nothing.
    let covering = newest_checkpoint_from(&cell, db, end).await;
    let unrooted = logkeeper_contract::Checkpoint { root: [7; 32], ..covering };
    assert!(unrooted.through >= end);
    assert_eq!(node.drop_segment(&cell, &segment, &unrooted).await, Err(WriteError::Definite(Refusal::RootAbsent)));

    // The roll's own flush covers E(S1) and drops it: the refusals above stand whether or not it already has.
    assert!(retired(&cell, db, s1).await, "the writer drops S1 under its own covering checkpoint");
    assert_eq!(node.read_segment(&segment, Lsn(1)).await, Err(Refusal::Punctured));
    node.kill().await;
}

/// The newest checkpoint a root object of `db` carries once one reaches `through`: the writer's flushes cut them.
async fn newest_checkpoint_from(cell: &Cell, db: Db, through: Lsn) -> logkeeper_contract::Checkpoint {
    let store: Arc<UnitStore> = cell.objects();
    for _ in 0..200 {
        if let Some(checkpoint) = rtdb_fold_persisted::durable_roots::newest_checkpoint(store.as_ref(), db.0).await.unwrap()
            && checkpoint.through >= through
        {
            return checkpoint;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("no root object of {db} carries a checkpoint through {through:?}")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_writer_key_under_another_pools_certificate_is_refused_not_in_scope() {
    let cell = Cell::new();
    let writer = cell.start_node().await.unwrap();
    let db = cell.create("orders", &writer).await.unwrap();
    let session = writer.session(db).await.unwrap();
    writer.put(db, &[(1, "own")]).await.unwrap();
    let (Head::Hot { segment, genesis, .. }, version) = writer.head_version(db).await.unwrap() else { panic!("the write woke it") };
    assert_eq!(version, HeadVersion(2));

    let foreign = cell.certificate(OTHER_POOL, writer.identity().key()).await.unwrap();
    assert_eq!((foreign.key, foreign.scope.pool.as_str()), (writer.identity().key().digest(), OTHER_POOL));
    let raw = cell.raw_keeper(&foreign).unwrap();
    let reader_key = rtdb_identity::NodeKey::generate().unwrap();
    let reader = cell.certificate(OTHER_POOL, &reader_key).await.unwrap();
    let reader = cell.raw_keeper(&reader).unwrap();
    for member in &genesis.members {
        let state = cell.keepers().state(member.keeper, segment).expect("a member holds the segment");
        let tip = state.tip.expect("the member holds the write");
        let at = Lsn(state.accepted.0 + 1);
        let record = Record::plain(&b"foreign"[..], [0; 32]);
        let requests = [
            SegRequest::Append { segment, at, records: vec![record.clone()], seal: tip, max_wall_us: None },
            SegRequest::Beacon { segment, seal: tip },
            SegRequest::Drop { segment },
        ];
        for request in requests {
            let reply = raw.call(member.keeper, request.clone()).await.unwrap();
            assert_eq!(reply, SegReply::Refused(SegRefusal::NotInScope), "keeper {:?} on {request:?}", member.keeper);
        }
        let query = raw.call(member.keeper, SegRequest::Query { segment }).await.unwrap();
        assert_eq!(query, SegReply::Refused(SegRefusal::NotInScope));
        let read = SegRequest::Read { segment, from: Lsn(1), max: 1 };
        assert_eq!(raw.call(member.keeper, read.clone()).await.unwrap(), SegReply::Refused(SegRefusal::NotInScope));
        assert!(matches!(reader.call(member.keeper, SegRequest::Query { segment }).await.unwrap(), SegReply::State(_)));
        assert!(matches!(reader.call(member.keeper, read).await.unwrap(), SegReply::Records { .. }));
    }

    let subject = foreign.subject();
    let names = rtdb_identity::SubjectCodec::encode(&rtdb_identity::UrnSubjectCodec::logkeeper(), &subject);
    assert!(!names.iter().any(|uri| uri.starts_with("urn:rtdb:role:")), "a member's certificate carries no role SAN");

    let (head, version) = writer.head_version(db).await.unwrap();
    assert!(matches!(head, Head::Hot { segment: now, .. } if now == segment) && version == HeadVersion(2), "the head is unchanged");
    for member in &genesis.members {
        let state = cell.keepers().state(member.keeper, segment).unwrap();
        assert!(!state.is_fenced(), "the foreign fence took nowhere");
        if let Ok(records) = cell.stored(POOL, member.keeper, segment).await.unwrap() {
            assert!(records.iter().all(|(_, record)| record.bytes.as_ref() != b"foreign"), "no keeper took the foreign record");
        }
    }
    assert_eq!(session.docs(None).await.unwrap(), docs(&[(1, "own")]));
    writer.kill().await;
}

// Fresh-read monotonicity across a failover.
// Setup: one cell, nodes A and B; a client C holding a session on each.
// Actions and assertions:
// 1. A creates D, writes rows 1..n: `Hot { S1, writer: A }`, v=2. C's fresh read on A returns commit k_1 and rows
//    through k_1.
// 2. Kill A after one more acknowledged write, whose fresh read on A returns commit k_2 > k_1.
// 3. After MEMBER_TTL + 2q, B fails D over (`Hot { S2, writer: B }`, v=3).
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
            refused.code == rtdb_database::errors::DATABASE_NOT_HELD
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
    assert_eq!(second.agent().residency().cover_failures(), 0, "the successor's eager flush covers the killed writer's segments");
    second.kill().await;
}


// A dropped parent of a live fork child.
// Setup: one cell, one node.
// Actions and assertions:
// 1. Create P, write (1,"inherited"), fork child C at P's head, write (2,"parent only") to P.
// 2. Drop P: its head is `End`, a second drop answers `Gone`, a wake of P answers `Gone`, and
//    P's segment's K_S is retired.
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
    let (child, _) = node.fork(parent, "child", None, None).await.unwrap();
    let before_parent_write = uploads(&cell).await;
    node.put(parent, &[(2, "parent only")]).await.unwrap();
    node.seats().held(parent).expect("the parent's session holds it").maintenance().retained_root(None).await.unwrap();
    let parent_only = uploads(&cell).await.difference(&before_parent_write).cloned().collect::<std::collections::BTreeSet<_>>();
    assert!(!parent_only.is_empty(), "the parent published objects after the child's fork");
    drop(session);
    let (Head::Hot { segment, genesis, .. }, _) = node.head_version(parent).await.unwrap() else { panic!("the write woke the parent") };
    let missed = genesis.members[0].keeper;
    cell.omit_keeper_drop(missed, segment);

    assert!(matches!(node.drop_db(parent, "parent").await.unwrap(), LifecycleOutcome::Dropped { .. }));
    assert!(matches!(node.head_version(parent).await.unwrap().0, Head::End { cause: EndCause::Terminal { memo, .. }, .. } if memo.is_empty()),
        "a drop ends the database terminally, with no memo");
    assert!(node.registers().control_records().name(&node.pool(), "parent").await.unwrap().and_then(|n| n.value.serving()).is_none(), "the dropped name binds nothing");
    assert_eq!(node.wake(parent).await.unwrap(), Verdict::Gone, "a read of the ended database is refused");
    assert!(retired(&cell, parent, segment).await, "the parent's K_S is retired");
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
    let owed = format!("collection/keeper-release/{}/", parent.0.simple());
    for _ in 0..100 {
        if !under(&cell, &owed).await.is_empty() { break; }
        node.dispose_due().await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    for _ in 0..3 { node.dispose_due().await.unwrap(); }
    assert!(!under(&cell, &owed).await.is_empty(), "the missed keeper still owes the parent's segment");
    assert!(disposal.disposal_settled(parent.0).await.unwrap().is_none(), "a keeper still stores the parent's segment");
    assert!(holds(&cell, missed, segment).await);
    cell.deliver_keeper_drops();
    wait_for_storage_disposal(&cell, &node, &[parent, child]).await;
    for member in &genesis.members {
        assert!(!holds(&cell, member.keeper, segment).await, "no keeper stores the ended parent's segment");
    }
    for db in [parent, child] {
        for prefix in [format!("db/{}/", db.0), format!("collection/keeper-release/{}/", db.0.simple()),
            format!("collection/keeper-journal/{}/", db.0.simple()),
            format!("collection/roots/{}", db.0.simple()), format!("~rtdb-v1/{}/", db.0.simple()),
            format!("lineage/{}/", db.0.simple()), format!("collection/claims/{}/", db.0.simple()), format!("collection/retired/{}/", db.0.simple())] {
            let left: Vec<String> = under(&cell, &prefix).await.into_iter().filter(|key| !permanent_lineage(key, db)).collect();
            assert_eq!(left, Vec::<String>::new(), "nothing remains under {prefix}");
        }
    }
    assert!(uploads(&cell).await.is_empty(), "no uploaded object outlives the family");
    node.kill().await;
}

/// Ends the frozen `db` as its owner does: the order names the frozen writer and its hold decision.
async fn drop_frozen(
    node: &Node, db: Db, name: &str, writer_epoch: u64, decision: rtdb_cell_records::records::HoldDecision,
) -> rtdb_value::error::Result<LifecycleOutcome> {
    drop_frozen_saying(node, db, name, writer_epoch, decision, false).await
}

/// [`drop_frozen`], where the order also says whether the owner counters that `db` still owes are `abandoned`.
async fn drop_frozen_saying(
    node: &Node, db: Db, name: &str, writer_epoch: u64, decision: rtdb_cell_records::records::HoldDecision, abandoned: bool,
) -> rtdb_value::error::Result<LifecycleOutcome> {
    use rtdb_cell_records::records::{DropCounters, DropHolds, DropOrigin, DropRecord, HoldStatement};

    let record = DropRecord {
        admitted_at_micros: None, unreadable_by_micros: now_micros() + 60_000_000,
        counters: DropCounters::ordered(abandoned), origin: DropOrigin { scope_epoch: Some(writer_epoch), ..DropOrigin::default() },
        holds: DropHolds::ordered(HoldStatement { dropped: db, listed: db, restore: None, decision }, db)?,
    };
    node.acts().drop_database(db, &DatabaseName::parse(name)?, record, rtdb_cell::lifecycle::desk::DropScope::Ordinary, None).await
}

/// Suspends `db` at the writer epoch of its head, which the answer names.
async fn freeze(node: &Node, db: Db, retry: u8) -> (u64, rtdb_cell_records::standing::SuspensionCut) {
    let writer_epoch = node.serving_scope(db).await.unwrap().r#ref.writer_epoch;
    let id = SuspensionId {
        database_id: db.0, writer_epoch, retry_key: vec![retry; 16], began_by: rtdb_cell_records::standing::SuspensionParty::caller("owner"),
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
    use rtdb_adapter_api::{data::v1::refusal::Reason, status::reason_for_anomaly};
    use rtdb_cell_records::standing::{ReceiptKey, ResumeOrder, ResumeTarget, SuspensionParty};
    use rtdb_value::coord::TerminalCut;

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
    let told = TerminalCut { position: head.position, time_micros: head.time_micros };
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
    use rtdb_cell_records::{records::HoldDecision, standing::{ReceiptKey, ResumeOrder, ResumeTarget, SuspensionParty}};

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    let (position, _) = node.put_recorded(parent, &[(1, "inherited")]).await.unwrap();
    let (child, _) = node.fork(parent, "child", None, None).await.unwrap();
    node.put(parent, &[(2, "parent only")]).await.unwrap();

    let (parent_writer, _) = freeze(&node, parent, 1).await;
    let ended = drop_frozen(&node, parent, "parent", parent_writer, HoldDecision::TargetOnly).await.unwrap();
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
    let retired = || HoldDecision::ParentEnd { database: parent, position };
    assert_eq!(drop_frozen(&node, child, "child", first_writer, retired()).await.unwrap_err().code, rtdb_writer::errors::WRITER_EPOCH_STALE);
    assert!(disposal.disposal_settled(parent.0).await.unwrap().is_none());
    let ended = drop_frozen(&node, child, "child", writer, retired()).await.unwrap();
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
    use rtdb_cell_records::{records::HoldDecision, standing::{ReceiptKey, ResumeOrder, ResumeTarget, SuspensionParty}};
    use rtdb_value::coord::DatabaseId;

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
    let (writer, second) = freeze(&node, db, 2).await;

    let reads = node.agent().residency().reads();
    let (_, parked) = reads.suspended_read(id).await.unwrap();
    assert!(parked.cut().basis.position() >= hold);
    let (_, seat) = node.agent().residency().wake(id, WakeKind::Erasure).await.unwrap();
    let (_, beside) = reads.suspended_read(id).await.unwrap();
    assert!(beside.cut().basis.position() >= parked.cut().basis.position());
    drop(seat);

    let none_stands = |cut: rtdb_cell_records::standing::SuspensionCut| HoldDecision::NoneStands {
        database: Db(uuid::Uuid::from_u128(0x1ed9e2)), position: 9, fence_version: Some(cut.cut_version),
    };
    for epoch in [first_writer, writer] {
        let refused = drop_frozen(&node, db, "held", epoch, none_stands(first)).await.unwrap_err();
        assert_eq!(refused.code, rtdb_writer::errors::WRITER_EPOCH_STALE);
    }
    assert!(matches!(drop_frozen(&node, db, "held", writer, none_stands(second)).await.unwrap(), LifecycleOutcome::Dropped { .. }));
    node.kill().await;
}

/// Loses what certifies the last commits of the parked `db`: its newest root object and the archive of its seals. The park retired
/// the key of the segment, so nothing can read those commits again.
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
    let mut empty = b"RTDB-SEAL-INDEX\x03".to_vec();
    empty.extend_from_slice(&[0_u64.to_be_bytes(); 2].concat());
    cell.plant(&ObjectKey::new(format!("{archive}/manifest")).unwrap(), bytes::Bytes::from(empty)).await;
}

// An owner that deletes a whole family: its original was restored in place while a branch stood, and part of the branch's history
// can never be certified.
// Actions and assertions:
// 1. A branch and a copy are forked, and the parent is then restored to a position below both cuts and written again.
// 2. The parent is frozen and dropped. Its order says that no hold stood at one position of its ledger.
// 3. Each fork is frozen, loses what certifies its end and is dropped: the branch under the parent's decision, the copy under one
//    that was read in a ledger of its own.
// 4. The branch is disposed of. The copy waits, because a hold can stand in its own ledger.
// Must NOT happen: a copy destroyed on the word of its source.
#[tokio::test(flavor = "multi_thread")]
async fn the_drop_of_a_restored_original_frees_its_branch_and_never_a_copy() {
    use rtdb_cell_records::records::HoldDecision;

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    let (first, _) = node.put_recorded(parent, &[(1, "kept")]).await.unwrap();
    node.put(parent, &[(2, "undone")]).await.unwrap();
    let (branch, _) = node.fork(parent, "branch", None, None).await.unwrap();
    let (copy, _) = node.fork(parent, "copy", None, None).await.unwrap();
    node.restore(parent, first, None).await.unwrap();
    node.put(parent, &[(3, "after the restore")]).await.unwrap();

    let ledger = Db(uuid::Uuid::from_u128(0x1ed9e2));
    let none_stands = |ledger, cut: rtdb_cell_records::standing::SuspensionCut| HoldDecision::NoneStands {
        database: ledger, position: 9, fence_version: Some(cut.cut_version),
    };
    let (writer, cut) = freeze(&node, parent, 1).await;
    drop_frozen(&node, parent, "parent", writer, none_stands(ledger, cut)).await.unwrap();

    for (fork, name, read_in) in [(branch, "branch", ledger), (copy, "copy", Db(uuid::Uuid::from_u128(0xc0b1)))] {
        node.put(fork, &[(4, name)]).await.unwrap();
        let (writer, cut) = freeze(&node, fork, 2).await;
        uncertify(&cell, fork, cut.head_position).await;
        drop_frozen(&node, fork, name, writer, none_stands(read_in, cut)).await.unwrap();
    }

    wait_for_storage_disposal(&cell, &node, &[branch]).await;
    for _ in 0..4 { node.dispose_due().await.unwrap(); }
    let objects = cell.objects();
    let disposal = CollectionRecords::new(&objects);
    assert!(!disposal.disposal_admitted(copy.0).await.unwrap(), "a later hold can stand in the copy");
    assert!(disposal.disposal_settled(parent.0).await.unwrap().is_none(), "the parent's order stays for as long as a fork is judged by it");
    node.kill().await;
}

// A fork that was prepared and never attached, whose parent is dropped.
// Actions and assertions:
// 1. The list of forks, read after the drop, names the fork and can no longer grow. The parent's disposal waits for the fork.
// 2. The fork is discarded without its parent, and a repeat has the same answer.
// 3. The list shows no living fork, and both databases are disposed of.
#[tokio::test(flavor = "multi_thread")]
async fn a_prepared_fork_of_a_dropped_parent_is_listed_and_discarded() {
    use rtdb_cell::lifecycle::{desk::ForkState, fork_list_step::ForkGrowth};
    use rtdb_cell_records::records::{DiscardedBirth, ForkDiscard, ForkDiscardFence, ForkDiscardTarget, HoldDecision};

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    let (position, time) = node.put_recorded(parent, &[(1, "inherited")]).await.unwrap();
    node.park(parent).await.unwrap();
    let cut = rtdb_value::coord::TerminalCut { position, time_micros: Some(time) };
    let child = Db(uuid::Uuid::new_v4());
    node.acts().prepare_fork(child, PreparedFork {
        reservation: [3; 32],
        retry_digest: [1; 32],
        purpose: rtdb_history::lineage::ForkPurpose::Branch,
        admitted: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().admitting(rtdb_history::lineage::Audience::Closed),
        seed: rtdb_history::lineage::AudienceSeed::new([0x5c; 32]),
        parent, cut,
        evidence: node.seats().cut_seal_for(parent, Lsn(position)).await.unwrap().unwrap().bytes().unwrap(),
        filter: None, feed_key: b"never-attached".to_vec(), window: None,
        expires_at: now_micros().div_euclid(1_000) + 60_000, custody_edep: None,
    }).await.unwrap();

    let (writer, _) = freeze(&node, parent, 1).await;
    drop_frozen(&node, parent, "parent", writer, HoldDecision::TargetOnly).await.unwrap();
    let forks = || async {
        let LifecycleReadAnswer::Forks(Some(list)) = node.acts().read(LifecycleRead::Forks { db: parent, after: None }).await.unwrap()
            else { panic!("a dropped database answers with its forks") };
        assert_eq!(list.growth, ForkGrowth::Never);
        list.forks
    };
    assert_eq!(forks().await.iter().map(|fork| fork.child).collect::<Vec<_>>(), [child]);
    node.dispose_due().await.unwrap();
    let objects = cell.objects();
    let disposal = CollectionRecords::new(&objects);
    assert!(disposal.disposal_settled(parent.0).await.unwrap().is_none(), "the prepared fork holds the parent's disposal");

    let order = ForkDiscard { reservation: [3; 32], decision: [4; 32] };
    let target = ForkDiscardTarget { parent, cut, filtered: false, feed_key: b"never-attached".to_vec() };
    let other = ForkDiscard { reservation: [5; 32], decision: [6; 32] };
    let filtered = ForkDiscardTarget { filtered: true, ..target.clone() };
    assert_eq!(node.acts().discard_fork(child, other, target.clone()).await.unwrap_err().code, rtdb_log::errors::FORK_DISPOSITION);
    assert_eq!(node.acts().discard_fork(child, order, filtered).await.unwrap_err().code, rtdb_log::errors::FORK_DISPOSITION);
    let discarded = node.acts().discard_fork(child, order, target.clone()).await.unwrap();
    assert!(matches!(&discarded, LifecycleOutcome::ForkDiscarded { fence: ForkDiscardFence::Born { birth: DiscardedBirth::Sealed(_), .. }, .. }));
    assert_eq!(node.acts().discard_fork(child, order, target).await.unwrap(), discarded);
    assert!(forks().await.iter().all(|fork| fork.child == child && fork.state == ForkState::Ended));

    wait_for_storage_disposal(&cell, &node, &[parent, child]).await;
    node.kill().await;
}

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
    use rtdb_lineage::{lineage, lineage_secrets};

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
        match lineage::record_child(&objects, parent.0, late.0, lineage::Birth::fork(cut, None, None), None, lineage::BornOn::default()).await {
            Ok(()) => {
                for _ in 0..4 { node.dispose_due().await.unwrap(); }
                let held = lineage::lineage(&objects, parent.0).await.unwrap();
                assert!(held.has_live_children() && !held.birth_refused(), "{passes} passes: the late child holds the id");
                assert!(lineage_secrets::has_birth(&objects, parent.0).await.unwrap(), "{passes} passes: the family record stays");
                assert!(disposal.disposal_settled(parent.0).await.unwrap().is_none(), "{passes} passes: no receipt over a live child");
            }
            Err(refused) => {
                assert_eq!(refused.code, rtdb_lineage::errors::LINEAGE_UNLINKED, "{passes} passes");
                assert!(!lineage::has_child(&objects, parent.0, late.0).await.unwrap(), "{passes} passes: a refused child is not linked");
            }
        }
        lineage::remove(&objects, late.0).await.unwrap();
        wait_for_storage_disposal(&cell, &node, &[parent]).await;

        let cold = rtdb_fold_persisted::durable_roots::ColdImage::empty(
            rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])),
        ).unwrap();
        let refused = rtdb_fold_persisted::durable_roots::put_birth_root(&objects, parent.0, &cold, None).await.unwrap_err();
        assert_eq!(refused.code, rtdb_lineage::errors::LINEAGE_UNLINKED, "{passes} passes: an ended id is not born again");
        assert_eq!(under(&cell, &format!("db/{}/", parent.0)).await, Vec::<String>::new());
        assert!(!lineage_secrets::has_birth(&objects, parent.0).await.unwrap(), "{passes} passes");
        node.kill().await;
    }
}

// A list of forks that says `never` is final, also for a birth that was ordered before the Drop and stopped before it judged
// its parent. A Restore that keeps the undone head bears that fork in one step, and a declared loss bears its successor.
// Setup: one parked parent. One attempt stops before it opens its edge, and one between its edge and its judgment.
// Actions and assertions: the parent is dropped and listed, and each attempt then goes on. It is refused and bears nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_birth_that_stalled_over_the_drop_of_its_parent_bears_nothing() {
    use rtdb_cell::lifecycle::{acts::{BirthAdmission, BirthPlan}, desk::LifecycleRead, fork_list_step::ForkGrowth};
    use rtdb_lineage::lineage;

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    let (position, _) = node.put_recorded(parent, &[(1, "inherited")]).await.unwrap();
    node.park(parent).await.unwrap();
    let source = node.registers().control_records().require_rebuildable(
        &rtdb_cell_records::records::Cell::new(support::CELL), parent,
    ).await.unwrap();
    let kept = BirthPlan::Forked { custody_edep: None, kept_by: None, parent: source.clone(), cut_position: position, filter: None, window: None };
    let successor = BirthPlan::LossSuccessor {
        lost: source, window: rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, custody_edep: None,
        evidence: LossEvidence {
            keepers: vec![1, 2], replaced: Vec::new(), terminated: vec!["i-keeper-a".into()], statement: "terminated".into(), confirmed: true,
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
    let LifecycleReadAnswer::Forks(Some(list)) = node.acts().read(LifecycleRead::Forks { db: parent, after: None }).await.unwrap()
        else { panic!("a dropped database answers with its forks") };
    assert_eq!(list.growth, ForkGrowth::Never);
    let listed: std::collections::BTreeSet<_> = list.forks.iter().map(|fork| fork.child).collect();
    assert_eq!(listed, attempts.iter().filter(|(_, armed, _)| *armed).map(|(child, ..)| *child).collect());

    let terms = || rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]));
    for (child, _, plan) in attempts {
        let refused = node.seats().birth(child, &plan, terms(), BirthAdmission::Replay).await.unwrap_err();
        assert_eq!(refused.code.name, rtdb_value::error::GONE, "{refused:?}");
        assert!(matches!(node.log().database(child.0).head().await, Err(logkeeper_contract::Refusal::NotFound)));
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
#[tokio::test(flavor = "multi_thread")]
async fn a_fork_of_a_closed_parent_is_refused_for_good_and_every_retry_says_so() {
    use rtdb_cell::lifecycle::desk::LifecycleRead;
    use rtdb_cell_records::errors::FORK_ID_SPENT;
    use rtdb_lineage::lineage;

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    let (position, time) = node.put_recorded(parent, &[(1, "inherited")]).await.unwrap();
    node.park(parent).await.unwrap();
    let evidence = node.seats().cut_seal_for(parent, Lsn(position)).await.unwrap().unwrap().bytes().unwrap();
    let fork = PreparedFork {
        reservation: [3; 32],
        retry_digest: [1; 32],
        purpose: rtdb_history::lineage::ForkPurpose::Branch,
        admitted: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().admitting(rtdb_history::lineage::Audience::Closed),
        seed: rtdb_history::lineage::AudienceSeed::new([0x5c; 32]),
        parent,
        cut: rtdb_value::coord::TerminalCut { position, time_micros: Some(time) },
        evidence,
        filter: None,
        feed_key: b"range-child".to_vec(),
        window: None,
        expires_at: now_micros().div_euclid(1_000) + 60_000,
        custody_edep: None,
    };
    let child = Db(uuid::Uuid::new_v4());
    let objects = cell.objects();
    let stalled = uuid::Uuid::new_v4();
    lineage::open_birth_edge(&objects, parent.0, child.0, now_micros(), stalled, i64::MAX, None).await.unwrap();
    assert!(matches!(node.drop_db(parent, "parent").await.unwrap(), LifecycleOutcome::Dropped { .. }));

    let slot = |node: &Node| node.log().database(child.0);
    let mut answered = None;
    for _ in 0..20 {
        let closed = lineage::lineage(&objects, parent.0).await.unwrap().opens_no_edge();
        let refused = node.acts().prepare_fork(child, fork.clone()).await.unwrap_err();
        if refused.code == FORK_ID_SPENT { answered = Some(refused); break; }
        assert!(!closed, "a closed parent makes the refusal final: {refused:?}");
        assert!(matches!(slot(&node).head().await, Err(logkeeper_contract::Refusal::NotFound)), "an open refusal fences nothing");
        node.dispose_due().await.unwrap();
    }
    assert!(answered.expect("the disposal closes the parent").message.unwrap().contains(&child.to_string()));
    assert!(matches!(slot(&node).head().await, Err(logkeeper_contract::Refusal::RetiredUnborn { .. })));
    assert_eq!(node.acts().prepare_fork(child, fork.clone()).await.unwrap_err().code, FORK_ID_SPENT);
    assert_eq!(node.acts().read(LifecycleRead::ForkBirth { child, log_cut: None }).await.unwrap_err().code, FORK_ID_SPENT);

    node.kill().await;
    let node = cell.start_node().await.unwrap();
    // The stalled attempt still owns its edge, so it can link. Its child has no head slot to be born in.
    let linked = lineage::record_child(&objects, parent.0, child.0, lineage::Birth::fork(position, None, None), None, lineage::BornOn::default()).await;
    assert!(linked.is_ok() || linked.unwrap_err().code == rtdb_lineage::errors::LINEAGE_UNLINKED);
    assert_eq!(node.acts().prepare_fork(child, fork.clone()).await.unwrap_err().code, FORK_ID_SPENT);
    let late = Some(rtdb_value::lapse::WitnessedLower::from_persisted_widened(rtdb_value::timestamp::Timestamp(i64::MAX)));
    let left = lineage::close_birth_edge(&objects, parent.0, child.0, stalled, late).await.unwrap();
    assert_ne!(left, lineage::AttemptEdge::Unsettled, "the deadline settles the birth");
    wait_for_storage_disposal(&cell, &node, &[parent]).await;
    for _ in 0..20 {
        if lineage::lineage(&objects, child.0).await.unwrap().is_spent() { break; }
        node.dispose_due().await.unwrap();
    }
    assert!(lineage::lineage(&objects, child.0).await.unwrap().is_spent());
    assert_eq!(node.acts().prepare_fork(child, fork).await.unwrap_err().code, FORK_ID_SPENT, "and after both are gone");
    node.kill().await;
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
                assert_eq!(settled.end, head(node, db).await.recorded().0, "disposal names the selected End");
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
    let end = head(node, db).await;
    let root = node.storage().newest_root(db.0).await.unwrap().map(|root| root.through);
    let archive = rtdb_reclaim_ledger::seal_archive::Archive::new(
        node.storage().store().as_ref(), node.storage().domain_name(), db.0, logkeeper_contract::Replication::Standard,
    );
    let certified = archive.certified_ranges().await.unwrap();
    let roots = disposal.has_registered_root(db.0).await.unwrap();
    let final_retirement = disposal.has_final_retirement(db.0).await.unwrap();
    let tombstones = disposal.tombstones(db.0).await.unwrap().len();
    let lineage = rtdb_lineage::lineage::lineage(&objects, db.0).await.unwrap();
    let edges = !lineage.edges.is_empty();
    let children = lineage.has_live_children();
    let pending_child = lineage.has_pending_child_edit();
    let retirements = disposal.segment_retirements(db.0).await.unwrap();
    format!("{db}: end {:?}, newest root {root:?}, archive {certified:?}, registered roots {roots}, final retirement {final_retirement}, {tombstones} tombstones, open fork edges {edges}, live children {children}, pending child edit {pending_child}, segment retirements {retirements:?}", end.recorded())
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

// Segment-key distinctness.
// Setup: one cell, one node, D_SEG 2s; one keeper of S1 stopped and the first successor genesis held below quorum.
// Actions and assertions:
// 1. The first successor attempt leaves a key file that no head CAS named, and the retry installs another segment.
// 2. Every `K_S` a node created, installed or orphan, wraps a data key no other `K_S` wraps.
// Must NOT happen: an orphan's `K_S` unwrapping to an installed segment's data key, so that deleting the installed
// segment's `K_S` leaves its records readable.
#[tokio::test(flavor = "multi_thread")]
async fn every_segment_key_wraps_a_data_key_of_its_own() {
    let cell = Cell::new();
    let node = cell.start_node_with(NodeOptions { segment_lifetime: Some(Duration::from_secs(2)), ..NodeOptions::default() }).await.unwrap();
    let db = cell.create("orders", &node).await.unwrap();
    node.put(db, &[(1, "one")]).await.unwrap();
    let (Head::Hot { segment: s1, genesis: g1, .. }, _) = node.head_version(db).await.unwrap() else { panic!("the write woke it") };
    let attempt = cell.shorten_successor_genesis(s1, &g1.members[0]);
    rolled_past(&node, db, s1).await;
    let orphan = attempt.get().expect("the first successor genesis was attempted");
    let cases = head_cases(&cell, &node, db).await;
    let installed = installed(&cases).into_iter().collect();
    let (_, _, unnamed) = key_files_are_created_segments(&cell, &installed, &cell.head_cases(db).lost).await;
    assert!(unnamed.contains(orphan), "the exact attempt short of quorum left an uninstalled key file");

    let created = cell.created_keys();
    for (owner, file) in cell.segment_keys().await.unwrap() {
        if let SegmentKey::Present(key) = cell.segment_key(POOL, owner, file).await.unwrap() {
            assert!(created.contains(&(file, *key.as_bytes())), "{file:?}'s key file unwraps to the data key it was created with");
        }
    }
    for (at, (segment, key)) in created.iter().enumerate() {
        for (other, other_key) in &created[at + 1..] {
            assert!(key != other_key, "{segment:?} and {other:?} wrap one data key");
        }
    }
    node.kill().await;
}

/// `kept`, the exact seal and the frame of a terminal cut: the frame is the one at `at`, and opens under the seal.
fn kept_seal(kept: Option<rtdb_cell_records::standing::KeptSeal>, at: u64) -> logkeeper_contract::BatchSeal {
    let kept = kept.expect("a kept seal and its frame");
    let frame = kept.opened().unwrap();
    assert_eq!(frame.position().unwrap(), Lsn(at), "the frame at the cut");
    frame.verify().unwrap();
    exact_seal(Some(kept.seal), at)
}

/// `sealed`, an act's exact seal: decoded, verified under the genesis it inlines alone, and of the batch holding `at`.
fn exact_seal(sealed: Option<Vec<u8>>, at: u64) -> logkeeper_contract::BatchSeal {
    let sealed = rtdb_log::writer_seal::WriterSeal::decode(&sealed.expect("an exact seal")).expect("the seal and its genesis decode");
    let seal = sealed.seal.expect("a writer seal");
    assert!(seal.verifies_batch(&sealed.genesis.header()), "it verifies under the genesis it inlines, with nothing else");
    assert!(seal.span_valid(sealed.genesis.base) && seal.holds(Lsn(at)), "it is the seal of the batch holding the cut");
    seal
}

async fn seal_terminal(
    node: &Node,
    db: Db,
    successor: Db,
    expected: rtdb_value::coord::TerminalCut,
    retain_for: u64,
) -> rtdb_value::error::Result<LifecycleOutcome> {
    let evidence = TerminalSealEvidenceRecord {
        database: db,
        successor: successor.0,
        cut_version: rtdb_value::coord::Version(expected.position),
        cut_time_micros: expected.time_micros,
        capture_digest: [5; 32],
        sealed_batch: None,
        split_children: Vec::new(),
        split_source: None,
        retain_for,
        retain_until_micros: None,
    };
    node.acts().seal_terminal(db, evidence).await
}

// A fork's exact seal (SEALREC-v1).
// Setup: one cell, one node.
// Actions and assertions:
// 1. Create P and write twice; fork it, awake, at the first write's position.
// 2. The fork's cut carries the keepers' seal of the batch holding that position, which verifies with its genesis alone.
// Must NOT happen: no seal, or the seal of a later batch.
#[tokio::test(flavor = "multi_thread")]
async fn a_fork_of_an_awake_parent_at_a_cut_inside_its_history_carries_the_exact_seal_of_that_batch() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    let _session = node.session(parent).await.unwrap();
    let (first, _) = node.put_recorded(parent, &[(1, "one"), (2, "two")]).await.unwrap();
    node.put(parent, &[(3, "three")]).await.unwrap();
    let _ = node.fork(parent, "child", Some(first), None).await.unwrap();
    let sealed = node.seats().cut_seal_for(parent, Lsn(first)).await.unwrap().map(|seal| seal.bytes().unwrap());
    exact_seal(sealed, first);
    node.kill().await;
}

// A fork's history window.
// Setup: one cell, one node, a parent that keeps 35 days, not the default seven.
// Actions and assertions:
// 1. Fork the parent awake, parked, and through the hosted prepare: no order names a window, and each child keeps the parent's.
// 2. Fork it for a named window: that child keeps the named one.
// 3. Restore the parent and keep its undone head: the kept copy and the restored database both keep the parent's.
// Must NOT happen: a child that keeps the default window, whose history then ends before its parent's.
#[tokio::test(flavor = "multi_thread")]
async fn a_fork_and_the_copy_a_restore_keeps_take_the_window_of_their_parent() {
    use rtdb_value::coord::TerminalCut;

    let long = Duration::from_secs(35 * 86_400);
    assert!(long > rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW);
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    let window = |db: Db| {
        let node = &node;
        async move {
            let _session = node.session(db).await.unwrap();
            node.seats().restore_points(db).await.unwrap().readable_floor.history_window_secs
        }
    };
    let session = node.session(parent).await.unwrap();
    node.seats().held(parent).unwrap().maintenance().set_history_window(long).await.unwrap();
    let (first, time) = node.put_recorded(parent, &[(1, "kept")]).await.unwrap();
    node.put(parent, &[(2, "undone")]).await.unwrap();

    let (awake, _) = node.fork(parent, "awake", Some(first), None).await.unwrap();
    assert_eq!(window(awake).await, long.as_secs());

    drop(session);
    node.park(parent).await.unwrap();
    let (parked, _) = node.fork(parent, "parked", Some(first), None).await.unwrap();
    assert_eq!(window(parked).await, long.as_secs());

    let evidence = node.seats().cut_seal_for(parent, Lsn(first)).await.unwrap().unwrap().bytes().unwrap();
    let hosted = Db(uuid::Uuid::new_v4());
    let order = PreparedFork {
        reservation: [3; 32],
        retry_digest: [1; 32],
        purpose: rtdb_history::lineage::ForkPurpose::Branch,
        admitted: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().admitting(rtdb_history::lineage::Audience::Closed),
        seed: rtdb_history::lineage::AudienceSeed::new([0x5c; 32]),
        parent,
        cut: TerminalCut { position: first, time_micros: Some(time) },
        evidence,
        filter: None,
        feed_key: b"hosted".to_vec(),
        window: None,
        expires_at: now_micros().div_euclid(1_000) + 60_000,
        custody_edep: None,
    };
    let prepared = node.acts().prepare_fork(hosted, order.clone()).await.unwrap();
    assert_eq!(node.acts().prepare_fork(hosted, order).await.unwrap(), prepared, "a repeat finds the child whatever window it kept");
    assert_eq!(window(hosted).await, long.as_secs());

    let named = Db(uuid::Uuid::new_v4());
    let day = Duration::from_secs(86_400);
    node.acts().fork(parent, named, &DatabaseName::parse("named").unwrap(), first, None, Some(day), None).await.unwrap();
    assert_eq!(window(named).await, day.as_secs());

    let kept = Db(uuid::Uuid::new_v4());
    let last_commit = node.last_commit(parent).await.unwrap();
    node.acts().restore(parent, rtdb_cell::lifecycle::acts::RestoreOrder {
        target: TerminalCut { position: first, time_micros: None },
        statement: rtdb_cell_records::records::RestoreStatement {
            restored: parent, basis: rtdb_cell_records::records::RestoreBasis::Standalone { last_commit },
        },
        sender: rtdb_cell_records::standing::SuspensionParty::operator("operator"),
        keep_as: Some((DatabaseName::parse("before").unwrap(), kept)),
        window: None,
        retry_digest: [7; 32],
        custody_edep: None,
    }).await.unwrap();
    assert_eq!(window(kept).await, long.as_secs());
    assert_eq!(window(parent).await, long.as_secs());
    node.kill().await;
}

/// A copy of the undone state that was made too early stays, and the restore undoes nothing. Another id keeps every commit. The
/// commits after the copy came over an ordinary roll of the same writer, or from a second node that took the database over.
#[tokio::test(flavor = "multi_thread")]
async fn a_restore_undoes_nothing_that_its_kept_copy_lacks() {
    for taken_over in [false, true] {
        let cell = Cell::new();
        let first = cell.start_node().await.unwrap();
        let second = cell.start_node().await.unwrap();
        let parent = cell.create("parent", &first).await.unwrap();
        let (at, _) = first.put_recorded(parent, &[(1, "kept")]).await.unwrap();
        let copy = Db(uuid::Uuid::new_v4());
        first.acts().fork(parent, copy, &DatabaseName::parse("before").unwrap(), at, None, None, None).await.unwrap();
        first.put(parent, &[(2, "after the copy")]).await.unwrap();

        let node = if taken_over {
            first.kill().await;
            tokio::time::timeout(Duration::from_secs(60), async {
                while second.put(parent, &[(3, "last")]).await.is_err() { tokio::time::sleep(Duration::from_millis(200)).await; }
            }).await.expect("the second node takes over");
            second
        } else {
            first.park(parent).await.unwrap();
            first.put(parent, &[(3, "last")]).await.unwrap();
            second.kill().await;
            first
        };
        let all = docs(&[(1, "kept"), (2, "after the copy"), (3, "last")]);
        let last_commit = node.last_commit(parent).await.unwrap();
        let order = |name: &str, kept: Db, retry: u8| rtdb_cell::lifecycle::acts::RestoreOrder {
            target: rtdb_value::coord::TerminalCut { position: at, time_micros: None },
            statement: rtdb_cell_records::records::RestoreStatement {
                restored: parent, basis: rtdb_cell_records::records::RestoreBasis::Standalone { last_commit },
            },
            sender: rtdb_cell_records::standing::SuspensionParty::operator("operator"),
            keep_as: Some((DatabaseName::parse(name).unwrap(), kept)),
            window: None,
            retry_digest: [retry; 32],
            custody_edep: None,
        };

        let refused = node.acts().restore(parent, order("before", copy, 7)).await.unwrap_err();
        assert_eq!(refused.code, rtdb_cell_records::errors::CLAIMED_ID_BOUND, "taken over: {taken_over}");
        assert_eq!(node.session(parent).await.unwrap().docs(None).await.unwrap(), all, "nothing was undone");
        assert_eq!(node.session(copy).await.unwrap().docs(None).await.unwrap(), docs(&[(1, "kept")]), "the copy stays");

        let whole = Db(uuid::Uuid::new_v4());
        node.acts().restore(parent, order("before-again", whole, 8)).await.unwrap();
        assert_eq!(node.session(whole).await.unwrap().docs(None).await.unwrap(), all);
        assert_eq!(node.session(parent).await.unwrap().docs(None).await.unwrap(), docs(&[(1, "kept")]));
        node.kill().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn discard_of_an_unsigned_fork_fences_the_child_root_lsn() {
    use rtdb_cell::lifecycle::acts::{BirthAdmission, BirthPlan, VerifiedDiscardBirth};
    use rtdb_cell_records::records::{DiscardedBirth, ForkDiscard, ForkDiscardFence, ForkDiscardTarget};
    use rtdb_value::coord::TerminalCut;

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    let (version, time) = node.put_recorded(parent, &[(1, "kept")]).await.unwrap();
    node.put(parent, &[(2, "past the fork")]).await.unwrap();
    node.park(parent).await.unwrap();

    let child = Db(uuid::Uuid::new_v4());
    let source = node.registers().control_records().require_rebuildable(
        &rtdb_cell_records::records::Cell::new(support::CELL), parent,
    ).await.unwrap();
    let born = node.seats().birth(child, &BirthPlan::Forked {
        custody_edep: None, kept_by: None,
        parent: source, cut_position: version, filter: None, window: None,
    }, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])), BirthAdmission::Fresh).await.unwrap();
    assert!(born.birth_bytes.is_empty());
    assert!(born.lsn > version);

    let target = ForkDiscardTarget {
        parent, cut: TerminalCut { position: version, time_micros: Some(time) },
        filtered: false, feed_key: Vec::new(),
    };
    assert_eq!(
        node.seats().verify_discard_birth(child, &target).await.unwrap(),
        VerifiedDiscardBirth::Unsealed { root_lsn: rtdb_value::coord::Lsn(born.lsn) },
    );
    let mut wrong = target.clone();
    wrong.cut.position = born.lsn;
    let error = node.seats().verify_discard_birth(child, &wrong).await.unwrap_err();
    assert_eq!(error.code.name, rtdb_log::errors::FORK_DISPOSITION.name);

    let order = ForkDiscard { reservation: [3; 32], decision: [4; 32] };
    for _ in 0..2 {
        let LifecycleOutcome::ForkDiscarded { fence, .. } =
            node.acts().discard_fork(child, order, target.clone()).await.unwrap()
        else {
            panic!("expected the discard outcome");
        };
        assert!(matches!(
            fence,
            ForkDiscardFence::Born { position, birth: DiscardedBirth::EndedBeforeSeal, .. } if position == born.lsn
        ));
    }
    node.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_filtered_fork_hides_id_bounds_until_its_birth_record_is_opened() {
    use rtdb_cell::head_evidence::{ConfirmedKind, ParkedEvidence};
    use rtdb_value::coord::TerminalCut;
    use {rtdb_history::lineage::restore::RestoreCutProof, rtdb_history::fork_filter::ForkFilter, rtdb_log::sealed_frame::SealedBirth};

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    node.put_fork_docs(parent, &[(b"patient", b"id-start", "inherited"), (b"patient", b"z", "filtered out")], true).await.unwrap();
    node.park(parent).await.unwrap();
    let observed = node.head_evidence(parent).await.unwrap();
    let ConfirmedKind::Parked { evidence: Some(ParkedEvidence::Exact(parent_seal)), .. } = observed.kind else {
        panic!("expected Exact evidence of the parent cut");
    };
    let child = Db(uuid::Uuid::new_v4());
    // The rows of app.fork_docs at place "patient" with ids in [id-start, id-stop).
    let start = b"id-start";
    let end = b"id-stop";
    let filter = ForkFilter::new(vec![rtdb_history::fork_filter::ForkFilterEntry::new(
        rtdb_value::id::TableRef::new("app", "fork_docs"),
        rtdb_value::place::Selector::Places([b"patient".to_vec()].into()),
        Some(rtdb_history::fork_filter::ForkIdRange::new(start.to_vec(), Some(end.to_vec())).unwrap()),
    ).unwrap()]).unwrap();
    let desk = cell.fork_desk(&node).await.unwrap();
    let (outcome, reservation) = desk.prepare("parent", child, PreparedFork {
        reservation: [3; 32],
        retry_digest: [1; 32],
        purpose: rtdb_history::lineage::ForkPurpose::Branch,
        admitted: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().admitting(rtdb_history::lineage::Audience::Closed),
        seed: rtdb_history::lineage::AudienceSeed::new([0x5c; 32]),
        parent,
        cut: TerminalCut { position: observed.position, time_micros: observed.time_micros },
        evidence: parent_seal.bytes().unwrap(),
        filter: Some(filter.clone()),
        feed_key: b"filtered-fork".to_vec(),
        window: None,
        expires_at: now_micros().div_euclid(1_000) + 60_000,
        custody_edep: None,
    }).await.unwrap();
    let LifecycleOutcome::Forked { child: prepared_child, birth_bytes, .. } = outcome else {
        panic!("expected Forked outcome: {outcome:?}");
    };
    assert_eq!(prepared_child, child);
    let birth = SealedBirth::decode(&birth_bytes).unwrap();
    assert_eq!(birth.witness.genesis.feed_key.as_bytes(), b"filtered-fork");
    let header = &birth.frame.opening.header;
    let bytes = header.encode().unwrap();
    let canonical = filter.split_bytes().unwrap();
    let log = node.log().database(child.0);
    let initial_root = rtdb_fold_persisted::durable_roots::birth_object(node.storage().buffers().object_store().as_ref(), child.0)
        .await.unwrap().unwrap().root;
    for public in [&bytes[..], initial_root.as_ref()] {
        for clear in [start.as_slice(), end.as_slice(), canonical.as_slice()] {
            assert!(!public.windows(clear.len()).any(|part| part == clear));
        }
    }
    let (head_bytes, _) = logkeeper::Objects::get(cell.head_objects(), &logkeeper::locator::head_key(&log.db)).await.unwrap().unwrap();
    for clear in [start.as_slice(), end.as_slice(), canonical.as_slice()] {
        assert!(!head_bytes.windows(clear.len()).any(|part| part == clear));
    }

    let opening = node.storage().record_keys().open_fork_filter(&log).await.unwrap().unwrap();
    assert_eq!(opening.filter, filter);
    assert!(opening.verifies(header.birth().unwrap().filter_digest().unwrap()).unwrap());
    assert!(!bytes.windows(opening.salt.len()).any(|part| part == opening.salt.as_slice()));

    node.park(child).await.unwrap();
    assert!(node.storage().record_keys().open_fork_filter(&log).await.unwrap().is_none());
    let buffers = node.storage().buffers();
    let archive = rtdb_reclaim_ledger::seal_archive::Archive::new(
        buffers.object_store().as_ref(), node.storage().domain_name(), child.0, logkeeper_contract::Replication::Standard,
    );
    let (frame, witness) = archive.birth().await.unwrap().unwrap();
    assert_eq!(frame, birth.frame);
    frame.verify(&witness, witness.genesis.base).unwrap();

    let source = rtdb_cell_records::records::ForkSource {
        parent, cut: TerminalCut { position: observed.position, time_micros: observed.time_micros },
    };
    // A prepared child already has a signed, archived birth. Its pending
    // reservation must not be sufficient for either form of terminal seal.
    let split = TerminalSealEvidenceRecord {
        database: parent, successor: uuid::Uuid::nil(),
        cut_version: rtdb_value::coord::Version(source.cut.position), cut_time_micros: source.cut.time_micros,
        capture_digest: [5; 32], sealed_batch: None, split_source: None, retain_for: 60, retain_until_micros: None,
        split_children: vec![(child, header.birth().unwrap().filter_digest().unwrap().0), (Db(uuid::Uuid::new_v4()), [1; 32])],
    };
    use rtdb_cell_records::records::SplitChildRefusal;
    let pending = node.acts().seal_terminal(parent, split.clone()).await.unwrap_err();
    assert_eq!(SplitChildRefusal::from_anomaly(&pending), Some(SplitChildRefusal::NotReserved(child)));
    assert_eq!(seal_terminal(&node, parent, child, source.cut, 0).await.unwrap_err().code,
        rtdb_cell_records::errors::NOT_FORKED_AT);
    assert!(!matches!(head(&node, parent).await, Head::End { .. }));

    let attached = desk.attach(child, "child", reservation, source, b"filtered-fork").await.unwrap();
    assert!(matches!(attached, LifecycleOutcome::Created { database, .. } if database == child));
    // Attachment removes the pending refusal. This child now passes its
    // split check, but its projection still cannot succeed the entire parent.
    let other = split.split_children[1].0;
    let missing = node.acts().seal_terminal(parent, split).await.unwrap_err();
    assert_eq!(SplitChildRefusal::from_anomaly(&missing), Some(SplitChildRefusal::NotReserved(other)));
    assert_eq!(seal_terminal(&node, parent, child, source.cut, 0).await.unwrap_err().code,
        rtdb_cell_records::errors::NOT_FORKED_AT);
    assert!(!matches!(head(&node, parent).await, Head::End { .. }));
    node.put_fork_docs(child, &[(b"patient", b"id-start", "changed"), (b"patient", b"z", "child only")], false).await.unwrap();
    let cut = header.birth().unwrap().forked().unwrap().branch().unwrap();
    let to = TerminalCut { position: cut.cut.basis.version.0, time_micros: cut.time_micros() };
    let receipt = node.restore(child, to.position, None).await.unwrap().unwrap();
    assert_eq!(receipt.restored.unwrap().proof, RestoreCutProof::ForkBirth(birth.encode().unwrap()));
    assert_eq!(node.session(child).await.unwrap().rows("SELECT v FROM app.fork_docs").await.unwrap(), vec![vec![Some("inherited".into())]]);
    node.kill().await;
}

// A terminal seal of a database that still owes an owner counter to its receiver.
// 1. Add to a counter, park the database and fork it at its head.
// 2. Seal it in favour of the fork, which took over no counter: refused by name, and the database stands.
#[tokio::test(flavor = "multi_thread")]
async fn a_terminal_seal_is_refused_while_the_database_owes_an_owner_counter() {
    use rtdb_value::coord::TerminalCut;

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let db = cell.create("owing", &node).await.unwrap();
    node.put(db, &[(1, "kept")]).await.unwrap();
    node.add_owner_counter(db).await.unwrap();
    node.park(db).await.unwrap();
    let Register::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through, .. }, .. }) = head(&node, db).await else { panic!("parked") };
    let at = TerminalCut { position: through.0, time_micros: node.head_evidence(db).await.unwrap().time_micros };
    let (successor, _) = node.fork(db, "successor", Some(at.position), None).await.unwrap();
    let refused = seal_terminal(&node, db, successor, at, 0).await.unwrap_err();
    assert_eq!(refused.code, rtdb_cell_records::errors::TERMINAL_COUNTERS_PENDING);
    assert!(matches!(head(&node, db).await, Register::Cold(_)), "nothing ended");
    node.kill().await;
}

// The ordered drop of a suspended database that owes an owner counter.
// 1. Add to a counter and suspend the database.
// 2. Order its drop over that suspension: refused by name, and the database stands.
// 3. The suspension carries no mark of the refused drop, so its caller can resume the database.
#[tokio::test(flavor = "multi_thread")]
async fn a_drop_is_refused_while_the_database_owes_an_owner_counter() {
    use rtdb_cell_records::{records::HoldDecision, standing::{ReceiptKey, ResumeOrder, ResumeTarget, SuspensionParty}};

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let db = cell.create("owing", &node).await.unwrap();
    node.put(db, &[(1, "kept")]).await.unwrap();
    node.add_owner_counter(db).await.unwrap();
    let (writer_epoch, frozen) = freeze(&node, db, 1).await;
    let refused = drop_frozen(&node, db, "owing", writer_epoch, HoldDecision::TargetOnly).await.unwrap_err();
    assert_eq!(refused.code, rtdb_cell_records::errors::TERMINAL_COUNTERS_PENDING);
    assert!(!matches!(head(&node, db).await, Register::End { .. }), "nothing ended");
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
    use rtdb_cell_records::{records::HoldDecision, standing::SuspensionParty};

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
            let ended = drop_frozen_saying(&node, db, name, writer_epoch, HoldDecision::TargetOnly, abandoned).await.unwrap();
            let LifecycleOutcome::Dropped { database, record, .. } = ended else { panic!("dropped: {ended:?}") };
            assert_eq!((database, record.counters.lost), (db, Some(1)), "{name}");
        }
        assert!(matches!(head(&node, db).await, Register::End { .. }), "{name}");
    }
    node.kill().await;
}

// A terminal seal's exact seal (SEALREC-v1), parked and awake.
#[tokio::test(flavor = "multi_thread")]
async fn a_terminal_seal_of_a_parked_or_awake_database_carries_the_exact_seal_at_its_final_cut() {
    use rtdb_value::coord::TerminalCut;

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parked = cell.create("parked", &node).await.unwrap();
    node.put(parked, &[(1, "kept")]).await.unwrap();
    node.park(parked).await.unwrap();
    let Register::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through, .. }, .. }) = head(&node, parked).await else { panic!("parked") };
    let at = TerminalCut { position: through.0, time_micros: node.head_evidence(parked).await.unwrap().time_micros };
    let (successor, _) = node.fork(parked, "successor", Some(at.position), None).await.unwrap();
    let outcome = seal_terminal(&node, parked, successor, at, 0).await.unwrap();
    assert!(matches!(outcome, LifecycleOutcome::TerminalSealed { database, .. } if database == parked));
    let records = node.registers().directory().shared().terminals();
    let cell_name = rtdb_store::register::Cell::new(support::CELL);
    assert!(matches!(head(&node, parked).await, Head::End { cause: EndCause::Terminal { memo, .. }, .. } if !memo.is_empty()));
    assert!(records.terminal(&cell_name, parked).await.unwrap().is_none());
    let LifecycleReadAnswer::Terminal(TerminalReplay::Sealed { evidence, .. }) =
        node.acts().read(LifecycleRead::ReplayTerminal { db: parked }).await.unwrap()
    else { panic!("expected replayed sealed terminal") };
    assert_eq!(kept_seal(evidence.sealed_batch, at.position).last, through, "the batch ending at the parked end");

    let awake = cell.create("awake", &node).await.unwrap();
    let awake_session = node.session(awake).await.unwrap();
    node.put(awake, &[(1, "written")]).await.unwrap();
    let stranger = Db(uuid::Uuid::new_v4());
    let moved = seal_terminal(&node, awake, stranger, TerminalCut { position: u64::MAX, time_micros: None }, 0).await.unwrap_err();
    assert_eq!(moved.code.name, rtdb_value::error::HEAD_MOVED);
    drop(awake_session);
    node.park(awake).await.unwrap();
    let Register::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through: awake_end, .. }, .. }) = head(&node, awake).await else { panic!("parked") };
    let awake_cut = TerminalCut { position: awake_end.0, time_micros: node.head_evidence(awake).await.unwrap().time_micros };
    let (successor, _) = node.fork(awake, "awakesuccessor", Some(awake_cut.position), None).await.unwrap();
    let outcome = seal_terminal(&node, awake, successor, awake_cut, 0).await.unwrap();
    assert!(matches!(outcome, LifecycleOutcome::TerminalSealed { database, .. } if database == awake));
    let LifecycleReadAnswer::Terminal(TerminalReplay::Sealed { evidence, .. }) =
        node.acts().read(LifecycleRead::ReplayTerminal { db: awake }).await.unwrap()
    else { panic!("expected replayed sealed terminal") };
    assert_eq!(kept_seal(evidence.sealed_batch, awake_cut.position).last.0, awake_cut.position, "the batch ending at the parked head");
    node.kill().await;
}

// A fork whose birth stopped before any writer opened it holds no record of its own, so no seal can prove its inherited cut.
// Actions and assertions:
// 1. An order at the inherited cut is refused with the head that stands, and so is its repeat. The database lives.
// 2. An order at that head, over a fork of it, ends the database with the exact seal and the frame of its cut.
#[tokio::test(flavor = "multi_thread")]
async fn a_fork_that_no_writer_opened_ends_at_the_head_that_the_refused_order_was_told() {
    use rtdb_cell::lifecycle::acts::{BirthAdmission, BirthPlan};
    use rtdb_cell_records::records::NamedRecord;
    use rtdb_value::coord::TerminalCut;

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    let (version, time) = node.put_recorded(parent, &[(1, "inherited")]).await.unwrap();
    node.park(parent).await.unwrap();
    let (records, cell_name) = (node.registers().control_records(), rtdb_cell_records::records::Cell::new(support::CELL));
    let unopened = Db(uuid::Uuid::new_v4());
    records.create_named(&cell_name, unopened, &NamedRecord {
        birth_access: Some(rtdb_database::attached::TenantAccess::Open),
        ..NamedRecord::new("unopened", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
    }).await.unwrap();
    let source = records.require_rebuildable(&cell_name, parent).await.unwrap();
    let (terms, seed) = records.birth_terms(&cell_name, unopened).await.unwrap();
    let born = node.seats().birth(unopened, &BirthPlan::Forked {
        custody_edep: None, kept_by: None, parent: source, cut_position: version, filter: None, window: None,
    }, terms.signed(seed.salt()), BirthAdmission::Fresh).await.unwrap();
    assert!(born.birth_bytes.is_empty(), "no writer signed the birth");

    let inherited = TerminalCut { position: version, time_micros: Some(time) };
    for _ in 0..2 {
        let refused = seal_terminal(&node, unopened, Db(uuid::Uuid::from_u128(9)), inherited, 0).await.unwrap_err();
        assert!(refused.moved_head().expect("the refusal tells the head that stands").position > version);
        assert!(!matches!(head(&node, unopened).await, Head::End { .. }));
    }
    node.park(unopened).await.unwrap();
    let stands = node.head_evidence(unopened).await.unwrap();
    let cut = TerminalCut { position: stands.position, time_micros: stands.time_micros };
    let (successor, _) = node.fork(unopened, "successor", Some(cut.position), None).await.unwrap();
    assert!(matches!(seal_terminal(&node, unopened, successor, cut, 0).await.unwrap(), LifecycleOutcome::TerminalSealed { .. }));
    let LifecycleReadAnswer::Terminal(TerminalReplay::Sealed { evidence, .. }) =
        node.acts().read(LifecycleRead::ReplayTerminal { db: unopened }).await.unwrap()
    else { panic!("expected replayed sealed terminal") };
    kept_seal(evidence.sealed_batch, cut.position);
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
async fn a_split_ends_an_awake_parent_past_the_cut_unless_it_was_written_to() {
    use rtdb_history::{fork_filter::ForkFilter, frame_facts::AlignedFacts};
    use rtdb_log::sealed_frame::SealedBirth;

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    for (name, written, owing) in [("quiet", false, false), ("written", true, false), ("owing", false, true)] {
        let parent = cell.create(name, &node).await.unwrap();
        if owing { node.add_owner_counter(parent).await.unwrap(); }
        node.put_fork_docs(parent, &[(&[1, 0, b'a'], b"left", "one"), (&[2, 0, b'b'], b"right", "two")], true).await.unwrap();
        let (position, time) = node.put_recorded(parent, &[(1, "closing")]).await.unwrap();
        let mut split_children = Vec::new();
        for (half, family) in [("left", 1u8), ("right", 2)] {
            let filter = ForkFilter::family(rtdb_value::id::TableRef::new("app", "fork_docs"), &[family]).unwrap();
            let (child, birth) = node.fork(parent, &format!("{name}{half}"), Some(position), Some(filter)).await.unwrap();
            assert!(SealedBirth::births_range(&birth, child.0.into_bytes(), &AlignedFacts).unwrap(), "Control reads it as a range");
            assert!(!SealedBirth::births_range(&birth, parent.0.into_bytes(), &AlignedFacts).unwrap());
            let birth = SealedBirth::decode(&birth).unwrap().branch(&AlignedFacts).unwrap().unwrap();
            split_children.push((child, birth.filter.unwrap().0));
        }
        let _session = node.session(parent).await.unwrap();
        if written { node.put(parent, &[(2, "after the cut")]).await.unwrap(); }
        assert!(matches!(head(&node, parent).await, Head::Hot { .. }), "the parent is awake when its seal is asked for");

        let evidence = TerminalSealEvidenceRecord {
            database: parent, successor: uuid::Uuid::nil(), cut_version: rtdb_value::coord::Version(position), cut_time_micros: Some(time), capture_digest: [5; 32],
            sealed_batch: None, split_children: split_children.clone(), split_source: None, retain_for: 60, retain_until_micros: None,
        };
        let sealed = node.acts().seal_terminal(parent, evidence).await;
        if written {
            assert_eq!(sealed.unwrap_err().code.name, rtdb_value::error::HEAD_MOVED);
            assert!(!matches!(head(&node, parent).await, Head::End { .. }));
            continue;
        }
        if owing {
            assert_eq!(sealed.unwrap_err().code, rtdb_cell_records::errors::TERMINAL_COUNTERS_PENDING);
            assert!(!matches!(head(&node, parent).await, Head::End { .. }), "nothing ended");
            continue;
        }
        let LifecycleOutcome::TerminalSplit { children, end_position, .. } = sealed.unwrap() else { panic!("expected a split end") };
        assert_eq!(children, split_children);
        assert!(end_position > position, "the park recorded its own publications after the cut");
        let LifecycleReadAnswer::Terminal(TerminalReplay::Split { evidence, .. }) =
            node.acts().read(LifecycleRead::ReplayTerminal { db: parent }).await.unwrap()
        else { panic!("expected a replayed split") };
        assert_eq!(evidence.cut_version, rtdb_value::coord::Version(position));
        assert_eq!(kept_seal(evidence.sealed_batch, position).last.0, position, "the batch that ends at the closing cut");
    }
    node.kill().await;
}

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
    use rtdb_value::coord::TerminalCut;

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    let (position, cap) = node.put_recorded(parent, &[(1, "kept")]).await.unwrap();
    let (_, undone_time) = node.put_recorded(parent, &[(1, "undone")]).await.unwrap();
    assert!(undone_time > cap);

    let to = TerminalCut { position, time_micros: Some(cap) };
    let receipt = node.restore(parent, to.position, None).await.unwrap().unwrap();
    let marker = receipt.restored.unwrap();
    let signed = rtdb_log::sealed_frame::SealedRestore::decode(&marker.sealed_restore, &rtdb_history::frame_facts::AlignedFacts).unwrap();
    let observed = node.head_evidence(parent).await.unwrap();
    assert!(matches!(observed.kind, ConfirmedKind::Parked { .. }));
    assert_eq!(observed.position, signed.marker_position().0);
    assert_eq!(observed.frame_digest, Some(marker.marker.frame_digest));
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
    assert_eq!(observed.position, signed.marker_position().0);
    assert_eq!(observed.time_micros, Some(cap));
    assert_eq!(observed.frame_digest, Some(marker.marker.frame_digest));

    let (successor, _) = serving.fork(parent, "successor", Some(marker.mark.at.0), None).await.unwrap();
    let expected = TerminalCut { position: observed.position, time_micros: observed.time_micros };
    let stale = TerminalCut { position: expected.position + 1, ..expected };
    assert_eq!(seal_terminal(serving, parent, successor, stale, 0).await.unwrap_err().code.name, rtdb_value::error::HEAD_MOVED);
    let sealed = seal_terminal(serving, parent, successor, expected, 0).await.unwrap();
    assert!(matches!(sealed, LifecycleOutcome::TerminalSealed { database, end_position, .. } if database == parent && end_position == expected.position));
    if let Some(destination) = destination { destination.kill().await; }
    node.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fork_at_an_old_cut_inside_a_dropped_segment_carries_its_exact_seal() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    let (old, _) = node.put_recorded(parent, &[(1, "old")]).await.unwrap();
    node.put(parent, &[(2, "later")]).await.unwrap();
    node.park(parent).await.unwrap();
    let _ = node.fork(parent, "child", Some(old), None).await.unwrap();
    let sealed = node.seats().cut_seal_for(parent, Lsn(old)).await.unwrap().map(|seal| seal.bytes().unwrap());
    exact_seal(sealed, old);
    node.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sealed_parent_forks_from_retained_exact_cuts_until_its_hold_expires() {
    use rtdb_log::{restorable_floor::RestorableFloor, sealed_frame::SealedBirth};
    use rtdb_value::coord::TerminalCut;
    use {rtdb_history::fork_filter::ForkFilter, rtdb_value::error::{CUT_RETIRED, CUT_UNSEALABLE}};

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    let (older, older_time) = node.put_recorded(parent, &[(1, "older")]).await.unwrap();
    node.put_fork_docs(parent, &[(&[1, 0, b'a'], b"selected", "at cut"), (&[2, 0, b'b'], b"outside", "excluded by filter")], true).await.unwrap();
    let (position, time) = node.put_recorded(parent, &[(2, "cut marker")]).await.unwrap();
    node.put_fork_docs(parent, &[(&[1, 0, b'a'], b"selected", "after cut")], false).await.unwrap();
    let Head::Hot { segment, .. } = head(&node, parent).await else { panic!("expected a writer"); };
    node.park(parent).await.unwrap();
    assert_eq!(cell.segment_key(POOL, parent, segment).await.unwrap(), SegmentKey::Retired);

    let evidence = node.seats().cut_seal_for(parent, Lsn(position)).await.unwrap().unwrap().bytes().unwrap();
    let older_evidence = node.seats().cut_seal_for(parent, Lsn(older)).await.unwrap().unwrap().bytes().unwrap();
    let log = node.log().database(parent.0);
    let floor = RestorableFloor { position, time_micros: Some(time) };
    let parked = log.raise_restorable_floor(log.observe_head().await.unwrap(), floor, logkeeper_contract::Lsn(floor.position)).await.unwrap();
    let end = parked.value.recorded().0;
    assert!(end > position);
    let expected = TerminalCut { position: end, time_micros: node.seats().cut_time(parent, rtdb_value::coord::Version(end)).await.unwrap() };
    let (successor, _) = node.fork(parent, "successor", Some(end), None).await.unwrap();
    let _ = seal_terminal(&node, parent, successor, expected, 60).await.unwrap();
    let LifecycleReadAnswer::Terminal(TerminalReplay::Sealed { evidence: end_record, .. }) =
        node.acts().read(LifecycleRead::ReplayTerminal { db: parent }).await.unwrap()
    else { panic!("expected replayed sealed terminal") };
    let end_evidence = end_record.sealed_batch.expect("terminal seal batch").seal;
    let sealed = log.head().await.unwrap();
    assert_eq!(RestorableFloor::from_head(&sealed).unwrap(), floor);

    let filter = ForkFilter::family(rtdb_value::id::TableRef::new("app", "fork_docs"), &[1]).unwrap();
    let fork = |cut, evidence| PreparedFork {
        reservation: [3; 32],
        retry_digest: [1; 32],
        purpose: rtdb_history::lineage::ForkPurpose::Branch,
        admitted: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().admitting(rtdb_history::lineage::Audience::Closed),
        seed: rtdb_history::lineage::AudienceSeed::new([0x5c; 32]),
        custody_edep: None,
        parent,
        cut,
        evidence,
        filter: Some(filter.clone()),
        feed_key: b"retained-fork".to_vec(),
        window: None,
        expires_at: now_micros().div_euclid(1_000) + 60_000,
    };
    let prepare = |child, cut, evidence| node.acts().prepare_fork(child, fork(cut, evidence));
    let cut = TerminalCut { position, time_micros: Some(time) };
    let older_cut = TerminalCut { position: older, time_micros: Some(older_time) };
    let past_end = TerminalCut { position: end + 1, ..expected };
    let child = Db(uuid::Uuid::new_v4());
    assert_eq!(prepare(Db(uuid::Uuid::new_v4()), older_cut, older_evidence.clone()).await.unwrap_err().code.name, CUT_RETIRED);
    assert_eq!(prepare(Db(uuid::Uuid::new_v4()), past_end, end_evidence.clone()).await.unwrap_err().code.name, CUT_UNSEALABLE);
    assert_eq!(prepare(Db(uuid::Uuid::new_v4()), cut, older_evidence).await.unwrap_err().code.name, "rtdb.multi/fork-evidence");
    assert_eq!(prepare(Db(uuid::Uuid::new_v4()), TerminalCut { time_micros: Some(time + 1), ..cut }, evidence.clone())
        .await.unwrap_err().code.name, "rtdb.multi/fork-evidence");

    let desk = cell.fork_desk(&node).await.unwrap();
    let (outcome, reservation) = desk.prepare("parent", child, fork(cut, evidence.clone())).await.unwrap();
    let LifecycleOutcome::Forked { child: prepared_child, birth_bytes, .. } = outcome else { panic!("expected Forked outcome") };
    assert_eq!(prepared_child, child);
    let birth = SealedBirth::decode(&birth_bytes).unwrap();
    let header = birth.forked(&rtdb_history::frame_facts::AlignedFacts).unwrap().unwrap();
    let point = header.branch().unwrap();
    assert_eq!((point.cut.basis.database.0, header.child().0, point.cut.basis.version.0, point.time_micros()),
        (parent.0.into_bytes(), child.0.into_bytes(), position, Some(time)));
    let opening = node.storage().record_keys().open_fork_filter(&node.log().database(child.0)).await.unwrap().unwrap();
    assert_eq!(opening.filter, filter);
    assert!(opening.verifies(point.filter.unwrap()).unwrap());
    let source = rtdb_cell_records::records::ForkSource { parent, cut };
    let attached = desk.attach(child, "filtered", reservation, source, b"retained-fork").await.unwrap();
    assert!(matches!(attached, LifecycleOutcome::Created { database, .. } if database == child));
    assert_eq!(node.session(child).await.unwrap().rows("SELECT v FROM app.fork_docs").await.unwrap(), vec![vec![Some("at cut".into())]]);

    let end_child = Db(uuid::Uuid::new_v4());
    let LifecycleOutcome::Forked { child: prepared_end, birth_bytes: end_birth_bytes, .. } = node.acts().prepare_fork(end_child, PreparedFork {
        reservation: [3; 32],
        retry_digest: [1; 32],
        purpose: rtdb_history::lineage::ForkPurpose::Branch,
        admitted: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().admitting(rtdb_history::lineage::Audience::Closed),
        seed: rtdb_history::lineage::AudienceSeed::new([0x5c; 32]),
        custody_edep: None,
        parent,
        cut: expected,
        evidence: end_evidence,
        filter: None,
        feed_key: b"retained-end-fork".to_vec(),
        window: None,
        expires_at: now_micros().div_euclid(1_000) + 60_000,
    }).await.unwrap() else { panic!("expected Forked outcome") };
    assert_eq!(prepared_end, end_child);
    let end_birth = SealedBirth::decode(&end_birth_bytes).unwrap().branch(&rtdb_history::frame_facts::AlignedFacts).unwrap().unwrap();
    assert_eq!((end_birth.cut.basis.version.0, end_birth.time_micros()), (end, expected.time_micros));
    assert_eq!(log.head().await.unwrap(), sealed);

    cell.advance_witness(Duration::from_secs(120));
    assert!(prepare(Db(uuid::Uuid::new_v4()), cut, evidence).await.is_err());
    node.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_plain_drop_cannot_supply_a_reserved_fork_even_with_exact_evidence() {
    use rtdb_value::coord::TerminalCut;

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    let (position, time) = node.put_recorded(parent, &[(1, "dropped")]).await.unwrap();
    node.park(parent).await.unwrap();
    let evidence = node.seats().cut_seal_for(parent, Lsn(position)).await.unwrap().unwrap().bytes().unwrap();
    assert!(matches!(node.drop_db(parent, "parent").await.unwrap(), LifecycleOutcome::Dropped { .. }));

    let refused = node.acts().prepare_fork(Db(uuid::Uuid::new_v4()), PreparedFork {
        reservation: [3; 32],
        retry_digest: [1; 32],
        purpose: rtdb_history::lineage::ForkPurpose::Branch,
        admitted: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().admitting(rtdb_history::lineage::Audience::Closed),
        seed: rtdb_history::lineage::AudienceSeed::new([0x5c; 32]),
        parent,
        cut: TerminalCut { position, time_micros: Some(time) },
        evidence,
        filter: None,
        feed_key: b"dropped-fork".to_vec(),
        window: None,
        expires_at: now_micros().div_euclid(1_000) + 60_000,
        custody_edep: None,
    }).await;
    assert!(refused.is_err());
    node.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_suspended_parent_replays_a_prepared_fork_and_refuses_a_fresh_fork() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = cell.create("parent", &node).await.unwrap();
    let (position, time) = node.put_recorded(parent, &[(1, "inherited")]).await.unwrap();
    node.park(parent).await.unwrap();
    let evidence = node.seats().cut_seal_for(parent, Lsn(position)).await.unwrap().unwrap().bytes().unwrap();
    let fork = PreparedFork {
        reservation: [3; 32],
        retry_digest: [1; 32],
        purpose: rtdb_history::lineage::ForkPurpose::Branch,
        admitted: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().admitting(rtdb_history::lineage::Audience::Closed),
        seed: rtdb_history::lineage::AudienceSeed::new([0x5c; 32]),
        parent,
        cut: rtdb_value::coord::TerminalCut { position, time_micros: Some(time) },
        evidence,
        filter: None,
        feed_key: b"reserved-before-suspension".to_vec(),
        window: None,
        expires_at: now_micros().div_euclid(1_000) + 60_000,
        custody_edep: None,
    };
    let child = Db(uuid::Uuid::new_v4());
    let prepared = node.acts().prepare_fork(child, fork.clone()).await.unwrap();

    let session = node.session(parent).await.unwrap();
    node.put(parent, &[(2, "parent only")]).await.unwrap();
    let epoch = node.serving_scope(parent).await.unwrap().r#ref.writer_epoch;
    let id = SuspensionId { database_id: parent.0, writer_epoch: epoch, retry_key: vec![7; 16], began_by: rtdb_cell_records::standing::SuspensionParty::caller("owner") };
    assert!(matches!(node.suspend(parent, id).await.unwrap(), LifecycleOutcome::Suspended { .. }));
    drop(session);

    assert_eq!(node.acts().prepare_fork(child, fork.clone()).await.unwrap(), prepared);
    let continued = PreparedFork { purpose: rtdb_history::lineage::ForkPurpose::Continue, ..fork.clone() };
    assert_eq!(node.acts().prepare_fork(child, continued).await.unwrap_err().code, rtdb_cell_records::errors::CLAIMED_ID_TAKEN,
        "a branch is never reopened as the continuation of its parent");
    let fresh = Db(uuid::Uuid::new_v4());
    let fresh_refused = node.acts().prepare_fork(fresh, fork.clone()).await.unwrap_err();
    assert_eq!(fresh_refused.code.name, rtdb_value::error::SUSPENDED);
    let name = DatabaseName::parse("named-child").unwrap();
    let named_refused = node.acts().fork(parent, fresh, &name, position, None, fork.window, None).await.unwrap_err();
    assert_eq!(named_refused.code.name, rtdb_value::error::SUSPENDED);
    assert!(node.seats().observe(fresh).await.unwrap().is_none());

    node.kill().await;
}

/// An idle park moves the epoch of the head. The caller still names the epoch it knew, and its suspension freezes the parked head
/// without waking it.
#[tokio::test(flavor = "multi_thread")]
async fn a_parked_database_is_suspended_with_the_epoch_it_was_served_at() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let db = cell.create("idle", &node).await.unwrap();
    let (position, _) = node.put_recorded(db, &[(1, "kept")]).await.unwrap();
    let served = node.serving_scope(db).await.unwrap().r#ref.writer_epoch;
    node.park(db).await.unwrap();
    let parked = node.seats().observe(db).await.unwrap().unwrap();
    assert!(parked.writer_epoch.0 > served, "the park sealed an epoch of its own");

    let newer = SuspensionId { database_id: db.0, writer_epoch: parked.writer_epoch.0 + 1, retry_key: vec![6; 16], began_by: rtdb_cell_records::standing::SuspensionParty::caller("owner") };
    assert_eq!(node.suspend(db, newer).await.unwrap_err().code, rtdb_writer::errors::FENCED);

    let identity = SuspensionId { database_id: db.0, writer_epoch: served, retry_key: vec![7; 16], began_by: rtdb_cell_records::standing::SuspensionParty::caller("owner") };
    let suspended = node.suspend(db, identity.clone()).await.unwrap();
    let LifecycleOutcome::Suspended { cut, sealed, .. } = &suspended else { panic!("expected a suspension") };
    assert!(cut.head_position >= position);
    assert!(sealed.is_some(), "the fence has its exact seal");
    let frozen = node.seats().observe(db).await.unwrap().unwrap();
    assert_eq!((frozen.writer_epoch, &frozen.head.value), (parked.writer_epoch, &parked.head.value), "no writer was seated");
    assert_eq!(frozen.head.version.0, cut.head_version);
    assert!(frozen.head.version.0 > parked.head.version.0);
    assert!(node.session(db).await.is_err(), "nothing serves it");
    assert_eq!(node.suspend(db, identity).await.unwrap(), suspended, "a retry has the same receipt");
    node.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_family_erase_covers_idle_members_without_waking_or_resolving_them() {
    use rtdb_database::DatabaseHandle;
    use rtdb_typed::purge::ErasureState;
    use rtdb_erase_ledger::erase_ledger;
    use rtdb_typed::{submit::{EraseUnits, Mutation, PutRow, Submit, Term}, model::{ColumnDef, ColumnType, TableDef, TableName, Value}};

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = cell.create("root", &node).await.unwrap();
    let issuer = node.session(parent).await.unwrap();
    let writer = node.agent().seats().held(parent).unwrap();
    let table = TableName::new("app", "rows").unwrap();
    let put = |id: u8| Mutation::Put {
        table: table.clone(),
        row: PutRow {
            bound_debits: Default::default(),
            id: vec![id], place: b"home".to_vec(), units: [b"unit/private".to_vec()].into(),
            valid_from: None, valid_to: None, expires: None,
            columns: [("value".to_owned(), Term::Value(Value::Binary(vec![id])))].into(),
        },
    };
    async fn submit(writer: &DatabaseHandle, retry: u8, ops: Vec<Mutation>) -> rtdb_value::coord::Cut {
        let epoch = writer.adapter_writer().await.unwrap().epoch;
        writer.adapter_submit(epoch, [7; 32], Submit {
            fence_lineage: None, blinding: None,
            database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes(),
            retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual(vec![retry; 16]).unwrap(), guards: vec![], ops, alternative: None, within: None,
        }, None, DecisionVisibility::unrestricted()).await.unwrap().0.basis
    }

    submit(writer.handle(), 1, vec![Mutation::Define(TableDef {
        table: table.clone(),
        columns: vec![ColumnDef { name: "value".to_owned(), ty: ColumnType::Binary, nullable: true, backfill: None }],
        indexes: vec![], valid_mode: false.into(), expires: false,
        place_by: None,
        domain: None,
    }), put(1)]).await;
    let (parked, _) = node.fork(parent, "parked", None, None).await.unwrap();
    let (suspended, _) = node.fork(parent, "suspended", None, None).await.unwrap();
    let parked_session = node.session(parked).await.unwrap();
    let suspended_session = node.session(suspended).await.unwrap();
    for (member, row) in [(parked, 2), (suspended, 3)] {
        let member_writer = node.agent().seats().held(member).unwrap();
        submit(member_writer.handle(), 1, vec![put(row)]).await;
    }
    node.park(parked).await.unwrap();
    drop(parked_session);
    let epoch = node.serving_scope(suspended).await.unwrap().r#ref.writer_epoch;
    let suspension = SuspensionId { database_id: suspended.0, writer_epoch: epoch, retry_key: vec![9; 16], began_by: rtdb_cell_records::standing::SuspensionParty::caller("owner") };
    assert!(matches!(node.suspend(suspended, suspension).await.unwrap(), LifecycleOutcome::Suspended { .. }));
    drop(suspended_session);
    assert!(matches!(head(&node, parked).await, Head::Cold(..)));
    assert!(matches!(head(&node, suspended).await, Head::Cold(..)));

    support::pass_writes().await;
    let erased = submit(writer.handle(), 2, vec![Mutation::Erase(EraseUnits {
        units: [b"unit/private".to_vec()].into(), permit: [8; 32], hold: None,
        requested_at: None,
    })]).await;
    // The issuer's erase job claims the family window and rewrites every member's files from durable roots. It wakes no member
    // and no member resolves the erase. The receipt also waits for the log frames and the images of every member, which the
    // follow-up reviews judge later and for which a parked member is woken once.
    node.checkpoint(parent).await.unwrap();
    drop(issuer);
    let log = node.log().database(parent.0);
    let reader = node.storage().recorded_reader_at_head(log.clone(), log.head().await.unwrap()).await.unwrap();
    let reader = DatabaseHandle::open(std::sync::Arc::new(reader));
    let current = reader.applied_head().await.unwrap();
    let pending = reader.erase_status(erased, &current).await.unwrap();
    assert!(matches!(pending, ErasureState::Pending { family_masked: true, .. }));
    let time = rtdb_log::KeeperTime::new(&node.log().database(parent.0));
    Collector::over(&node.collection().erasure(node.storage()), time).run_erasures(parent.0).await.unwrap();
    assert!(matches!(head(&node, parked).await, Head::Cold(..)), "the pass woke no member");
    assert!(matches!(head(&node, suspended).await, Head::Cold(..)), "the pass woke no member");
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
    use rtdb_cell_due::due_runner::FireOutcome;
    use rtdb_database::feeds::{ChangeImages, ChangeOrder, Changes};
    use rtdb_value::coord::Cut;

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = cell.create("root", &node).await.unwrap();
    let (cut, _) = node.put_recorded(parent, &[(1, "inherited"), (2, "kept")]).await.unwrap();
    let (fork, _) = node.fork(parent, "fork", Some(cut), None).await.unwrap();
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
    use rtdb_typed::{
        model::{ColumnDef, ColumnType, TableDef, TableName, Value},
        submit::{Evidence, Mutation, PutRow, Submit, Term},
    };
    use rtdb_value::{coord::{DatabaseId, LogId}, error::{ConflictKind, Kind}};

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
    let home = rtdb_value::unit_digest::HOME_UNIT_PREFIX.to_be_bytes();
    let unit = |id| [home.as_slice(), &[id]].concat();
    let define = Mutation::Define(TableDef {
        table: table.clone(),
        columns: vec![ColumnDef { name: "value".into(), ty: ColumnType::Utf8, nullable: false, backfill: None }],
        indexes: vec![], valid_mode: false.into(), expires: false, place_by: None,
        domain: None,
    });
    let rows = [(1, "erased"), (2, "erased too"), (3, "kept")].into_iter().map(|(id, value)| Mutation::Put {
        table: table.clone(),
        row: PutRow {
            bound_debits: Default::default(), id: vec![id], place: b"home".to_vec(),
            units: [unit(id)].into(), valid_from: None, valid_to: None, expires: None,
            columns: [("value".into(), Term::Value(Value::Utf8(value.into())))].into(),
        },
    });
    let (seeded, _) = writer.adapter_submit(writer_epoch, [7; 32], Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(db_id).bytes(), retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual(vec![1; 16]).unwrap(), guards: vec![],
        ops: std::iter::once(define).chain(rows).collect(), alternative: None, within: None,
    }, None, DecisionVisibility::unrestricted()).await.unwrap();
    assert!(matches!(seeded.adapter, Some(Evidence::Applied { .. })), "the three seeded rows apply");
    let writer_epoch = node.serving_scope(db).await.unwrap().r#ref.writer_epoch;
    let identity = SuspensionId { database_id: db.0, writer_epoch, retry_key: vec![9; 16], began_by: rtdb_cell_records::standing::SuspensionParty::caller("owner") };
    let suspended = node.suspend(db, identity).await.unwrap();
    drop(hold);
    assert!(matches!(suspended, LifecycleOutcome::Suspended { .. }));
    assert!(matches!(head(&node, db).await, Head::Cold(..)), "the suspension parked the database");
    let parked = node.head_version(db).await.unwrap().1;

    let (_, hold) = node.agent().residency().wake(db_id, WakeKind::Erasure).await.unwrap();
    let hold = hold.expect("the first erase holds the transient seat");
    for (origin, wake) in [
        (AdapterOrigin::Client { proof: rtdb_crypto::ConnectionProof::Anonymous, remote: None }, Some(WakeKind::Demand)),
        (AdapterOrigin::Relay, None),
    ] {
        let Err(refusal) = node.agent().mover().adapter_writer(db_id, origin, wake).await else {
            panic!("serving ingress must refuse a seat held for erasure");
        };
        assert!(refusal.is(&Kind::Conflict(ConflictKind::Suspended)));
    }
    node.erase_through_ingress(db, unit(1)).await.expect("the first erase-only submit records");
    drop(hold);
    let first = node.head_version(db).await.unwrap().1;
    assert!(first > parked, "the first erase advanced the head");
    node.erase_through_ingress(db, unit(2)).await.expect("the second erase-only submit records behind it");
    let second = node.head_version(db).await.unwrap().1;
    assert!(second >= first, "the second erase ran on the held erase-only seat or a fresh one");
    node.kill().await;
}

/// Asks as `node` until the other pool's membership is published, which a new pool does within its first ticks.
async fn arm_from(node: &Node, asker: Db, due: rtdb_cell_due::database_dues::DatabaseDue) -> rtdb_value::error::Result<rtdb_store::register::Pool> {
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
    use rtdb_cell_due::{asked_dues::{AskedDues, AskedFollowUp, AskedWork}, database_dues::DatabaseDue, due_queue::DueKind};

    let cell = Cell::new();
    let left = cell.start_node().await.unwrap();
    let right = cell.start_node_in(OTHER_POOL).await.unwrap();
    let parent = cell.create("parent", &left).await.unwrap();
    left.put(parent, &[(1, "kept")]).await.unwrap();
    let (child, _) = left.fork(parent, "child", None, None).await.unwrap();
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
