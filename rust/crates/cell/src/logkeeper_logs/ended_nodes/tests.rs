//! The whole job over real registers, keepers and keys, all in memory.

use std::sync::atomic::Ordering;

use bytes::Bytes;
use logkeeper_contract::{LossEvidence, Lsn};
use rtdb_log::{RootBasis, succession::Successor, terminal::LogEnding};
use rtdb_log::served::ServedClaim;
use crate::PoolLogs as _;
use rtdb_cell_membership::membership::PoolView;
use rtdb_cell_records::records::{MemberRecord, MemberRole};
use logkeeper_contract::RetirementInventory as _;
use rtdb_log::lost_end::{LostSegment, Survivor};
use rtdb_store::register::RegisterStore;

use super::*;
use crate::logkeeper_logs::tests::{LIMITS, Moved, node_of, two_nodes, wake_as};

const DB: Uuid = Uuid::from_u128(7);
/// Both logs can need another key pass and a separate keeper release.
const PASSES: usize = 12;

async fn key_home(keepers: &logkeeper_testkit::MemoryKeepers) -> logkeeper_segment_keys::SegmentKeyHome {
    let serving = Arc::new(rtdb_keys::register_media::RegisterMedia::memory("serving"));
    let recovery = Arc::new(rtdb_keys::register_media::RegisterMedia::memory("recovery"));
    keepers.read_keys(rtdb_log::memory::key_copies(serving.clone(), recovery.clone()));
    logkeeper_segment_keys::SegmentKeyHome::open(
        logkeeper_testkit::TEST_SCOPE, Arc::new(logkeeper_segment_keys::ProtoBucket(serving)), Arc::new(logkeeper_segment_keys::ProtoBucket(recovery)), keyhome::ReplicaPolicy::DeferredFollow, keyhome::KeyRuntime::host(),
    ).await.unwrap()
}

async fn release_pass(job: &EndedNodes) -> usize {
    let releases = crate::keeper_releases::KeeperReleases::new(
        job.cell.clone(), job.pool.clone(), job.own_log.clone(), job.store.clone(), job.records.clone(),
    );
    releases.pass(None).await.unwrap().visited
}

fn units() -> Arc<UnitStore> {
    use rtdb_unit_store::unit_store::PlaintextTier;

    let (opened, _) = rtdb_blob::memory::MemoryBlobStore::new("ended-nodes")
        .open_with_retirement(&rtdb_blob::StorageRoot::root()).unwrap();
    let (store, _) = UnitStore::open_provider(opened, rtdb_keys::memory::boot_clock_keyrings(), PlaintextTier::Off).unwrap();
    Arc::new(store)
}

/// A pool whose only live member is `node`.
fn pool_of(node: &NodeId, pool: &Pool, now: i64) -> Arc<Membership> {
    let until = now + 3_600_000;
    let member = MemberRecord {
        node: node.clone(), instance: Uuid::from_u128(1), revision: None, zone: "z0".into(),
        role: MemberRole::Node {
            writer_key: [1; 32], addr: "[::1]:9001".into(), client: None, serves_cache: false, cache: None,
            schemas: Default::default(), draining: false,
        },
        expires_at_millis: until, utilization: 0.0, writer_append_capacity: None, placement_load: None, evidence: None,
    };
    let membership = Arc::new(Membership::default());
    membership.install_fixture(pool, None, PoolView::published(pool, 1, now, until, vec![member]));
    membership
}

/// A node served a position of a segment that was still written, and ended. Its log waits while the segment is open. The
/// segment is then declared lost below that position, and the node that settles the log tells it. That process ends before
/// it ended the log, so the next one tells it again, ends both logs, lets their keepers and keys go, and deletes the row.
#[tokio::test]
async fn a_loss_after_a_node_ended_is_told_before_its_logs_and_its_row_go() {
    let keepers = logkeeper_testkit::MemoryKeepers::new(6, 3, LIMITS.quiet_ms())
        .in_cluster(logkeeper_contract::ClusterId::new("cell").unwrap()).unwrap();
    let (home, records) = (key_home(&keepers).await, ControlRecords::on(RegisterStore::in_memory()));
    let [gone, stays] = two_nodes(&keepers, &home, &records).await;
    let (pool, node) = (Pool::new("pool"), node_of(&gone));

    let written = gone.of(&pool).await.unwrap().database(DB);
    let born = written.create(Bytes::from_static(b"empty")).await.unwrap();
    let (hot, writer) = wake_as(&written, born.version).await;
    drop(writer);
    let lost = hot.value.segment().unwrap().genesis;
    let served = Arc::clone(gone.own_claims().unwrap());
    served.serve(DB, lost.id(), lost.base, ServedClaim { position: Lsn(1) }).await.unwrap();
    gone.keeper_probe().unwrap().ask().await.unwrap();
    drop((served, written, gone));

    let wall = rtdb_effects::system::wall();
    let clock = Arc::new(Moved::new());
    let job = EndedNodes {
        logs: Arc::clone(&stays), own_log: stays.of(&pool).await.unwrap(), store: units(), records: records.clone(),
        membership: pool_of(&node_of(&stays), &pool, rtdb_cell_records::timing::wall_millis(wall.as_ref())),
        cell: Cell::new("cell"), pool: pool.clone(), node: node_of(&stays), wall, clock: clock.clone(),
    };
    let logs = stays.ended_node_logs(&node).unwrap();
    let databases = [NodeLog::Served, NodeLog::Probe].map(|log| logs.database(log).db);
    // The entire first raw page is already retired. The live key beyond
    // it must still be found, then a second traversal must finish cleanly.
    for id in 0..rtdb_log::MAX_KEY_DISCOVERY_PAGE {
        let dead = logkeeper_testkit::dead_key(&rtdb_log::log_address::log_ref(logs.database(NodeLog::Served)), logkeeper_contract::SegmentId(id as u128));
        home.retire_segment(&dead).await.unwrap();
    }

    let mut seen = BTreeMap::new();
    job.pass(&mut seen).await.unwrap();
    assert!(seen[node.as_str()].logs.is_none(), "a node that was just missed can come back");
    clock.seconds.fetch_add(GONE_AFTER.as_secs(), Ordering::Relaxed);
    job.pass(&mut seen).await.unwrap();
    assert!(clock.timers.load(Ordering::Relaxed) > 0, "ended-node steps use the injected clock");
    let ended = &seen[node.as_str()];
    assert!(ended.logs.is_some() && ended.stuck.is_none(), "the segment is still written, so the job waits");
    assert_eq!(logs.standing(NodeLog::Served).await.unwrap(), Standing::Open);

    // Two of the segment's three keepers are gone, and nothing was checkpointed.
    let silent: Vec<_> = lost.members[..2].iter().map(|member| member.keeper).collect();
    for keeper in &silent { keepers.stop(*keeper); }
    tokio::time::sleep(LIMITS.quiet() * 2).await;
    let order = serde_json::json!({
        "predecessor": hot.version.0, "segment": LostSegment::of(&lost), "survivor": Survivor::of(&RootBasis::Empty).unwrap(),
        "start_version": 0,
    });
    job.own_log.database(DB).seal_terminal_at(hot.version, LogEnding::Lost {
        evidence: LossEvidence { keepers: silent.clone(), statement: Bytes::from_static(b"terminated") },
        durable: None,
        successor: Some(Successor { pool: job.own_log.scope.pool.clone(), db: Uuid::from_u128(8) }),
    }, Lsn(0), Bytes::from(serde_json::to_vec(&order).unwrap())).await.unwrap();
    for keeper in silent { keepers.restart(keeper); }

    let (first, claims) = seen[node.as_str()].logs.as_ref().unwrap();
    assert!(claims.raised().is_empty());
    assert_eq!(first.settle(claims, &job.own_log).await.unwrap(), Claims::Settled);
    let told = claims.raised();
    assert_eq!(told.iter().map(|incident| (incident.segment, incident.claim.position)).collect::<Vec<_>>(), [(lost.id(), Lsn(1))]);

    // The process ends here. The next one has to wait again, and finds the incident in the log.
    let mut seen = BTreeMap::new();
    job.pass(&mut seen).await.unwrap();
    assert_eq!(records.served_log_nodes(&pool).await.unwrap(), std::slice::from_ref(&node));
    let again = logs.claims();
    again.open().await.unwrap();
    assert_eq!(again.raised(), told);
    drop(again);
    clock.seconds.fetch_add(GONE_AFTER.as_secs(), Ordering::Relaxed);
    let mut owed = 0;
    for _ in 0..PASSES {
        job.pass(&mut seen).await.unwrap();
        if seen.is_empty() { break; }
        owed += release_pass(&job).await;
    }

    assert!(owed >= 2, "the release worker saw both logs before the node was forgotten");
    assert!(records.served_log_nodes(&pool).await.unwrap().is_empty(), "the row went last");
    let ledger = CollectionRecords::new(job.store.as_ref());
    let keys = home.inventory(&rtdb_log::log_address::scope_id(&job.own_log.scope.pool.domain)).unwrap();
    for (log, db) in [NodeLog::Served, NodeLog::Probe].into_iter().zip(databases) {
        assert_eq!(logs.standing(log).await.unwrap(), Standing::Ended);
        let database = Uuid::from_u128(db.0);
        assert!(!ledger.owes_keeper_releases(database).await.unwrap());
        assert!(ledger.key_sweep_cursor(database).await.unwrap().is_none());
        let journal = rtdb_unit_store::collection_kind::CollectionKind::KeeperJournal.of(database).unwrap().into_key();
        assert!(job.store.list(Some(&journal)).await.unwrap().is_empty());
        let mut after = None;
        loop {
            let page = keys.unretired_page(db, after, 16).await.unwrap();
            assert!(page.segments.is_empty(), "no key of {log:?} is left");
            let Some(next) = page.next_after else { break };
            after = Some(next);
        }
    }
}

/// Nobody can say what became of the claim, so the log stays until an operator gives it up.
#[tokio::test]
async fn a_claim_that_nobody_can_judge_keeps_the_row_until_an_operator_gives_it_up() {
    let keepers = logkeeper_testkit::MemoryKeepers::new(6, 3, LIMITS.quiet_ms());
    let (home, records) = (key_home(&keepers).await, ControlRecords::on(RegisterStore::in_memory()));
    let [gone, stays] = two_nodes(&keepers, &home, &records).await;
    let (cell, pool, node) = (Cell::new("cell"), Pool::new("pool"), node_of(&gone));
    let served = Arc::clone(gone.own_claims().unwrap());
    served.serve(DB, logkeeper_contract::SegmentId(5), Lsn(1), ServedClaim { position: Lsn(1) }).await.unwrap();
    drop((served, gone));

    let wall = rtdb_effects::system::wall();
    let now = rtdb_cell_records::timing::wall_millis(wall.as_ref());
    let clock = Arc::new(Moved::new());
    let job = EndedNodes {
        logs: Arc::clone(&stays), own_log: stays.of(&pool).await.unwrap(), store: units(), records: records.clone(),
        membership: pool_of(&node_of(&stays), &pool, now), cell: cell.clone(), pool: pool.clone(), node: node_of(&stays),
        wall, clock: clock.clone(),
    };
    let mut seen = BTreeMap::new();
    for (after, told) in [(0, false), (GONE_AFTER.as_secs(), false), (TOLD_AFTER.as_secs(), true)] {
        clock.seconds.fetch_add(after, Ordering::Relaxed);
        job.pass(&mut seen).await.unwrap();
        assert_eq!(seen[node.as_str()].told, told);
    }
    assert_eq!(records.served_log_nodes(&pool).await.unwrap(), std::slice::from_ref(&node));

    records.give_up_node_logs(&cell, &pool, &node, "one claim of a database that never was", now).await.unwrap();
    for _ in 0..PASSES {
        job.pass(&mut seen).await.unwrap();
        if seen.is_empty() { break; }
        release_pass(&job).await;
    }
    assert!(records.served_log_nodes(&pool).await.unwrap().is_empty());
    let logs = stays.ended_node_logs(&node).unwrap();
    assert_eq!(logs.standing(NodeLog::Served).await.unwrap(), Standing::Ended);
    assert_eq!(logs.standing(NodeLog::Probe).await.unwrap(), Standing::Spent, "the probe log was never born");
}

#[test]
fn a_permanent_refusal_stops_even_a_given_up_plan() {
    use rtdb_effects::plan::Next;
    let Next::Ask(_, look) = begin(true) else { panic!("no initial lookup") };
    let Next::Ask(Act::Settle, settle) = look.on(Told::Open) else { panic!("no settlement") };
    assert!(matches!(settle.on(Told::Blocked), Next::Done(Err(Stays::Blocked))));
}

#[tokio::test]
async fn a_refused_node_retains_its_row_and_waits_for_a_new_decision_or_turn() {
    let keepers = logkeeper_testkit::MemoryKeepers::new(6, 3, LIMITS.quiet_ms());
    let (home, records) = (key_home(&keepers).await, ControlRecords::on(RegisterStore::in_memory()));
    let [_other, stays] = two_nodes(&keepers, &home, &records).await;
    let (cell, pool, node) = (Cell::new("cell"), Pool::new("pool"), NodeId::new("invalid"));
    records.record_served_log(&pool, &node).await.unwrap();
    let wall = rtdb_effects::system::wall();
    let now = rtdb_cell_records::timing::wall_millis(wall.as_ref());
    let clock = Arc::new(Moved::new());
    let job = EndedNodes {
        logs: Arc::clone(&stays), own_log: stays.of(&pool).await.unwrap(), store: units(), records: records.clone(),
        membership: pool_of(&node_of(&stays), &pool, now), cell: cell.clone(), pool: pool.clone(), node: node_of(&stays),
        wall, clock: clock.clone(),
    };
    let mut ended = Ended { since: HeldSince::now(clock.as_ref()), logs: None, stuck: None, told: false, blocked: None };
    assert!(!job.settled(&node, &mut ended, 1).await);
    assert!(matches!(ended.blocked, Some(Assignment { turn: 1, given_up: Some(false) })));
    assert!(ended.stuck.is_none());
    records.give_up_node_logs(&cell, &pool, &node, "unknown node", now).await.unwrap();
    assert!(!job.settled(&node, &mut ended, 1).await);
    assert!(matches!(ended.blocked, Some(Assignment { turn: 1, given_up: Some(true) })));
    assert!(!job.settled(&node, &mut ended, 2).await);
    assert!(matches!(ended.blocked, Some(Assignment { turn: 2, given_up: Some(true) })));
    assert!(records.served_log_nodes(&pool).await.unwrap().contains(&node));
}
