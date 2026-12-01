//! A cell under faults while a client writes: nodes die and are replaced, deployments move, park and rebalance, a logkeeper dies.
//! Every acknowledged write must survive, and nothing never attempted may appear.

mod common;

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use common::*;
use rtdb_multi::admin;
use tokio_postgres::NoTls;

/// A small deterministic generator, so a failing run's sequence of faults can be replayed by its seed.
struct Faults(u64);
impl Faults {
    fn next(&mut self, bound: usize) -> usize { self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407); ((self.0 >> 33) as usize) % bound }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn acknowledged_writes_survive_a_cell_under_faults() {
    let seed: u64 = std::env::var("RTDB_CHAOS_SEED").ok().and_then(|seed| seed.parse().ok()).unwrap_or(7);
    let rounds: usize = std::env::var("RTDB_CHAOS_ROUNDS").ok().and_then(|rounds| rounds.parse().ok()).unwrap_or(12);
    println!("chaos seed {seed}, {rounds} rounds");
    let mut cell = Cell::start(3, None).await;
    admin::create_deployment(cell.directory.as_ref(), "shop", "acme", 3).await.unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let (stop, port) = (Arc::clone(&stop), cell.gateway.port());
        tokio::spawn(async move {
            let (mut acknowledged, mut unknown) = (BTreeSet::new(), BTreeSet::new());
            let mut client = None;
            let mut id = 0i64;
            while !stop.load(Ordering::Relaxed) {
                if client.is_none() {
                    match tokio_postgres::connect(&format!("host=127.0.0.1 port={port} user=xtdb password=cell-test dbname=shop"), NoTls).await {
                        Ok((connected, connection)) => { tokio::spawn(connection); client = Some(connected); }
                        Err(_) => { tokio::time::sleep(Duration::from_millis(50)).await; continue; }
                    }
                }
                let insert = format!("INSERT INTO orders (_id, total) VALUES ({id}, {id})");
                match client.as_ref().expect("connected").simple_query(&insert).await {
                    Ok(_) => { acknowledged.insert(id); }
                    Err(_) => { unknown.insert(id); client = None; }
                }
                id += 1;
            }
            (acknowledged, unknown, id)
        })
    };

    let mut faults = Faults(seed);
    let mut logkeeper_killed = false;
    for round in 0..rounds {
        tokio::time::sleep(Duration::from_millis(300 + faults.next(400) as u64)).await;
        let live: Vec<usize> = (0..cell.nodes.len()).filter(|&index| cell.nodes[index].is_some()).collect();
        match faults.next(5) {
            0 if live.len() > 1 => {
                let victim = live[faults.next(live.len())];
                println!("round {round}: kill node {victim}, start a replacement");
                cell.nodes[victim].take().unwrap().kill().await.unwrap();
                cell.add_node().await;
            }
            1 => {
                let target = live[faults.next(live.len())];
                println!("round {round}: move to node {target}");
                let _ = admin::move_deployment(cell.directory.as_ref(), "shop", &cell.node(target).lease.id(), &control()).await;
            }
            2 => {
                if let Some(holder) = cell.holder("shop").await {
                    println!("round {round}: park on node {holder}");
                    let _ = cell.node(holder).agent.park("shop").await;
                }
            }
            3 if !logkeeper_killed => {
                println!("round {round}: kill a logkeeper");
                cell.logkeepers.remove(faults.next(cell.logkeepers.len())).stop().await.unwrap();
                logkeeper_killed = true;
            }
            _ => {
                println!("round {round}: rebalance");
                let _ = admin::rebalance(cell.directory.as_ref(), 2, &control()).await;
            }
        }
    }
    stop.store(true, Ordering::Relaxed);
    let (acknowledged, unknown, attempted) = writer.await.unwrap();
    println!("{} acknowledged, {} unknown of {attempted}", acknowledged.len(), unknown.len());
    assert!(acknowledged.len() > 50, "the cell kept accepting writes through the faults");

    let record = cell.directory.deployment_by_name("shop").await.unwrap().unwrap();
    println!("after the faults: lifecycle {:?}, epoch {}, holder {:?}, crashes {}", record.lifecycle, record.epoch, record.holder, record.activation_crashes);
    let client = connect_eventually(&cell, "shop").await;
    let stored: BTreeSet<i64> = values(&client, "SELECT _id FROM orders").await.into_iter().map(|id| id.parse().unwrap()).collect();
    let lost: Vec<_> = acknowledged.difference(&stored).collect();
    assert!(lost.is_empty(), "acknowledged writes were lost: {lost:?}");
    let invented: Vec<_> = stored.iter().filter(|id| !acknowledged.contains(id) && !unknown.contains(id)).collect();
    assert!(invented.is_empty(), "rows appeared that were never attempted: {invented:?}");
    drop(client);
    let report = admin::audit(cell.directory.as_ref(), &cell.keys(), "shop", 4 << 20).await.unwrap();
    println!("audit: {} records, {} transactions, highest term {}", report.records, report.transactions, report.highest_term);
    assert!(report.violations.is_empty(), "the history is one chain: {:?}", report.violations);
    cell.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cold_recovery_preserves_the_checkpoint_and_tail_at_each_bitemporal_basis() {
    let seed = std::env::var("RTDB_CHAOS_SEED").ok().and_then(|value| value.parse().ok()).unwrap_or(7);
    let mut random = Faults(seed);
    let initial_year = 2030 + random.next(10);
    let base_total = 10 + random.next(90);
    let changes = [
        (initial_year, initial_year + 4, base_total),
        (initial_year + 1, initial_year + 3, base_total + 100),
        (initial_year + 2, initial_year + 4, base_total + 200),
    ];

    tokio::time::timeout(Duration::from_secs(60), async {
        let mut cell = Cell::start_durable(2).await;
        let deployment = admin::create_deployment(cell.directory.as_ref(), "shop", "acme", 3).await.unwrap();
        let original = cell.connect("shop").await;
        let mut systems = Vec::new();
        let mut flushed = None;
        for (index, (lower, upper, total)) in changes.into_iter().enumerate() {
            let insert = format!("INSERT INTO orders RECORDS {{_id: 1, total: {total}, \
                _valid_from: TIMESTAMP '{lower}-01-01Z', _valid_to: TIMESTAMP '{upper}-01-01Z'}}");
            original.simple_query(&insert).await.unwrap();
            let query = format!("SELECT DISTINCT _system_from FROM orders FOR ALL VALID_TIME WHERE total = {total}");
            let result = values(&original, &query).await;
            assert_eq!(result.len(), 1, "seed {seed}, write {index}");
            systems.push(result.into_iter().next().unwrap());
            if index == 1 {
                let holder = cell.holder("shop").await.unwrap();
                cell.node(holder).agent.flush("shop").await.unwrap();
                flushed = cell.directory.deployment(&deployment.id).await.unwrap().unwrap().checkpoint;
            }
        }

        let previous = cell.directory.deployment(&deployment.id).await.unwrap().unwrap();
        let checkpoint = flushed.as_ref().expect("the first two changes have a checkpoint");
        assert_eq!(previous.checkpoint.as_ref(), Some(checkpoint), "seed {seed}: the third write must still be in the tail");
        let holder = cell.holder("shop").await.unwrap();
        drop(original);
        cell.nodes[holder].take().unwrap().kill().await.unwrap();
        let recovery = connect_eventually(&cell, "shop").await;
        let recovered = cell.directory.deployment(&deployment.id).await.unwrap().unwrap();
        assert!(recovered.epoch > previous.epoch && recovered.holder != previous.holder, "seed {seed}");
        assert!(recovered.checkpoint.is_some_and(|current| current.boundary >= checkpoint.boundary), "seed {seed}");

        for (prefix, system) in systems.iter().enumerate() {
            for valid in initial_year - 1..=initial_year + 4 {
                let expected: Vec<_> = changes[..=prefix].iter().rev()
                    .find(|(lower, upper, _)| *lower <= valid && valid < *upper)
                    .map(|(_, _, total)| total.to_string()).into_iter().collect();
                let query = format!("SELECT total FROM orders FOR VALID_TIME AS OF TIMESTAMP '{valid}-01-01Z' \
                    FOR SYSTEM_TIME AS OF TIMESTAMP '{system}' WHERE _id = 1");
                assert_eq!(values(&recovery, &query).await, expected, "seed {seed}, as of write {prefix} and year {valid}");
            }
        }
        recovery.simple_query("INSERT INTO orders (_id, total) VALUES (2, 1)").await.unwrap();
        assert_eq!(values(&recovery, "SELECT total FROM orders WHERE _id = 2").await, ["1"]);
        drop(recovery);
        cell.stop().await;
    }).await.unwrap_or_else(|error| panic!("seed {seed} did not finish cold recovery: {error}"));
}
