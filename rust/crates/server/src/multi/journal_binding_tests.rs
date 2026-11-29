//! Multi on a writer-driven development cluster, reached through the journal
//! binding that `logkeeper dev` writes.

use std::{fs, time::Duration};

use bytes::Bytes;
use legacy_journal::{Epoch, JournalError, Lsn, StreamId};
use rtdb_tx::transact::{Op, Outcome, Transact};
use serde_json::json;
use stream_logkeeper::stream::testing::{Cluster, Options};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::*;
use crate::config::JournalFile;

const PRINCIPAL: &str = "urn:logkeeper:client:rtdb-dev";

/// A development cluster: three keepers and one spare over loopback TLS.
async fn development_cluster() -> Cluster {
    Cluster::start(Options::new([PRINCIPAL]).spares(1)).await.unwrap()
}

/// The binding file `logkeeper dev` leaves next to the cluster's anchor and
/// client credentials.
fn binding(cluster: &Cluster) -> JournalFile {
    let credentials = cluster.credentials(PRINCIPAL).unwrap();
    let file = cluster.directory().join("journal.json");
    fs::write(&file, json!({
        "url": cluster.url(),
        "anchor": cluster.anchor_file(),
        "tls_dir": cluster.credentials_dir(PRINCIPAL),
    }).to_string()).unwrap();
    let binding = JournalFile::read(&file).unwrap();
    assert_eq!(binding.credentials().certificate, credentials.certificate);
    assert_eq!(binding.credentials().private_key, credentials.private_key);
    assert_eq!(binding.credentials().ca, credentials.ca);
    binding
}

fn on_a_large_stack(scenario: impl std::future::Future<Output = ()> + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(rtdb_node::WORKER_STACK_BYTES)
        .spawn(move || {
            tokio::runtime::Builder::new_multi_thread()
                .thread_stack_size(rtdb_node::WORKER_STACK_BYTES)
                .enable_all()
                .build()
                .unwrap()
                .block_on(scenario);
        })
        .unwrap()
        .join()
        .unwrap();
}

#[test]
fn multi_dev_serves_and_reopens_on_a_cluster_with_a_spare() {
    on_a_large_stack(development_writer());
}

/// Runs the development Multi runtime on the cluster, then reopens it after
/// every keeper restarts. The spare is a roster member the binding's URL also
/// lists, so the journal may place a stream on it.
async fn development_writer() {
    let mut cluster = development_cluster().await;
    assert_eq!((cluster.keepers().len(), cluster.spares().len()), (4, 1));
    let binding = binding(&cluster);

    let data = tempfile::tempdir().unwrap();
    let limit = 256 << 20;
    let incarnation = Uuid::from_u128(1);
    let group = [23; 16];
    for reopen in [false, true] {
        let mut config = NodeConfiguration::from_yaml_with_environment("", &|_| None, false).unwrap();
        config.flight_sql = None;
        let memory = MemoryBudget::new(config.node_options(limit).unwrap().execution_memory_bytes);
        let journal = DevelopmentStreamJournal::bound(binding.clone());
        let runtime = MultiRuntime::development_with_incarnation(
            data.path(), &mut config, memory.clone(), Some(incarnation), Some(journal),
        ).await.unwrap();
        let (handle, driver) = crate::ServerDriver::open_with_multi(config, limit, memory, &runtime).await.unwrap();
        let server = tokio::spawn(driver.run());
        let stop = CancellationToken::new();
        let epoch = tokio::select! {
            result = runtime.await_development_writer(handle.node(), incarnation) => result.unwrap(),
            result = runtime.drive(handle.node(), &stop) => panic!("Multi stopped before readiness: {result:?}"),
        };
        assert!(epoch > 0);
        let attachment = handle.node().catalog().database(DEVELOPMENT_DATABASE).unwrap();
        let driver = attachment.serving_driver().unwrap();
        if !reopen {
            let receipt = driver.transact(Transact {
                custody_request_digest: None,
                request_memory: None,
                key: vec![29; 16],
                require: vec![rtdb_tx::transact::ROW_CUSTODY.into()],
                window: Default::default(),
                guards: vec![],
                requires: vec![],
                otherwise: vec![],
                ops: vec![Op::CreateCustodyGroup { group }],
            }, &stop).await.unwrap();
            assert_eq!(receipt.outcome, Outcome::Then);
        }
        // The group written before the restart is live after it.
        assert!(driver.current_custody(&stop).await.unwrap().custody_group_live(group).unwrap());
        drop(attachment);
        handle.shutdown();
        server.await.unwrap().unwrap();
        drop(handle);
        runtime.close().await;
        if !reopen {
            for keeper in cluster.keepers() {
                cluster.stop(keeper).await.unwrap();
            }
            for keeper in cluster.keepers() {
                cluster.restart(keeper).await.unwrap();
            }
        }
    }
    cluster.shutdown().await.unwrap();
}

/// A writer keeps its stream when a keeper is lost and the repairer
/// reconfigures the stream onto the spare: it sees `Fenced` once, takes the
/// stream over again and finds every record it committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "starts a TLS cluster of four keepers and repairs it"]
async fn the_writer_follows_a_repaired_stream() {
    let mut cluster = development_cluster().await;
    let backend = connect_bound(&binding(&cluster)).await.unwrap();
    let journal = backend.journal;
    let stream = StreamId(7);
    let first = Epoch(1);
    journal.create(stream).await.unwrap();
    assert_eq!(journal.seal(stream, first).await, Ok(Lsn(0)));
    let record = |text: &'static str| Bytes::from_static(text.as_bytes());
    assert_eq!(journal.append(stream, first, Lsn(1), record("before")).await, Ok(Lsn(1)));

    let lost = cluster.keepers()[0];
    cluster.lose(&[lost]).await.unwrap();
    // Two of three members still commit.
    assert_eq!(journal.append(stream, first, Lsn(2), record("degraded")).await, Ok(Lsn(2)));
    let report = cluster.repair_now(lost).await.unwrap();
    assert_eq!(report.listed, 2, "the journal stream and the writer's stream name the lost keeper: {report:?}");

    // The repairer sealed the stream at epoch 2 on the new ensemble: the old
    // epoch no longer appends, and the writer takes the stream over above it.
    let late = journal.append(stream, first, Lsn(3), record("late")).await;
    assert!(matches!(late, Err(JournalError::Fenced { .. } | JournalError::Unavailable)), "{late:?}");
    let second = Epoch(3);
    assert_eq!(journal.seal(stream, second).await, Ok(Lsn(2)));
    assert_eq!(journal.append(stream, second, Lsn(3), record("after")).await, Ok(Lsn(3)));

    let page = tokio::time::timeout(Duration::from_secs(10), journal.read(stream, Lsn(1), 8, Duration::ZERO))
        .await.unwrap().unwrap();
    let payloads: Vec<&[u8]> = page.records.iter().map(|(_, record)| record.as_ref()).collect();
    assert_eq!(payloads, [b"before".as_slice(), b"degraded", b"after"]);
    cluster.shutdown().await.unwrap();
}
