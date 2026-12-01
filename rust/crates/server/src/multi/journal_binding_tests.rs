//! Multi on a writer-driven development cluster, reached through the journal
//! binding that `logkeeper dev` writes.

use std::{fs, path::PathBuf, time::Duration};

use bytes::Bytes;
use rtdb_stream_journal::{Epoch, JournalError, Lsn, StreamId};
use rtdb_tx::transact::{Op, Outcome, Transact};
use serde_json::json;
use rtdb_stream_journal::testing::{Cluster, Options};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::*;
use crate::config::{JournalFile, JournalSite};
use rtdb_stream_journal::Journal as _;

const PRINCIPAL: &str = "urn:logkeeper:client:rtdb-dev";

/// A development cluster: three keepers and one spare over loopback TLS.
async fn development_cluster() -> Cluster {
    Cluster::start(Options::new([PRINCIPAL]).spares(1).timed()).await.unwrap()
}

/// The binding file `logkeeper dev` leaves next to the cluster's anchor and
/// client credentials, without a root stream.
fn unrooted(cluster: &Cluster) -> PathBuf {
    cluster.credentials(PRINCIPAL).unwrap();
    let file = cluster.directory().join("journal.json");
    fs::write(&file, json!({
        "url": cluster.url(),
        "anchor": cluster.anchor_file(),
        "tls_dir": cluster.credentials_dir(PRINCIPAL),
        "stream_quota_bytes": 1 << 20,
    }).to_string()).unwrap();
    file
}

/// The same file after `rtdb multi-journal init`.
async fn binding(cluster: &Cluster) -> JournalFile {
    let credentials = cluster.credentials(PRINCIPAL).unwrap();
    let file = unrooted(cluster);
    root_stream::initialize(&file).await.unwrap();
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

/// `multi-journal init` records the root before it creates the stream, refuses
/// a file that is not a binding, and run again finishes or confirms the same
/// root.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn init_records_the_root_and_is_idempotent() {
    let mut cluster = development_cluster().await;
    let file = unrooted(&cluster);
    let unrooted_error = JournalFile::read(&file).unwrap_err();
    assert!(unrooted_error.message.as_deref().is_some_and(|message| message.contains("multi-journal init")), "{unrooted_error:?}");
    let root = root_stream::initialize(&file).await.unwrap();
    let recorded = JournalFile::read(&file).unwrap();
    assert_eq!((recorded.root, recorded.root_genesis.stream_id()), (root, root));
    // The root exists, empty, and a second init confirms the one recorded.
    let (journal, _root) = root_stream::connect_binding(&recorded).await.unwrap();
    assert_eq!(journal.head(root).await, Ok(rtdb_stream_journal::Lsn(0)));
    assert_eq!(journal.stream_quota_bytes(), 1 << 20);
    assert_eq!(root_stream::initialize(&file).await.unwrap(), root);
    // A crash after the file was written but before `create` is the same state
    // as a deployment whose root was never created: the next open creates it.
    let other = cluster.directory().join("other.json");
    fs::copy(&file, &other).unwrap();
    let recorded_only = JournalSite::read(&other).unwrap();
    let genesis = journal.genesis().await.unwrap();
    recorded_only.record_root(&other, genesis.stream_id(), &genesis).unwrap();
    let unfinished = JournalFile::read(&other).unwrap();
    assert!(root_stream::connect_reader_binding(&unfinished).await.is_err());
    assert_eq!(journal.head(genesis.stream_id()).await, Err(rtdb_stream_journal::JournalError::NotFound));
    assert_eq!(root_stream::initialize(&other).await.unwrap(), genesis.stream_id());
    assert_eq!(journal.head(genesis.stream_id()).await, Ok(rtdb_stream_journal::Lsn(0)));
    cluster.shutdown().await.unwrap();
}

/// Runs the development Multi runtime on the cluster, then reopens it after
/// every keeper restarts. The spare is a roster member the binding's URL also
/// lists, so the journal may place a stream on it.
async fn development_writer() {
    let mut cluster = development_cluster().await;
    assert_eq!((cluster.keepers().len(), cluster.spares().len()), (4, 1));
    let application_journal = binding(&cluster).await;

    let data = tempfile::tempdir().unwrap();
    let limit = 256 << 20;
    let incarnation = Uuid::from_u128(1);
    let group = [23; 16];
    for reopen in [false, true] {
        let mut config = NodeConfiguration::from_yaml_with_environment("", &|_| None, false).unwrap();
        config.flight_sql = None;
        let memory = MemoryBudget::new(config.node_options(limit).unwrap().execution_memory_bytes);
        let runtime = MultiRuntime::development_with_journal(
            data.path(), &mut config, memory.clone(), Some(incarnation), application_journal.clone(),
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
    let replacement = binding(&cluster).await;
    assert_ne!(replacement.root, application_journal.root);
    let mut config = NodeConfiguration::from_yaml_with_environment("", &|_| None, false).unwrap();
    let memory = MemoryBudget::new(config.node_options(limit).unwrap().execution_memory_bytes);
    let result = MultiRuntime::development_with_journal(
        data.path(), &mut config, memory, Some(incarnation), replacement,
    ).await;
    let error = result.err().expect("local writer state is held to its original root");
    assert!(error.message.as_deref().is_some_and(|message| message.contains("another journal root")), "{error:?}");

    cluster.shutdown().await.unwrap();
}

/// A keeper is lost and its streams move to a spare. Who moves a stream is a
/// race, and the writer must follow either winner.
///
/// - The repairer seals the stream above the writer's epoch and moves it. The
///   writer's next append is refused (`Fenced` or `Unavailable`), and it takes
///   the stream over above the repairer's epoch.
/// - The live writer notices the loss itself and reconfigures the lost keeper
///   under its own epoch, with no fence (Logkeeper P6). There is then nothing for
///   a repair to fence: the writer is still the legitimate writer, and its append
///   commits.
///
/// Either way a refused append committed nothing, a takeover finds exactly what
/// committed, and every record is read back once, in order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "starts a TLS cluster of five keepers and loses two of them"]
async fn the_writer_follows_a_repaired_stream() {
    let mut cluster = Cluster::start(Options::new([PRINCIPAL]).spares(2)).await.unwrap();
    let backend = connect_bound(&binding(&cluster).await).await.unwrap();
    let stream = backend.streams.bind(Uuid::from_u128(7)).await.unwrap();
    let journal = backend.journal;
    let first = Epoch(1);
    assert_eq!(journal.seal(stream, first).await, Ok(Lsn(0)));
    let record = |text: &'static str| Bytes::from_static(text.as_bytes());
    assert_eq!(journal.append(stream, first, Lsn(1), vec![record("before")]).await, Ok(Lsn(1)));

    let (lost, member) = (cluster.keepers()[0], cluster.keepers()[1]);
    cluster.lose(&[lost]).await.unwrap();
    cluster.repair_now(lost).await.unwrap();
    let late = journal.append(stream, first, Lsn(2), vec![record("late")]).await;
    assert!(matches!(late, Ok(Lsn(2)) | Err(JournalError::Fenced { .. } | JournalError::Unavailable)), "{late:?}");
    // Taking the stream over finds what committed: a definite refusal committed
    // nothing, and a commit that was acknowledged is there.
    let second = Epoch(3);
    let committed = journal.seal(stream, second).await.unwrap();
    assert!(committed == Lsn(2) || committed == Lsn(1), "{committed:?}");
    if late.is_ok() {
        assert_eq!(committed, Lsn(2), "an acknowledged append is never lost");
    }
    if matches!(late, Err(JournalError::Fenced { .. })) {
        assert_eq!(committed, Lsn(1), "a definite refusal committed nothing");
    }
    let mut expected = vec![b"before".as_slice()];
    if committed == Lsn(2) {
        expected.push(b"late");
    }
    let mut at = committed.0;
    for text in ["after", "degraded", "live"] {
        // Losing a member of the moved stream under the live writer is no fence.
        if text == "degraded" {
            cluster.lose(&[member]).await.unwrap();
        }
        at += 1;
        assert_eq!(journal.append(stream, second, Lsn(at), vec![record(text)]).await, Ok(Lsn(at)));
        expected.push(text.as_bytes());
    }

    let page = tokio::time::timeout(Duration::from_secs(10), journal.read(stream, Lsn(1), 8, Duration::ZERO))
        .await.unwrap().unwrap();
    let payloads: Vec<&[u8]> = page.records.iter().map(|(_, record)| record.as_ref()).collect();
    assert_eq!(payloads, expected);
    cluster.shutdown().await.unwrap();
}
