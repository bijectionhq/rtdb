use journal_contract::conformance;
use stream_logkeeper::stream::testing::{Call, Cluster, Fault, FaultJournal, Options};

use super::*;

mod history;

const EPOCH: Epoch = Epoch(1);
const WRITER: &str = "urn:logkeeper:client:writer";
const SUCCESSOR: &str = "urn:logkeeper:client:successor";

async fn cluster() -> Cluster {
    Cluster::in_memory(Options::new([WRITER, SUCCESSOR]))
        .await
        .unwrap()
}

fn journal(cluster: &Cluster, principal: &str) -> StreamJournal {
    let anchor = JournalTrustAnchor(cluster.anchor().clone());
    StreamJournal {
        root: anchor.0.stream(),
        anchor,
        writer: cluster.journal(principal).unwrap(),
    }
}

#[tokio::test]
async fn stream_journal_conforms_to_the_contract() {
    let cluster = Cluster::in_memory(Options::conformance()).await.unwrap();
    conformance::run(
        |identity| Arc::new(journal(&cluster, identity.as_str())) as Arc<dyn Journal>,
        |nonce| cluster.genesis(nonce),
    )
    .await;
}

fn records() -> Vec<Bytes> {
    vec![Bytes::from_static(b"first"), Bytes::from_static(b"second")]
}

fn positioned(records: Vec<Bytes>) -> Vec<(Lsn, Bytes)> {
    records
        .into_iter()
        .enumerate()
        .map(|(offset, record)| (Lsn(offset as u64 + 1), record))
        .collect()
}

async fn assert_committed_batch(journal: &dyn Journal, stream: StreamId) {
    let page = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let page = journal
                .read(stream, Lsn(1), 2, Duration::ZERO)
                .await
                .unwrap();
            if page.head >= Lsn(2) {
                break page;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("no keeper returned the committed batch");
    assert_eq!(page.head, Lsn(2));
    assert_eq!(page.records, positioned(records()));
}

#[tokio::test]
async fn stream_journal_appends_a_batch_in_order() {
    let cluster = cluster().await;
    let writer = journal(&cluster, WRITER);
    let stream = writer.create(cluster.genesis(1)).await.unwrap();
    assert_eq!(writer.seal(stream, EPOCH).await, Ok(Lsn(0)));
    assert_eq!(
        writer.append(stream, EPOCH, Lsn(1), records()).await,
        Ok(Lsn(2))
    );
    assert_committed_batch(&writer, stream).await;
}

/// P0 shim: removed by R1, with `StreamJournal::legacy`.
#[tokio::test]
async fn the_legacy_adapter_names_streams_and_appends_groups() {
    use legacy_journal::Journal as _;

    let cluster = cluster().await;
    let writer = journal(&cluster, WRITER).legacy();
    let successor = journal(&cluster, SUCCESSOR).legacy();
    let name = StreamId(100);
    writer.create(name).await.unwrap();
    // Every process maps one name to one stream.
    assert_eq!(writer.stream(name), successor.stream(name));
    successor.create(name).await.unwrap();
    assert_eq!(writer.seal(name, EPOCH).await, Ok(Lsn(0)));
    assert_eq!(
        writer
            .append_batch(name, EPOCH, positioned(records()))
            .await,
        Ok(Lsn(2))
    );
    assert_committed_batch(&journal(&cluster, SUCCESSOR), writer.stream(name)).await;
    assert_eq!(
        successor
            .read(name, Lsn(1), 2, Duration::ZERO)
            .await
            .unwrap()
            .records,
        positioned(records())
    );
    // Stream keepers have no operator recovery to acknowledge.
    assert_eq!(
        writer.acknowledge_recovery(name).await,
        Err(legacy_journal::JournalError::Unavailable)
    );
}

#[tokio::test]
async fn stream_journal_completes_a_batch_after_a_lost_reply() {
    let cluster = cluster().await;
    let writer = FaultJournal::new(Arc::new(journal(&cluster, WRITER)));
    let successor = journal(&cluster, SUCCESSOR);
    let stream = writer.create(cluster.genesis(2)).await.unwrap();
    assert_eq!(writer.seal(stream, EPOCH).await, Ok(Lsn(0)));
    writer.inject(Call::Append, Fault::DropReply);
    assert_eq!(
        writer.append(stream, EPOCH, Lsn(1), records()).await,
        Err(JournalError::Unavailable)
    );
    // The identical retry completes the batch whatever prefix committed.
    assert_eq!(
        writer.append(stream, EPOCH, Lsn(1), records()).await,
        Ok(Lsn(2))
    );
    assert_committed_batch(&successor, stream).await;
    let next = Bytes::from_static(b"third");
    assert_eq!(
        writer
            .append(stream, EPOCH, Lsn(3), vec![next.clone()])
            .await,
        Ok(Lsn(3))
    );
    assert_eq!(successor.seal(stream, Epoch(2)).await, Ok(Lsn(3)));
    let mut expected = positioned(records());
    expected.push((Lsn(3), next));
    assert_eq!(
        successor
            .read(stream, Lsn(1), 3, Duration::ZERO)
            .await
            .unwrap()
            .records,
        expected
    );
}

const CONSENSUS_PRINCIPALS: [&str; 3] = [
    "urn:logkeeper:client:1",
    "urn:logkeeper:client:2",
    "urn:logkeeper:client:3",
];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn consensus_journal_conforms_through_the_rtdb_adapter() {
    use stream_logkeeper::stream::consensus::testing::LocalCluster;

    let mut cluster = LocalCluster::start(&CONSENSUS_PRINCIPALS).await.unwrap();
    let config = cluster.journal_config(
        conformance::LIMITS.stream_quota_bytes,
        conformance::LIMITS.max_record_bytes,
    );
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("journal.json");
    std::fs::write(
        &path,
        serde_json::to_vec(&serde_json::json!({
            "keepers": config.keepers,
            "catalog": config.catalog,
            "voters": config.voters,
            "quota_bytes": config.quota_bytes,
            "max_record_bytes": config.max_record_bytes,
        }))
        .unwrap(),
    )
    .unwrap();
    let url = format!("{CONSENSUS_SCHEME}{}", path.display());
    let journals = CONSENSUS_PRINCIPALS.map(|principal| {
        connect_consensus(&url, &cluster.credentials(principal).unwrap())
            .unwrap()
            .unwrap()
    });
    assert!(
        connect_consensus(
            "logkeeper-consensus://relative.json",
            &cluster.credentials(CONSENSUS_PRINCIPALS[0]).unwrap()
        )
        .unwrap()
        .is_err()
    );
    conformance::run(
        |identity: Identity| {
            let index = CONSENSUS_PRINCIPALS
                .iter()
                .position(|principal| identity.as_str() == *principal)
                .unwrap();
            Arc::new(journals[index].clone()) as Arc<dyn Journal>
        },
        |nonce| Genesis::new(Bytes::copy_from_slice(&nonce.to_be_bytes())),
    )
    .await;

    // Multi acknowledges an operator recovery as the writer principal it
    // writes with. Without a recovery fence the acknowledgement only returns
    // the head, and the writer keeps its seal.
    let stream = StreamId(0x5eed);
    let writer: &dyn legacy_journal::Journal = &journals[0];
    writer.create(stream).await.unwrap();
    assert_eq!(writer.seal(stream, EPOCH).await, Ok(Lsn(0)));
    assert_eq!(
        writer
            .append(stream, EPOCH, Lsn(1), Bytes::from_static(b"kept"))
            .await,
        Ok(Lsn(1))
    );
    assert_eq!(writer.acknowledge_recovery(stream).await, Ok(Lsn(1)));
    assert_eq!(journals[1].acknowledge_recovery(stream).await, Ok(Lsn(1)));
    assert_eq!(
        writer
            .append(stream, EPOCH, Lsn(2), Bytes::from_static(b"after"))
            .await,
        Ok(Lsn(2))
    );
    cluster.shutdown().await.unwrap();
}
