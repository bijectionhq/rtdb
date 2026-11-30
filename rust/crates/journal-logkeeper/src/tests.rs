use journal_contract::conformance;
use signed_logkeeper::stream::testing::{Call, Fault, FaultJournal};

use super::*;
use crate::testing::{Cluster, Options};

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
    StreamJournal::for_cluster(cluster, principal).unwrap()
}

#[tokio::test]
async fn stream_journal_conforms_to_the_contract() {
    let cluster = Cluster::in_memory(Options::conformance()).await.unwrap();
    conformance::run(
        |identity| Arc::new(journal(&cluster, identity.as_str())) as Arc<dyn Journal>,
        |nonce| testing::genesis(&cluster, nonce),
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
    let stream = writer.create(testing::genesis(&cluster, 1)).await.unwrap();
    assert_eq!(writer.seal(stream, EPOCH).await, Ok(Lsn(0)));
    assert_eq!(
        writer.append(stream, EPOCH, Lsn(1), records()).await,
        Ok(Lsn(2))
    );
    assert_committed_batch(&writer, stream).await;
}

#[tokio::test]
async fn stream_journal_completes_a_batch_after_a_lost_reply() {
    let cluster = cluster().await;
    let writer = FaultJournal::new(Arc::new(journal(&cluster, WRITER)));
    let successor = journal(&cluster, SUCCESSOR);
    let stream = writer.create(testing::genesis(&cluster, 2)).await.unwrap();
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
