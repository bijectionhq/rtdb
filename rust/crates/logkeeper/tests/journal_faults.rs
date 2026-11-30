#![cfg(feature = "simulation")]

use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use journal_contract::{
    Epoch, Genesis, Identity, Journal, JournalError, Lsn, StreamId, conformance,
    reference::{FileJournal, MemoryJournal},
};
use rtdb_logkeeper::simulation::{Fault, FaultJournal};

const EPOCH: Epoch = Epoch(3);
const PAYLOAD: Bytes = Bytes::from_static(b"record");

async fn opened() -> (StreamId, FaultJournal<dyn Journal>) {
    let inner = MemoryJournal::default().handle(Identity::from_static("urn:rtdb:test:1"));
    let journal = FaultJournal::new(Arc::new(inner) as Arc<dyn Journal>);
    let stream = journal.create(genesis(1)).await.unwrap();
    assert_eq!(journal.seal(stream, EPOCH).await, Ok(Lsn(0)));
    (stream, journal)
}

#[tokio::test]
async fn fault_journal_distinguishes_unissued_and_unacknowledged_appends() {
    let (stream, journal) = opened().await;

    journal.inject(Fault::Unavailable);
    assert_eq!(
        journal.append(stream, EPOCH, Lsn(1), vec![PAYLOAD]).await,
        Err(JournalError::Unavailable)
    );
    assert_eq!(journal.head(stream).await, Ok(Lsn(0)));

    journal.inject(Fault::DropAppendReply);
    assert_eq!(journal.head(stream).await, Ok(Lsn(0)));
    assert_eq!(
        journal.append(stream, EPOCH, Lsn(1), vec![PAYLOAD]).await,
        Err(JournalError::Unavailable)
    );
    assert_eq!(journal.head(stream).await, Ok(Lsn(1)));
    assert_eq!(
        journal.append(stream, EPOCH, Lsn(1), vec![PAYLOAD]).await,
        Ok(Lsn(1))
    );
    let page = journal
        .read(stream, Lsn(1), 2, Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(page.records, [(Lsn(1), vec![PAYLOAD])]);
}

#[tokio::test]
async fn fault_journal_leaves_a_rejected_append_error_visible() {
    let (stream, journal) = opened().await;
    journal.inject(Fault::DropAppendReply);
    assert_eq!(
        journal.append(stream, EPOCH, Lsn(2), vec![PAYLOAD]).await,
        Err(JournalError::Conflict {
            head: Lsn(0)
        })
    );
    assert_eq!(
        journal.append(stream, EPOCH, Lsn(1), vec![PAYLOAD]).await,
        Ok(Lsn(1))
    );
}

#[tokio::test]
async fn fault_journal_delays_dispatch_and_releases_the_fault_after_one_call() {
    let (stream, journal) = opened().await;
    journal.inject(Fault::Delay(Duration::from_secs(1)));
    let mut append = journal.append(stream, EPOCH, Lsn(1), vec![PAYLOAD]);
    tokio::select! {
        biased;
        result = &mut append => panic!("delayed request completed: {result:?}"),
        _ = tokio::task::yield_now() => (),
    }
    assert_eq!(journal.head(stream).await, Ok(Lsn(0)));
    drop(append);

    assert_eq!(
        journal.append(stream, EPOCH, Lsn(1), vec![PAYLOAD]).await,
        Ok(Lsn(1))
    );
}

fn genesis(nonce: u128) -> Genesis {
    Genesis::new(Bytes::copy_from_slice(&nonce.to_be_bytes()))
}

#[tokio::test]
async fn fault_journal_conforms_over_the_memory_reference() {
    let journal = MemoryJournal::new(conformance::LIMITS);
    conformance::run(
        |identity| Arc::new(FaultJournal::new(Arc::new(journal.handle(identity)))),
        genesis,
    )
    .await;
}

#[tokio::test]
async fn fault_journal_conforms_over_the_file_reference() {
    let directory = tempfile::tempdir().unwrap();
    let journal = FileJournal::open(directory.path().join("journal"), conformance::LIMITS).unwrap();
    conformance::run(
        |identity| Arc::new(FaultJournal::new(Arc::new(journal.handle(identity)))),
        genesis,
    )
    .await;
}
