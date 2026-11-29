#![cfg(feature = "simulation")]

use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use journal_contract::{Genesis, conformance};
use legacy_journal::{
    BoxFuture, Epoch, Identity, Journal, JournalError, Lsn, StreamId,
    reference::{FileJournal, MemoryJournal},
};
use rtdb_logkeeper::simulation::{Fault, FaultJournal};

const STREAM: StreamId = StreamId(1);
const EPOCH: Epoch = Epoch(3);
const PAYLOAD: Bytes = Bytes::from_static(b"record");

async fn opened() -> FaultJournal<dyn Journal> {
    let inner = MemoryJournal::default().handle(Identity::from_static("urn:rtdb:test:1"));
    let journal = FaultJournal::new(Arc::new(inner) as Arc<dyn Journal>);
    journal.create(STREAM).await.unwrap();
    assert_eq!(journal.seal(STREAM, EPOCH).await, Ok(Lsn(0)));
    journal
}

#[tokio::test]
async fn fault_journal_distinguishes_unissued_and_unacknowledged_appends() {
    let journal = opened().await;

    journal.inject(Fault::Unavailable);
    assert_eq!(
        journal.append(STREAM, EPOCH, Lsn(1), PAYLOAD).await,
        Err(JournalError::Unavailable)
    );
    assert_eq!(journal.head(STREAM).await, Ok(Lsn(0)));

    journal.inject(Fault::DropAppendReply);
    assert_eq!(journal.head(STREAM).await, Ok(Lsn(0)));
    assert_eq!(
        journal.append(STREAM, EPOCH, Lsn(1), PAYLOAD).await,
        Err(JournalError::Unavailable)
    );
    assert_eq!(journal.head(STREAM).await, Ok(Lsn(1)));
    assert_eq!(
        journal.append(STREAM, EPOCH, Lsn(1), PAYLOAD).await,
        Ok(Lsn(1))
    );
    let page = journal
        .read(STREAM, Lsn(1), 2, Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(page.records, [(Lsn(1), PAYLOAD)]);
}

#[tokio::test]
async fn fault_journal_leaves_a_rejected_append_error_visible() {
    let journal = opened().await;
    journal.inject(Fault::DropAppendReply);
    assert_eq!(
        journal.append(STREAM, EPOCH, Lsn(2), PAYLOAD).await,
        Err(JournalError::Conflict {
            head: Lsn(0)
        })
    );
    assert_eq!(
        journal.append(STREAM, EPOCH, Lsn(1), PAYLOAD).await,
        Ok(Lsn(1))
    );
}

#[tokio::test]
async fn fault_journal_delays_dispatch_and_releases_the_fault_after_one_call() {
    let journal = opened().await;
    journal.inject(Fault::Delay(Duration::from_secs(1)));
    let mut append = journal.append(STREAM, EPOCH, Lsn(1), PAYLOAD);
    tokio::select! {
        biased;
        result = &mut append => panic!("delayed request completed: {result:?}"),
        _ = tokio::task::yield_now() => (),
    }
    assert_eq!(journal.head(STREAM).await, Ok(Lsn(0)));
    drop(append);

    assert_eq!(
        journal.append(STREAM, EPOCH, Lsn(1), PAYLOAD).await,
        Ok(Lsn(1))
    );
}

/// P0 shim: removed by M5, which deletes this crate. Runs the seven-verb
/// conformance suite through the consensus-era trait `FaultJournal` serves:
/// a batch is checked whole, then appended one record at a time, as
/// `ConsensusJournal` does.
struct Contract<J: ?Sized>(Arc<J>);

impl<J: Journal + ?Sized> journal_contract::Journal for Contract<J> {
    fn create(&self, genesis: Genesis) -> BoxFuture<'_, journal_contract::Result<StreamId>> {
        Box::pin(async move {
            let stream = genesis.stream_id();
            self.0.create(stream).await?;
            Ok(stream)
        })
    }

    fn seal(&self, stream: StreamId, epoch: Epoch) -> BoxFuture<'_, journal_contract::Result<Lsn>> {
        Box::pin(async move { Ok(self.0.seal(stream, epoch).await?) })
    }

    fn append(
        &self,
        stream: StreamId,
        epoch: Epoch,
        at: Lsn,
        records: Vec<Bytes>,
    ) -> BoxFuture<'_, journal_contract::Result<Lsn>> {
        Box::pin(async move {
            use journal_contract::JournalError as Refused;
            if records.is_empty() {
                return Err(Refused::Conflict { head: self.0.head(stream).await? });
            }
            let max = conformance::LIMITS.max_record_bytes;
            if records.iter().any(|record| record.len() > max) {
                return Err(Refused::TooLarge { max });
            }
            let mut last = at;
            for (offset, record) in records.into_iter().enumerate() {
                last = match self.0.append(stream, epoch, Lsn(at.0 + offset as u64), record).await {
                    Ok(last) => last,
                    Err(error) if offset == 0 => return Err(error.into()),
                    Err(_) => return Err(Refused::Unavailable),
                };
            }
            Ok(last)
        })
    }

    fn read(
        &self,
        stream: StreamId,
        from: Lsn,
        max: usize,
        wait: Duration,
    ) -> BoxFuture<'_, journal_contract::Result<journal_contract::Page>> {
        Box::pin(async move { Ok(self.0.read(stream, from, max, wait).await?.into()) })
    }

    fn head(&self, stream: StreamId) -> BoxFuture<'_, journal_contract::Result<Lsn>> {
        Box::pin(async move { Ok(self.0.head(stream).await?) })
    }

    fn trim(&self, stream: StreamId, epoch: Epoch, through: Lsn) -> BoxFuture<'_, journal_contract::Result<()>> {
        Box::pin(async move { Ok(self.0.trim(stream, epoch, through).await?) })
    }

    fn delete(&self, stream: StreamId) -> BoxFuture<'_, journal_contract::Result<()>> {
        Box::pin(async move { Ok(self.0.delete(stream).await?) })
    }
}

fn genesis(nonce: u128) -> Genesis {
    Genesis::new(Bytes::copy_from_slice(&nonce.to_be_bytes()))
}

#[tokio::test]
async fn fault_journal_conforms_over_the_memory_reference() {
    let journal = MemoryJournal::new(conformance::LIMITS);
    conformance::run(
        |identity| Arc::new(Contract(Arc::new(FaultJournal::new(Arc::new(journal.handle(identity)))))),
        genesis,
    )
    .await;
}

#[tokio::test]
async fn fault_journal_conforms_over_the_file_reference() {
    let directory = tempfile::tempdir().unwrap();
    let journal = FileJournal::open(directory.path().join("journal"), conformance::LIMITS).unwrap();
    conformance::run(
        |identity| Arc::new(Contract(Arc::new(FaultJournal::new(Arc::new(journal.handle(identity)))))),
        genesis,
    )
    .await;
}
