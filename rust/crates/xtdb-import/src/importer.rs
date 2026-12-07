//! Active Object [`XtdbImport`] orchestrating one XTDB-to-RTDB history migration run.
//!
//! Owns a `tokio::select!` over source rows arriving, RTDB write acknowledgements, and
//! cancellation, followed by post-replay full-history verification.

use std::collections::BTreeSet;
use std::pin::Pin;
use std::future::Future;

use async_trait::async_trait;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::error::{ImportError, ImportRefusal};
use crate::grouping::{ReplayBatch, ReplayGrouping};
use crate::page_reader::SourceRow;
use crate::verify::{HistoryVerifier, VerificationReport};

/// Narrow port for writing one explicit-system-time [`ReplayBatch`] to RTDB's public write API.
#[async_trait]
pub trait TargetWriter: Send + Sync {
    async fn write_batch(&self, batch: &ReplayBatch) -> Result<(), String>;
}

/// Narrow port for reading RTDB's full bitemporal history for a table after replay.
#[async_trait]
pub trait TargetReader: Send + Sync {
    async fn read_full_history(&self, table: &str) -> Result<Vec<SourceRow>, String>;
}

/// Result of a verified [`XtdbImport`] run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ImportOutcome {
    pub batches_written: usize,
    pub rows_written: usize,
    pub verification: VerificationReport,
}

/// Active Object driving one XTDB-to-RTDB migration run.
pub struct XtdbImport<W, R> {
    writer: W,
    reader: R,
    cancel: CancellationToken,
}

impl<W, R> XtdbImport<W, R>
where
    W: TargetWriter,
    R: TargetReader,
{
    pub fn new(writer: W, reader: R, cancel: CancellationToken) -> Self {
        Self {
            writer,
            reader,
            cancel,
        }
    }

    /// Consumes decoded source rows from `source_rx`, groups them into explicit-system-time
    /// batches, replays each batch to RTDB while selecting over cancellation and write
    /// acknowledgements, and verifies the target's full history against the replayed source rows.
    pub async fn run(
        &self,
        mut source_rx: mpsc::Receiver<Result<SourceRow, ImportRefusal>>,
    ) -> Result<ImportOutcome, ImportError> {
        let mut collected = Vec::new();
        loop {
            tokio::select! {
                biased;
                () = self.cancel.cancelled() => return Err(ImportError::Cancelled),
                maybe_item = source_rx.recv() => {
                    match maybe_item {
                        Some(Ok(row)) => collected.push(row),
                        Some(Err(refusal)) => return Err(ImportError::Refusal(refusal)),
                        None => break,
                    }
                }
            }
        }

        let batches = ReplayGrouping::group(collected);
        let mut tables = BTreeSet::new();
        let mut rows_written = 0usize;

        for batch in &batches {
            tables.insert(batch.table.clone());
            let mut write_fut: Pin<Box<dyn Future<Output = Result<(), String>> + Send + '_>> =
                Box::pin(self.writer.write_batch(batch));
            tokio::select! {
                biased;
                () = self.cancel.cancelled() => return Err(ImportError::Cancelled),
                ack = &mut write_fut => {
                    ack.map_err(|detail| ImportError::TargetWrite {
                        table: batch.table.clone(),
                        system_time: batch.system_time,
                        detail,
                    })?;
                    rows_written += batch.rows.len();
                }
            }
        }

        let mut observed_rows = Vec::new();
        for table in &tables {
            let mut read_fut: Pin<Box<dyn Future<Output = Result<Vec<SourceRow>, String>> + Send + '_>> =
                Box::pin(self.reader.read_full_history(table));
            let rows = tokio::select! {
                biased;
                () = self.cancel.cancelled() => return Err(ImportError::Cancelled),
                res = &mut read_fut => res.map_err(|detail| ImportError::TargetVerifyRead {
                    table: table.clone(),
                    detail,
                })?,
            };
            observed_rows.extend(rows);
        }

        let verification = HistoryVerifier::verify(&batches, &observed_rows)
            .map_err(ImportError::VerificationFailed)?;

        Ok(ImportOutcome {
            batches_written: batches.len(),
            rows_written,
            verification,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};

    use rtdb_value::value::Value;
    use rtdb_xtdb_wire::TransitRefusal;

    use super::*;

    #[derive(Clone, Default)]
    struct InMemoryTarget {
        writes: Arc<Mutex<Vec<ReplayBatch>>>,
        corrupt_verify: bool,
    }

    #[async_trait]
    impl TargetWriter for InMemoryTarget {
        async fn write_batch(&self, batch: &ReplayBatch) -> Result<(), String> {
            self.writes.lock().unwrap().push(batch.clone());
            Ok(())
        }
    }

    #[async_trait]
    impl TargetReader for InMemoryTarget {
        async fn read_full_history(&self, table: &str) -> Result<Vec<SourceRow>, String> {
            let writes = self.writes.lock().unwrap();
            let mut out = Vec::new();
            for batch in writes.iter().filter(|b| b.table == table) {
                for row in &batch.rows {
                    let mut columns = row.columns.clone();
                    if self.corrupt_verify {
                        columns.insert("name".to_owned(), Value::Utf8("corrupted".to_owned()));
                    }
                    out.push(SourceRow {
                        table: batch.table.clone(),
                        id: row.id.clone(),
                        system_from: batch.system_time,
                        system_to: None,
                        valid_from: row.valid_from,
                        valid_to: row.valid_to,
                        columns,
                    });
                }
            }
            Ok(out)
        }
    }

    fn sample_row(id: i64, sys: i64, name: &str) -> SourceRow {
        let mut columns = BTreeMap::new();
        columns.insert("name".to_owned(), Value::Utf8(name.to_owned()));
        SourceRow {
            table: "users".to_owned(),
            id: Value::I64(id),
            system_from: sys,
            system_to: None,
            valid_from: sys,
            valid_to: None,
            columns,
        }
    }

    #[tokio::test]
    async fn replays_grouped_batches_at_explicit_system_times_and_verifies() {
        let target = InMemoryTarget::default();
        let cancel = CancellationToken::new();
        let importer = XtdbImport::new(target.clone(), target.clone(), cancel);

        let (tx, rx) = mpsc::channel(8);
        tx.send(Ok(sample_row(2, 2_000_000, "Bob"))).await.unwrap();
        tx.send(Ok(sample_row(1, 1_000_000, "Alice"))).await.unwrap();
        tx.send(Ok(sample_row(3, 2_000_000, "Carol"))).await.unwrap();
        drop(tx);

        let outcome = importer.run(rx).await.expect("import succeeds");
        assert_eq!(outcome.batches_written, 2);
        assert_eq!(outcome.rows_written, 3);
        assert_eq!(outcome.verification.rows_verified, 3);

        let writes = target.writes.lock().unwrap();
        assert_eq!(writes[0].system_time, 1_000_000);
        assert_eq!(writes[1].system_time, 2_000_000);
    }

    #[tokio::test]
    async fn refuses_unsupported_source_transit_value_before_writing() {
        let target = InMemoryTarget::default();
        let cancel = CancellationToken::new();
        let importer = XtdbImport::new(target.clone(), target.clone(), cancel);

        let (tx, rx) = mpsc::channel(4);
        tx.send(Ok(sample_row(1, 1_000_000, "Alice"))).await.unwrap();
        tx.send(Err(ImportRefusal::UnsupportedTransit(TransitRefusal::ClojureForm)))
            .await
            .unwrap();
        drop(tx);

        let err = importer.run(rx).await.unwrap_err();
        assert_eq!(
            err,
            ImportError::Refusal(ImportRefusal::UnsupportedTransit(
                TransitRefusal::ClojureForm
            ))
        );
        assert!(target.writes.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn verification_failure_returns_typed_mismatches() {
        let target = InMemoryTarget {
            writes: Arc::new(Mutex::new(Vec::new())),
            corrupt_verify: true,
        };
        let cancel = CancellationToken::new();
        let importer = XtdbImport::new(target.clone(), target.clone(), cancel);

        let (tx, rx) = mpsc::channel(4);
        tx.send(Ok(sample_row(1, 1_000_000, "Alice"))).await.unwrap();
        drop(tx);

        let err = importer.run(rx).await.unwrap_err();
        match err {
            ImportError::VerificationFailed(mismatches) => {
                assert_eq!(mismatches.len(), 1);
                assert_eq!(mismatches[0].table, "users");
                assert_eq!(mismatches[0].id, Value::I64(1));
                assert_eq!(mismatches[0].system_time, 1_000_000);
            }
            other => panic!("expected VerificationFailed, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn cancellation_aborts_import() {
        let target = InMemoryTarget::default();
        let cancel = CancellationToken::new();
        cancel.cancel();
        let importer = XtdbImport::new(target.clone(), target.clone(), cancel);

        let (_tx, rx) = mpsc::channel(4);
        let err = importer.run(rx).await.unwrap_err();
        assert_eq!(err, ImportError::Cancelled);
    }
}
