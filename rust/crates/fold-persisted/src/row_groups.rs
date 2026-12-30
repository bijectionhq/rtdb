//! A stored Parquet file rewritten one row group at a time.
//!
//! The old file and the new one stand in scratch files, and memory holds one row group. Only the metadata of both files and the
//! writer's reservation grow with the number of row groups: by some hundred bytes for each column of each row group.
//!
//! The rewrite of a large file takes seconds of processor time, so it runs on a thread for blocking work. The act of a due
//! shares its task with the renewal of its claim and with its limits, and an erase that a writer runs shares the only thread
//! of the writer's runtime with the uploads, appends and timers there. None of them could go on beside it.

#[path = "row_groups_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_groups_step;

use std::sync::Arc;
use rtdb_unit_contract::errors::{INVALID_STATE, MAINTENANCE_CLOSED};
use rtdb_value::error::Anomaly;

fn invalid(message: impl std::fmt::Display) -> Anomaly { Anomaly::from_code(INVALID_STATE, message.to_string()) }

fn closed() -> Anomaly { Anomaly::from_code(MAINTENANCE_CLOSED, "Maintenance scope ended") }


use arrow_array::RecordBatch;
use bijection_effects::{Monotonic, run_offloaded};
use rtdb_unit_contract::key::ObjectKey;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_catalog::io::open_event_input_with_format;
use rtdb_format::{EventFile, batch::EventBatch, parquet::{ParquetEventWriter, ParquetWriteOptions}};
use rtdb_format_keys::DataFormat;
use rtdb_scratch::{ScratchFile, ScratchRegion};
use rtdb_store::ExpectedObject;
use rtdb_unit_store::{input_io::download_to, unit_store::UnitStore};
use rtdb_value::error::Result;
use sha2::{Digest as _, Sha256};
use tokio_util::sync::CancellationToken;

/// A stored Parquet file to rewrite.
pub struct RowGroupRewrite {
    scratch: Arc<ScratchRegion>,
    stored: ScratchFile,
    memory: Arc<MemoryBudget>,
}

impl RowGroupRewrite {
    /// Copies the `length` bytes of `key` to a scratch file in small parts and holds them to `published`, what the catalog
    /// records of the stored bytes.
    pub async fn of(
        store: &UnitStore, key: &ObjectKey, published: Option<&ExpectedObject>, length: u64, memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let scratch = ScratchRegion::new(store.keys().entropy().as_ref(), store.scratch_parent(), u64::MAX).map_err(invalid)?;
        let mut copy = scratch.create().map_err(invalid)?;
        download_to(store, memory, key, published, &mut copy, length, &CancellationToken::new()).await?;
        let stored = copy.finish().map_err(invalid)?;
        Ok(Self { scratch, stored, memory: Arc::clone(memory) })
    }

    /// [`Self::rewrite`] on a thread for blocking work, where `runtime` has one. `patch` keeps what it finds in `state`, which
    /// is given back with the file.
    ///
    /// A caller that stops waiting drops this future. The worker then ends before its next row group, and what it made goes
    /// with its scratch files: only a caller that still waits gets a file.
    pub async fn rewrite_beside<S: Send + 'static>(
        self, runtime: &dyn Monotonic, mut state: S,
        mut patch: impl FnMut(&mut S, usize, &RecordBatch) -> Result<Option<RecordBatch>> + Send + 'static,
        settled: impl Fn(&RecordBatch) -> Result<bool> + Send + 'static,
    ) -> Result<(S, ScratchFile)> {
        let stop = CancellationToken::new();
        let _waits = stop.clone().drop_guard();
        run_offloaded(runtime, move || {
            let file = self.rewrite(&stop, |page, batch| patch(&mut state, page, batch), settled)?;
            Ok((state, file))
        }).await
    }

    /// The file with each row group replaced by what `patch` makes of it, or as it was where `patch` makes nothing. The new
    /// file is read back from its first row group to its last before it is given: it has the same row groups, each has the
    /// rows written to it, and `settled` holds of each. Otherwise, or once `stop` is cancelled, there is no new file, and the
    /// scratch files go.
    fn rewrite(
        self, stop: &CancellationToken, mut patch: impl FnMut(usize, &RecordBatch) -> Result<Option<RecordBatch>>,
        settled: impl Fn(&RecordBatch) -> Result<bool>,
    ) -> Result<ScratchFile> {
        let Self { scratch, stored, memory } = self;
        let mut written = Vec::new();
        let file = {
            let (mut reader, _opened) = open(&stored, &memory)?;
            let sink = scratch.create().map_err(invalid)?;
            let mut writer = ParquetEventWriter::new_reserved_sink(
                sink, reader.schema().as_ref(), ParquetWriteOptions::indexed_cold(), &memory,
            )?;
            for page in 0..reader.page_count() {
                if stop.is_cancelled() { return Err(closed()); }
                let (_held, batch) = read(&mut reader, page, &memory)?;
                let patched = patch(page, &batch)?;
                let next = row_groups_step::page_to_write(&batch, patched.as_ref());
                written.push(rows_of(next)?);
                writer.write_event_page(next, &memory)?;
            }
            writer.finish()?.finish().map_err(invalid)?
        };
        let (mut reader, _opened) = open(&file, &memory)?;
        if !row_groups_step::same_page_count(reader.page_count(), written.len()) { return Err(unlike_written()); }
        for (page, rows) in written.iter().enumerate() {
            if stop.is_cancelled() { return Err(closed()); }
            let (_held, batch) = read(&mut reader, page, &memory)?;
            if !row_groups_step::accepted_page(rows_of(&batch)? == *rows, || settled(&batch))? { return Err(unlike_written()); }
        }
        Ok(file)
    }
}

fn unlike_written() -> rtdb_value::error::Anomaly {
    invalid("A rewritten Parquet file does not read back as it was written")
}

fn open(file: &ScratchFile, memory: &Arc<MemoryBudget>) -> Result<(EventFile, Arc<MemoryReservation>)> {
    open_event_input_with_format(file.open().map_err(invalid)?, DataFormat::Parquet, memory)
}

/// Decodes one row group. What the decoder needed beside the rows is given back, so that they can be encoded in its place.
fn read(reader: &mut EventFile, page: usize, memory: &Arc<MemoryBudget>) -> Result<(Arc<MemoryReservation>, RecordBatch)> {
    let mut held = memory.reserve(reader.page_allocation_bound(page)?)?;
    let batch = reader.read_page(page)?;
    let retained = row_groups_step::page_bytes(batch.get_array_memory_size(), held.bytes());
    if let Some(held) = Arc::get_mut(&mut held) { held.settle_to(retained)?; }
    Ok((held, batch))
}

/// The digest of the coordinates of every row of `batch`, in their order.
fn rows_of(batch: &RecordBatch) -> Result<[u8; 32]> {
    let events = EventBatch::new(batch.clone())?;
    let mut digest = Sha256::new();
    let mut row = 0;
    while row_groups_step::has_row(row, batch.num_rows()) {
        let header = events.header(row)?;
        let (system, window, order) = row_groups_step::coordinates(
            header.system_from.0, header.valid_time.lower().0, header.valid_time.upper().0,
            header.version().transaction_version().0, header.ordinal(),
        );
        digest.update(header.iid.0);
        digest.update(system.to_be_bytes());
        digest.update(window.to_be_bytes());
        digest.update(order.to_be_bytes());
        row = row_groups_step::next_row(row);
    }
    Ok(digest.finalize().into())
}

#[cfg(test)]
mod tests {
    use rtdb_format::{batch::build_event_batch, event::{StoredEvent, StoredOperation}, parquet::write_parquet_pages};
    use rtdb_storage_encoding::{id::Iid, time::EventOp};
    use {rtdb_storage_encoding::{
        logical::{LogicalType, ScalarType},
        ordered::StructFields,
        value::Value,
}, rtdb_value::{
        time::Interval,
        timestamp::Timestamp,
}};

    use super::*;

    const ERASED: Iid = Iid([7; 16]);
    const ROW_GROUPS: usize = 64;

    fn put(iid: Iid, at: i64, name: String) -> StoredEvent {
        StoredEvent {
            position: None, origin: None, entity_key: None, commit_position: 0, iid, system_from: Timestamp(at),
            valid_time: Interval::ALL, recency: Some(Timestamp(at + 1)),
            operation: StoredOperation::Put(StructFields::from([("name".into(), Value::Utf8(name))])),
        }
    }

    /// A row group with one row of 256 KiB that stays and one that is erased.
    fn row_group(at: usize) -> RecordBatch {
        let fields = StructFields::from([("name".into(), LogicalType::Scalar(ScalarType::Utf8))]);
        let at = at as i64;
        build_event_batch(&[put(Iid([1; 16]), at, "x".repeat(256 << 10)), put(ERASED, at, "SECRET".to_owned())], Some(fields), None).unwrap()
    }

    fn rewrite_of(memory: &Arc<MemoryBudget>) -> RowGroupRewrite {
        let pages: Vec<_> = (0..ROW_GROUPS).map(row_group).collect();
        let bytes = write_parquet_pages(pages[0].schema_ref(), &pages, ParquetWriteOptions::indexed_cold(), &MemoryBudget::new(1 << 30)).unwrap();
        let scratch = ScratchRegion::new(rtdb_effects::system::entropy().as_ref(), &std::env::temp_dir(), u64::MAX).unwrap();
        let stored = scratch.seal_bytes(&bytes).unwrap();
        RowGroupRewrite { scratch, stored, memory: Arc::clone(memory) }
    }

    fn slotted(batch: &RecordBatch) -> Result<Option<RecordBatch>> {
        let events = EventBatch::new(batch.clone())?;
        let mut erased = events.read_event(1)?;
        if erased.operation == StoredOperation::Erase { return Ok(None); }
        assert_eq!(erased.iid, ERASED);
        erased.operation = StoredOperation::Erase;
        let fields = StructFields::from([("name".into(), LogicalType::Scalar(ScalarType::Utf8))]);
        build_event_batch(&[events.read_event(0)?, erased], Some(fields), None).map(Some)
    }

    #[test]
    fn a_file_is_rewritten_in_a_budget_that_holds_one_of_its_row_groups_and_not_all() {
        let memory = MemoryBudget::new(12 << 20);
        let rewrite = rewrite_of(&memory);
        let ample = MemoryBudget::new(1 << 30);
        let (reader, _opened) = open(&rewrite.stored, &ample).unwrap();
        let bounds: Vec<usize> = (0..reader.page_count()).map(|page| reader.page_allocation_bound(page).unwrap()).collect();
        assert_eq!(bounds.len(), ROW_GROUPS);
        assert!(bounds.iter().all(|bound| *bound < memory.limit_bytes()), "one row group fits");
        assert!(bounds.iter().sum::<usize>() > memory.limit_bytes(), "all of them do not");
        drop(reader);

        let file = rewrite.rewrite(&CancellationToken::new(), |_, batch| slotted(batch), |batch| Ok(slotted(batch)?.is_none())).unwrap();
        assert_eq!(memory.used_bytes(), 0);
        let (mut reader, _opened) = open(&file, &ample).unwrap();
        assert_eq!(reader.page_count(), ROW_GROUPS);
        for page in 0..ROW_GROUPS {
            let events = EventBatch::new(reader.read_page(page).unwrap()).unwrap();
            assert_eq!(events.len(), 2);
            assert_eq!(events.read_event(0).unwrap(), put(Iid([1; 16]), page as i64, "x".repeat(256 << 10)));
            assert_eq!((events.header(1).unwrap().iid, events.header(1).unwrap().op), (ERASED, EventOp::Erase));
        }
    }

    #[test]
    fn a_rewrite_that_stops_halfway_leaves_no_file() {
        let memory = MemoryBudget::new(12 << 20);
        let rewrite = rewrite_of(&memory);
        let scratch = Arc::clone(&rewrite.scratch);
        let mut patched = 0;
        let stopped = rewrite.rewrite(&CancellationToken::new(), |page, batch| {
            if page == ROW_GROUPS / 2 { return Err(closed()); }
            patched += 1;
            slotted(batch)
        }, |_| Ok(true));
        assert!(stopped.is_err());
        assert_eq!((patched, scratch.retained_bytes(), memory.used_bytes()), (ROW_GROUPS / 2, 0, 0));
    }

    #[test]
    fn a_new_file_that_still_holds_an_erased_version_is_refused() {
        let memory = MemoryBudget::new(12 << 20);
        let forgetful = rewrite_of(&memory).rewrite(
            &CancellationToken::new(), |page, batch| if page == 5 { Ok(None) } else { slotted(batch) }, |batch| Ok(slotted(batch)?.is_none()),
        );
        assert!(format!("{:?}", forgetful.err().unwrap()).contains("does not read back as it was written"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_rewrite_runs_beside_the_thread_of_its_caller_and_ends_once_nobody_waits() {
        let memory = MemoryBudget::new(12 << 20);
        let runtime = rtdb_effects::system::monotonic();
        let caller = std::thread::current().id();
        let (seen, _file) = rewrite_of(&memory).rewrite_beside(runtime.as_ref(), Vec::new(), move |seen, _, batch| {
            seen.push(std::thread::current().id());
            slotted(batch)
        }, move |batch| Ok(slotted(batch)?.is_none())).await.unwrap();
        assert_eq!(seen.len(), ROW_GROUPS);
        assert!(runtime.parallel() && seen.iter().all(|thread| *thread != caller));

        // The worker is in its first row group when the caller stops waiting, and gets no second one.
        let rewrite = rewrite_of(&memory);
        let scratch = Arc::clone(&rewrite.scratch);
        let (entered, first) = tokio::sync::oneshot::channel();
        let (go_on, wait) = std::sync::mpsc::channel::<()>();
        let (ended, end) = tokio::sync::oneshot::channel::<()>();
        let patched = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (count, mut entered) = (Arc::clone(&patched), Some(entered));
        let mut pass = Box::pin(rewrite.rewrite_beside(runtime.as_ref(), ended, move |_, _, _| {
            count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if let Some(entered) = entered.take() { entered.send(()).unwrap(); }
            wait.recv().unwrap();
            Ok(None)
        }, |_| Ok(true)));
        tokio::select! {
            _ = &mut pass => panic!("the worker waits"),
            entered = first => entered.unwrap(),
        }
        drop(pass);
        go_on.send(()).unwrap();
        // The state goes when the worker ends.
        assert!(end.await.is_err());
        assert_eq!(patched.load(std::sync::atomic::Ordering::SeqCst), 1);
        while scratch.retained_bytes() > 0 || memory.used_bytes() > 0 { tokio::task::yield_now().await; }
    }
}
