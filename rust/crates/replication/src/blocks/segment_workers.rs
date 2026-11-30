use std::sync::Arc;

use bytes::Bytes;
use rtdb_index::{BlockPreparation, CatalogTrie, LiveTable, PreparedTableMetadata};
use rtdb_storage::ObjectKey;
use rtdb_types::{Result, TableRef};
use tokio_util::sync::CancellationToken;

use super::{check_cancelled, invalid, io_error, stage_segment_primary};
use crate::checkpoint_bench::{Mark, PrimaryPhase, PrimaryProbe, WorkerLaunch};

#[cfg(feature = "checkpoint-bench")]
use std::{panic::{AssertUnwindSafe, catch_unwind}, sync::mpsc, thread::JoinHandle};
#[cfg(feature = "checkpoint-bench")]
use parking_lot::Mutex;

pub(super) const MAX_WORKERS: usize = 8;

#[cfg(feature = "checkpoint-bench")]
pub(super) fn configured_pool_size() -> Option<usize> {
    static SIZE: std::sync::OnceLock<Option<usize>> = std::sync::OnceLock::new();
    *SIZE.get_or_init(|| std::env::var("RTDB_BENCH_L0_POOL_SIZE").ok()
        .and_then(|size| size.parse().ok()).filter(|size| (1..=MAX_WORKERS).contains(size)))
}

pub(super) type StagedTables = Vec<(TableRef, CatalogTrie, Option<PreparedTableMetadata>)>;

pub(super) struct StagedGroup {
    pub(super) objects: Vec<(ObjectKey, Bytes)>,
    pub(super) tables: StagedTables,
    pub(super) probe: PrimaryProbe,
    pub(super) started_ns: u64,
    first_table_ns: u64,
    pub(super) finished_ns: u64,
}

impl StagedGroup {
    pub(super) fn launch(&self, called_ns: u64, returned_ns: u64) -> WorkerLaunch {
        WorkerLaunch::new(called_ns, returned_ns, self.started_ns, self.first_table_ns, self.finished_ns)
    }
}

pub(super) struct SegmentStaging {
    pub(super) prepared: BlockPreparation,
    pub(super) prepare_metadata: bool,
    pub(super) memory: Arc<rtdb_columnar::MemoryBudget>,
    pub(super) cancellation: CancellationToken,
    pub(super) started: Mark,
    pub(super) measure: bool,
}

type StagedBatch = (Vec<(StagedGroup, WorkerLaunch)>, u64);

impl SegmentStaging {
    fn stage_group(&self, tables: &[Arc<LiveTable>], keys: Vec<ObjectKey>) -> Result<StagedGroup> {
        let started_ns = self.started.elapsed_ns();
        futures::executor::block_on(async {
            let mut objects = Vec::with_capacity(keys.len());
            let mut notices = Vec::with_capacity(tables.len());
            let mut keys = keys.into_iter();
            let mut probe = PrimaryProbe::new(self.measure);
            let first_table_ns = self.started.elapsed_ns();
            for live in tables {
                check_cancelled(&self.cancellation)?;
                let metadata = probe.measure(PrimaryPhase::TableSketch, || {
                    if self.prepare_metadata { self.prepared.prepare_table_metadata(live.table()) } else { Ok(None) }
                })?;
                let (notice, data, metadata_bytes) = stage_segment_primary(live, self.prepared.prepared_table(live.table()),
                    &self.memory, &self.cancellation, &mut probe).await?;
                objects.push((keys.next().expect("L0 data key"), data));
                objects.push((keys.next().expect("L0 metadata key"), metadata_bytes));
                notices.push((live.table().clone(), notice, metadata));
            }
            Ok(StagedGroup { objects, tables: notices, probe, started_ns, first_table_ns, finished_ns: self.started.elapsed_ns() })
        })
    }

    pub(super) fn stage_scoped(&self, tables: &[Arc<LiveTable>], keys: Vec<Vec<ObjectKey>>,
        tables_per_worker: usize) -> Result<StagedBatch> {
        std::thread::scope(|scope| {
            let mut workers = Vec::new();
            for (tables, keys) in tables.chunks(tables_per_worker).zip(keys) {
                let builder = std::thread::Builder::new();
                let called_ns = self.started.elapsed_ns();
                let worker = builder.spawn_scoped(scope, move || self.stage_group(tables, keys)).map_err(io_error)?;
                workers.push((worker, called_ns, self.started.elapsed_ns()));
            }
            let launched_ns = self.started.elapsed_ns();
            let staged = workers.into_iter().map(|(worker, called_ns, returned_ns)| {
                let group = worker.join().map_err(|_| invalid("Segment staging worker panicked"))??;
                let launch = group.launch(called_ns, returned_ns);
                Ok((group, launch))
            }).collect::<Result<Vec<_>>>()?;
            Ok((staged, launched_ns))
        })
    }
}

#[cfg(feature = "checkpoint-bench")]
pub(super) struct SegmentWorkerPool {
    limit: usize,
    workers: Mutex<Vec<SegmentWorker>>,
}

#[cfg(feature = "checkpoint-bench")]
impl SegmentWorkerPool {
    pub(super) fn new(limit: usize) -> Self {
        Self { limit, workers: Mutex::new(Vec::new()) }
    }

    pub(super) fn limit(&self) -> usize { self.limit }

    pub(super) fn stage(&self, staging: SegmentStaging, tables: &[Arc<LiveTable>], keys: Vec<Vec<ObjectKey>>,
        tables_per_worker: usize) -> Result<StagedBatch> {
        let mut workers = self.workers.lock();
        while workers.len() < keys.len() {
            workers.push(SegmentWorker::start()?);
        }
        let staging = Arc::new(staging);
        let mut pending = Vec::with_capacity(keys.len());
        for ((tables, keys), worker) in tables.chunks(tables_per_worker).zip(keys).zip(workers.iter()) {
            let (done, result) = mpsc::sync_channel(1);
            let job = SegmentJob { staging: Arc::clone(&staging), tables: tables.to_vec(), keys, done };
            let called_ns = staging.started.elapsed_ns();
            let sent = worker.send.send(job).is_ok();
            let returned_ns = staging.started.elapsed_ns();
            pending.push((sent, result, called_ns, returned_ns));
        }
        let launched_ns = staging.started.elapsed_ns();
        let mut staged = Vec::with_capacity(pending.len());
        for (sent, result, called_ns, returned_ns) in pending {
            let group = if sent {
                result.recv().unwrap_or_else(|_| Err(invalid("Segment staging worker stopped")))
            } else {
                Err(invalid("Segment staging worker stopped"))
            };
            staged.push(group.map(|group| {
                let launch = group.launch(called_ns, returned_ns);
                (group, launch)
            }));
        }
        Ok((staged.into_iter().collect::<Result<Vec<_>>>()?, launched_ns))
    }
}

#[cfg(feature = "checkpoint-bench")]
impl Drop for SegmentWorkerPool {
    fn drop(&mut self) {
        for SegmentWorker { send, thread } in std::mem::take(self.workers.get_mut()) {
            drop(send);
            let _ = thread.join();
        }
    }
}

#[cfg(feature = "checkpoint-bench")]
struct SegmentWorker {
    send: mpsc::SyncSender<SegmentJob>,
    thread: JoinHandle<()>,
}

#[cfg(feature = "checkpoint-bench")]
impl SegmentWorker {
    fn start() -> Result<Self> {
        let (send, jobs) = mpsc::sync_channel::<SegmentJob>(1);
        let thread = std::thread::Builder::new().name("rtdb-l0-stage".into()).spawn(move || {
            for SegmentJob { staging, tables, keys, done } in jobs {
                let result = catch_unwind(AssertUnwindSafe(|| staging.stage_group(&tables, keys)))
                    .unwrap_or_else(|_| Err(invalid("Segment staging worker panicked")));
                drop(staging);
                drop(tables);
                let _ = done.send(result);
            }
        }).map_err(io_error)?;
        Ok(Self { send, thread })
    }
}

#[cfg(feature = "checkpoint-bench")]
struct SegmentJob {
    staging: Arc<SegmentStaging>,
    tables: Vec<Arc<LiveTable>>,
    keys: Vec<ObjectKey>,
    done: mpsc::SyncSender<Result<StagedGroup>>,
}

#[cfg(all(test, feature = "checkpoint-bench"))]
#[test]
fn segment_worker_pool_reuses_workers_after_pressure_and_stages_the_current_capture() {
    use rtdb_columnar::MemoryBudget;
    use rtdb_index::{PartitionState, TransactionBuffer};
    use rtdb_trie::TrieConfig;
    use rtdb_types::{Interval, StructFields, Timestamp, TransactionKey, TxId, Value};

    let pool = SegmentWorkerPool::new(2);
    let memory = MemoryBudget::new(128 << 20);
    let mut thread_ids = Vec::new();
    let mut previous_objects = Vec::new();
    for id in [1i64, 2] {
        let state = PartitionState::empty(TrieConfig::default()).unwrap();
        let key = TransactionKey { tx_id: TxId(0), system_time: Timestamp(100 + id) };
        let mut tx = TransactionBuffer::new(state.value().snapshot(), key, memory.clone()).unwrap();
        for name in ["a", "b", "c", "d"] {
            tx.put(TableRef::new("public", name), StructFields::from([("_id".into(), Value::I64(id))]), Interval::ALL).unwrap();
        }
        state.apply(&tx.stage().unwrap()).unwrap();
        let prepared = state.capture_block().unwrap();
        let tables: Vec<_> = prepared.value().live().tables().values().cloned().collect();
        let tables_per_worker = tables.len().div_ceil(pool.limit());
        let groups: Vec<Vec<_>> = tables.chunks(tables_per_worker).map(|tables| {
            tables.iter().flat_map(|live| ["data", "meta"].map(|kind| {
                ObjectKey::new(format!("{kind}/{}", live.table().table)).unwrap()
            })).collect()
        }).collect();
        let staging = |memory| SegmentStaging {
            prepared: prepared.clone(), prepare_metadata: true, memory, cancellation: CancellationToken::new(),
            started: Mark::start(false), measure: false,
        };
        let refused_memory = MemoryBudget::new(1);
        let refusal = pool.stage(staging(refused_memory.clone()), &tables, groups.clone(), tables_per_worker).err().unwrap();
        assert_eq!(refusal.code, "rtdb/memory-budget-exceeded");
        assert_eq!(refused_memory.used_bytes(), 0);

        let (scoped, _) = staging(memory.clone()).stage_scoped(&tables, groups.clone(), tables_per_worker).unwrap();
        let (pooled, _) = pool.stage(staging(memory.clone()), &tables, groups, tables_per_worker).unwrap();
        let ids: Vec<_> = pool.workers.lock().iter().map(|worker| worker.thread.thread().id()).collect();
        assert_eq!(ids.len(), 2);
        assert_eq!(pooled.len(), scoped.len());
        let mut objects = Vec::new();
        for ((pooled, _), (scoped, _)) in pooled.into_iter().zip(scoped) {
            assert_eq!(pooled.objects, scoped.objects);
            for ((table, notice, metadata), (expected_table, expected_notice, expected_metadata)) in
                pooled.tables.into_iter().zip(scoped.tables)
            {
                assert_eq!((table, notice), (expected_table, expected_notice));
                assert!(metadata.is_some() && expected_metadata.is_some());
            }
            objects.extend(pooled.objects.into_iter().map(|(_, bytes)| bytes.to_vec()));
        }
        if !thread_ids.is_empty() {
            assert_eq!(ids, thread_ids);
            assert_ne!(previous_objects, objects);
        }
        thread_ids = ids;
        previous_objects = objects;
    }
}
