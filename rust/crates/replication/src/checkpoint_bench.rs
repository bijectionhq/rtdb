use std::collections::BTreeMap;

use rtdb_format::catalog::TableBlock;
use rtdb_index::{BlockPreparation, CatalogTrie};
#[cfg(feature = "checkpoint-bench")]
use rtdb_index::TableBlockStage;
use rtdb_types::{BlockIndex, Result, TableRef, Timestamp};

#[derive(Clone, Copy)]
pub(crate) struct Mark {
    #[cfg(feature = "checkpoint-bench")]
    time: Option<std::time::Instant>,
}

impl Mark {
    pub(crate) fn start(_enabled: bool) -> Self {
        Self {
            #[cfg(feature = "checkpoint-bench")]
            time: _enabled.then(std::time::Instant::now),
        }
    }

    pub(crate) fn elapsed_ns(self) -> u64 {
        #[cfg(feature = "checkpoint-bench")]
        if let Some(started) = self.time {
            return started.elapsed().as_nanos() as u64;
        }
        0
    }

    pub(crate) fn from_instant(_started: std::time::Instant) -> Self {
        Self {
            #[cfg(feature = "checkpoint-bench")]
            time: Some(_started),
        }
    }

    pub(crate) fn offset_of(self, _end: Self) -> u64 {
        #[cfg(feature = "checkpoint-bench")]
        if let (Some(start), Some(end)) = (self.time, _end.time) {
            return end.duration_since(start).as_nanos() as u64;
        }
        0
    }

    #[cfg(feature = "checkpoint-bench")]
    pub(crate) fn enabled(self) -> bool { self.time.is_some() }

    pub(crate) fn emit_replica_append(self, _block: BlockIndex,
        #[cfg(feature = "checkpoint-bench")] handoff: AppendTiming,
    ) {
        #[cfg(feature = "checkpoint-bench")]
        {
            let replica_append_ns = self.elapsed_ns();
            eprintln!("RTDB_CHECKPOINT_APPEND {}", serde_json::json!({
                "block": _block.0,
                "replica_append_ns": replica_append_ns,
                "handoff": handoff,
                "append_completed_ns": handoff.append_polled_ns + replica_append_ns,
            }));
        }
    }
}

#[cfg(feature = "checkpoint-bench")]
#[derive(serde::Serialize)]
pub(crate) struct BuildTiming {
    pub(crate) produce_entered_ns: u64,
    pub(crate) root_lookup_started_ns: u64,
    pub(crate) root_lookup_finished_ns: u64,
    pub(crate) l0_started_ns: u64,
    pub(crate) publication_completed_ns: u64,
}

#[cfg(feature = "checkpoint-bench")]
#[derive(serde::Serialize)]
pub(crate) struct WritingWindow {
    pub(crate) polled_ns: u64,
    pub(crate) completed_ns: u64,
}

#[cfg(feature = "checkpoint-bench")]
#[derive(serde::Serialize)]
pub(crate) struct AppendTiming {
    pub(crate) writing: WritingWindow,
    pub(crate) writing_observed_ns: u64,
    pub(crate) confirmation_prepared_ns: u64,
    pub(crate) append_polled_ns: u64,
}

#[derive(Default)]
pub(crate) struct PrimaryProbe {
    #[cfg(feature = "checkpoint-bench")]
    enabled: bool,
    #[cfg(feature = "checkpoint-bench")]
    sample: PrimarySample,
}

#[derive(Clone, Copy)]
pub(crate) enum PrimaryPhase { Directory, MetadataEncode, TableSketch, WriterSetup, WriterFinish }

#[cfg(feature = "checkpoint-bench")]
#[derive(Clone, Copy, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PageDirectoryMode { Legacy, Reader, Slice }

#[cfg(feature = "checkpoint-bench")]
pub(crate) fn page_directory_mode() -> PageDirectoryMode {
    static MODE: std::sync::OnceLock<PageDirectoryMode> = std::sync::OnceLock::new();
    *MODE.get_or_init(|| match std::env::var("RTDB_BENCH_PAGE_DIRECTORY").as_deref() {
        Ok("legacy") => PageDirectoryMode::Legacy,
        Ok("reader") => PageDirectoryMode::Reader,
        _ => PageDirectoryMode::Slice,
    })
}

#[cfg(feature = "checkpoint-bench")]
#[derive(Clone, Copy, Default, serde::Serialize)]
struct PrimarySample {
    tables: u64,
    pages: u64,
    ipc_hits: u64,
    statistics_hits: u64,
    page_bytes: u64,
    ipc_hit_bytes: u64,
    gather_ns: u64,
    fresh_ipc_ns: u64,
    cached_ipc_ns: u64,
    leaf_statistics_ns: u64,
    metadata_ipc_ns: u64,
    page_directory: PhaseTime,
    metadata_encode: PhaseTime,
    table_sketch: PhaseTime,
    writer_setup: PhaseTime,
    writer_finish: PhaseTime,
}

impl PrimaryProbe {
    pub(crate) fn new(_enabled: bool) -> Self {
        Self {
            #[cfg(feature = "checkpoint-bench")]
            enabled: _enabled,
            #[cfg(feature = "checkpoint-bench")]
            sample: PrimarySample::default(),
        }
    }

    pub(crate) fn mark(&self) -> Mark {
        #[cfg(feature = "checkpoint-bench")]
        return Mark::start(self.enabled);
        #[cfg(not(feature = "checkpoint-bench"))]
        Mark::start(false)
    }

    pub(crate) fn gathered(&mut self, _mark: Mark) {
        #[cfg(feature = "checkpoint-bench")]
        { self.sample.gather_ns += _mark.elapsed_ns(); }
    }

    pub(crate) fn wrote_page(&mut self, _mark: Mark, _bytes: u64, _cached: bool) {
        #[cfg(feature = "checkpoint-bench")]
        if self.enabled {
            self.sample.pages += 1;
            self.sample.page_bytes += _bytes;
            if _cached {
                self.sample.ipc_hits += 1;
                self.sample.ipc_hit_bytes += _bytes;
                self.sample.cached_ipc_ns += _mark.elapsed_ns();
            } else {
                self.sample.fresh_ipc_ns += _mark.elapsed_ns();
            }
        }
    }

    pub(crate) fn wrote_statistics(&mut self, _mark: Mark, _cached: bool) {
        #[cfg(feature = "checkpoint-bench")]
        { self.sample.statistics_hits += u64::from(self.enabled && _cached); self.sample.leaf_statistics_ns += _mark.elapsed_ns(); }
    }

    pub(crate) fn wrote_metadata(&mut self, _mark: Mark) {
        #[cfg(feature = "checkpoint-bench")]
        {
            self.sample.tables += 1;
            self.sample.metadata_ipc_ns += _mark.elapsed_ns();
        }
    }

    pub(crate) fn measure<T>(&mut self, _phase: PrimaryPhase, work: impl FnOnce() -> T) -> T {
        #[cfg(feature = "checkpoint-bench")]
        if self.enabled {
            let phase = match _phase {
                PrimaryPhase::Directory => &mut self.sample.page_directory,
                PrimaryPhase::MetadataEncode => &mut self.sample.metadata_encode,
                PrimaryPhase::TableSketch => &mut self.sample.table_sketch,
                PrimaryPhase::WriterSetup => &mut self.sample.writer_setup,
                PrimaryPhase::WriterFinish => &mut self.sample.writer_finish,
            };
            let started = ThreadMark::now();
            let result = work();
            phase.record(started, ThreadMark::now());
            return result;
        }
        work()
    }
}

pub(crate) struct BlockProbe {
    #[cfg(feature = "checkpoint-bench")]
    primary: Option<PrimarySample>,
    #[cfg(feature = "checkpoint-bench")]
    last_worker: Option<(WorkerWindow, PrimarySample)>,
    #[cfg(feature = "checkpoint-bench")]
    staging: PrimaryStaging,
}

#[cfg(feature = "checkpoint-bench")]
#[derive(Clone, Copy, serde::Serialize)]
struct WorkerWindow {
    started_ns: u64,
    finished_ns: u64,
}

#[cfg(feature = "checkpoint-bench")]
#[derive(Default, serde::Serialize)]
struct PrimaryStaging {
    catalog_ready_ns: u64,
    job_list_ready_ns: u64,
    blocking_submitted_ns: u64,
    worker_pool: bool,
    parallel: Option<WorkerDispatch>,
    worker_launches: Vec<WorkerLaunch>,
    buffer_handoff_wall_ns: u64,
    artefact_lookup_wall_ns: u64,
}

#[cfg_attr(feature = "checkpoint-bench", derive(serde::Serialize))]
pub(crate) struct WorkerLaunch {
    #[cfg(feature = "checkpoint-bench")]
    spawn_called_ns: u64,
    #[cfg(feature = "checkpoint-bench")]
    spawn_returned_ns: u64,
    #[cfg(feature = "checkpoint-bench")]
    started_ns: u64,
    #[cfg(feature = "checkpoint-bench")]
    first_table_ns: u64,
    #[cfg(feature = "checkpoint-bench")]
    finished_ns: u64,
}

impl WorkerLaunch {
    pub(crate) fn new(_spawn_called_ns: u64, _spawn_returned_ns: u64,
        _started_ns: u64, _first_table_ns: u64, _finished_ns: u64,
    ) -> Self {
        Self {
            #[cfg(feature = "checkpoint-bench")]
            spawn_called_ns: _spawn_called_ns,
            #[cfg(feature = "checkpoint-bench")]
            spawn_returned_ns: _spawn_returned_ns,
            #[cfg(feature = "checkpoint-bench")]
            started_ns: _started_ns,
            #[cfg(feature = "checkpoint-bench")]
            first_table_ns: _first_table_ns,
            #[cfg(feature = "checkpoint-bench")]
            finished_ns: _finished_ns,
        }
    }
}

#[cfg(feature = "checkpoint-bench")]
#[derive(serde::Serialize)]
struct WorkerDispatch {
    workers: usize,
    blocking_queue_wall_ns: u64,
    launch_wall_ns: u64,
    join_tail_wall_ns: u64,
    resume_wall_ns: u64,
}

impl BlockProbe {
    pub(crate) fn new(_enabled: bool) -> Self {
        Self {
            #[cfg(feature = "checkpoint-bench")]
            primary: _enabled.then(Default::default),
            #[cfg(feature = "checkpoint-bench")]
            last_worker: None,
            #[cfg(feature = "checkpoint-bench")]
            staging: PrimaryStaging::default(),
        }
    }

    pub(crate) fn enabled(&self) -> bool {
        #[cfg(feature = "checkpoint-bench")]
        return self.primary.is_some();
        #[cfg(not(feature = "checkpoint-bench"))]
        false
    }

    pub(crate) fn record(&mut self, _worker: PrimaryProbe, _started_ns: u64, _finished_ns: u64) {
        #[cfg(feature = "checkpoint-bench")]
        if let Some(total) = &mut self.primary {
            let sample = _worker.sample;
            total.tables += sample.tables;
            total.pages += sample.pages;
            total.ipc_hits += sample.ipc_hits;
            total.statistics_hits += sample.statistics_hits;
            total.page_bytes += sample.page_bytes;
            total.ipc_hit_bytes += sample.ipc_hit_bytes;
            total.gather_ns += sample.gather_ns;
            total.fresh_ipc_ns += sample.fresh_ipc_ns;
            total.cached_ipc_ns += sample.cached_ipc_ns;
            total.leaf_statistics_ns += sample.leaf_statistics_ns;
            total.metadata_ipc_ns += sample.metadata_ipc_ns;
            total.page_directory.merge(sample.page_directory);
            total.metadata_encode.merge(sample.metadata_encode);
            total.table_sketch.merge(sample.table_sketch);
            total.writer_setup.merge(sample.writer_setup);
            total.writer_finish.merge(sample.writer_finish);
            if self.last_worker.is_none_or(|(window, _)| window.finished_ns < _finished_ns) {
                self.last_worker = Some((WorkerWindow { started_ns: _started_ns, finished_ns: _finished_ns }, sample));
            }
        }
    }

    pub(crate) fn joined_workers(&mut self, _workers: usize, _submitted: u64, _entered: u64, _launched: u64, _joined: u64, _resumed: u64) {
        #[cfg(feature = "checkpoint-bench")]
        if let Some((last_worker, _)) = self.last_worker {
            self.staging.parallel = Some(WorkerDispatch {
                workers: _workers,
                blocking_queue_wall_ns: _entered.saturating_sub(_submitted),
                launch_wall_ns: _launched.saturating_sub(_entered),
                join_tail_wall_ns: _joined.saturating_sub(last_worker.finished_ns),
                resume_wall_ns: _resumed.saturating_sub(_joined),
            });
        }
    }

    pub(crate) fn prepared_catalog(&mut self, _finished_ns: u64) {
        #[cfg(feature = "checkpoint-bench")]
        { self.staging.catalog_ready_ns = _finished_ns; }
    }

    pub(crate) fn prepared_parallel_jobs(&mut self, _listed_ns: u64, _submitted_ns: u64, _worker_pool: bool) {
        #[cfg(feature = "checkpoint-bench")]
        {
            self.staging.job_list_ready_ns = _listed_ns;
            self.staging.blocking_submitted_ns = _submitted_ns;
            self.staging.worker_pool = _worker_pool;
        }
    }

    pub(crate) fn launched_worker(&mut self, _launch: WorkerLaunch) {
        #[cfg(feature = "checkpoint-bench")]
        if self.enabled() {
            self.staging.worker_launches.push(_launch);
        }
    }

    pub(crate) fn handed_off_buffers(&mut self, _started: Mark) {
        #[cfg(feature = "checkpoint-bench")]
        { self.staging.buffer_handoff_wall_ns = _started.elapsed_ns(); }
    }

    pub(crate) fn looked_up_artefacts(&mut self, _started: Mark) {
        #[cfg(feature = "checkpoint-bench")]
        { self.staging.artefact_lookup_wall_ns = _started.elapsed_ns(); }
    }

    pub(crate) fn emit(&self, _block: BlockIndex, _tries: usize, _primary_wall_ns: u64, _catalog_wall_ns: u64, _publish_wall_ns: u64,
        #[cfg(feature = "checkpoint-bench")] timing: Option<BuildTiming>,
    ) {
        #[cfg(feature = "checkpoint-bench")]
        if let Some(primary) = &self.primary {
            eprintln!("RTDB_CHECKPOINT_BUILD {}", serde_json::json!({
                "block": _block.0,
                "tries": _tries,
                "primary_wall_ns": _primary_wall_ns,
                "catalog_wall_ns": _catalog_wall_ns,
                "publish_wall_ns": _publish_wall_ns,
                "timing": timing,
                "page_directory_mode": page_directory_mode(),
                "primary": primary,
                "primary_staging": &self.staging,
                "last_worker": self.last_worker.map(|(_, worker)| worker),
                "last_worker_window": self.last_worker.map(|(window, _)| window),
            }));
        }
    }
}

#[derive(Default)]
pub(crate) struct CatalogProbe {
    #[cfg(feature = "checkpoint-bench")]
    sample: Option<CatalogSample>,
}

#[cfg(feature = "checkpoint-bench")]
#[derive(Default, serde::Serialize)]
struct CatalogSample {
    trie_overlay: PhaseTime,
    table_fold: PhaseTime,
    block_assembly: PhaseTime,
    table_encode_and_hash: PhaseTime,
    table_encode: PhaseTime,
    table_hash: PhaseTime,
    table_staging_wall_ns: u64,
    root_encode: PhaseTime,
}

impl CatalogProbe {
    pub(crate) fn new(_enabled: bool) -> Self {
        Self {
            #[cfg(feature = "checkpoint-bench")]
            sample: _enabled.then(CatalogSample::default),
        }
    }

    pub(crate) fn assemble(
        &mut self, prepared: &BlockPreparation, tries: &BTreeMap<TableRef, Vec<CatalogTrie>>, timestamp: Timestamp,
    ) -> Result<BTreeMap<TableRef, TableBlock>> {
        #[cfg(feature = "checkpoint-bench")]
        if let Some(sample) = &mut self.sample {
            let mut started = ThreadMark::now();
            return prepared.table_blocks_with_stages(tries, timestamp, |stage| {
                let ended = ThreadMark::now();
                let phase = match stage {
                    TableBlockStage::TrieOverlay => &mut sample.trie_overlay,
                    TableBlockStage::TableFold => &mut sample.table_fold,
                    TableBlockStage::BlockAssembly => &mut sample.block_assembly,
                };
                phase.record(started, ended);
                started = ended;
            });
        }
        prepared.table_blocks(tries, timestamp)
    }

    pub(crate) fn encode_table<T, D>(&mut self, encode: impl FnOnce() -> T, hash: impl FnOnce(&T) -> D) -> (T, D) {
        #[cfg(feature = "checkpoint-bench")]
        if let Some(sample) = &mut self.sample {
            let started = ThreadMark::now();
            let bytes = encode();
            let encoded = ThreadMark::now();
            let digest = hash(&bytes);
            let hashed = ThreadMark::now();
            sample.table_encode.record(started, encoded);
            sample.table_hash.record(encoded, hashed);
            sample.table_encode_and_hash.record(started, hashed);
            return (bytes, digest);
        }
        let bytes = encode();
        let digest = hash(&bytes);
        (bytes, digest)
    }

    pub(crate) fn encode_root<T>(&mut self, encode: impl FnOnce() -> T) -> T {
        #[cfg(feature = "checkpoint-bench")]
        if let Some(sample) = &mut self.sample {
            let started = ThreadMark::now();
            let encoded = encode();
            sample.root_encode.record(started, ThreadMark::now());
            return encoded;
        }
        encode()
    }

    pub(crate) fn staged_table(&mut self, _started: Mark) {
        #[cfg(feature = "checkpoint-bench")]
        if let Some(sample) = &mut self.sample {
            sample.table_staging_wall_ns += _started.elapsed_ns();
        }
    }

    pub(crate) fn emit(&self, _block: BlockIndex) {
        #[cfg(feature = "checkpoint-bench")]
        if let Some(sample) = &self.sample {
            eprintln!("RTDB_CHECKPOINT_CATALOG {}", serde_json::json!({ "block": _block.0, "phases": sample }));
        }
    }
}

#[cfg(feature = "checkpoint-bench")]
#[derive(Clone, Copy, Default, serde::Serialize)]
struct PhaseTime {
    wall_ns: u64,
    thread_cpu_ns: Option<u64>,
}

#[cfg(feature = "checkpoint-bench")]
impl PhaseTime {
    fn record(&mut self, start: ThreadMark, end: ThreadMark) {
        self.merge(Self {
            wall_ns: end.wall.duration_since(start.wall).as_nanos() as u64,
            thread_cpu_ns: start.cpu.zip(end.cpu).and_then(|(start, end)| end.checked_sub(start)),
        });
    }

    fn merge(&mut self, elapsed: Self) {
        if elapsed.wall_ns == 0 { return; }
        self.thread_cpu_ns = if self.wall_ns == 0 {
            elapsed.thread_cpu_ns
        } else {
            self.thread_cpu_ns.zip(elapsed.thread_cpu_ns).map(|(total, elapsed)| total + elapsed)
        };
        self.wall_ns += elapsed.wall_ns;
    }
}

#[cfg(feature = "checkpoint-bench")]
#[derive(Clone, Copy)]
struct ThreadMark {
    wall: std::time::Instant,
    cpu: Option<u64>,
}

#[cfg(feature = "checkpoint-bench")]
impl ThreadMark {
    fn now() -> Self { Self { wall: std::time::Instant::now(), cpu: thread_cpu_ns() } }
}

#[cfg(all(feature = "checkpoint-bench", any(target_os = "linux", target_os = "macos")))]
fn thread_cpu_ns() -> Option<u64> {
    let mut time = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    // clock_gettime writes to the exclusively borrowed timespec.
    if unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut time) } != 0 { return None; }
    u64::try_from(time.tv_sec).ok()?.checked_mul(1_000_000_000)?.checked_add(u64::try_from(time.tv_nsec).ok()?)
}

#[cfg(all(feature = "checkpoint-bench", not(any(target_os = "linux", target_os = "macos"))))]
fn thread_cpu_ns() -> Option<u64> { None }

#[cfg(all(test, feature = "checkpoint-bench"))]
#[test]
fn checkpoint_lifecycle_probe_uses_adjacent_boundaries_on_the_upload_clock() {
    let start = std::time::Instant::now();
    let at = |ns| Mark::from_instant(start + std::time::Duration::from_nanos(ns));
    let production = at(0);
    let l0 = at(5);
    let catalog = at(8);
    let publish = at(13);
    let published = at(21);
    assert_eq!(production.offset_of(l0), 5);
    assert_eq!(l0.offset_of(catalog) + catalog.offset_of(publish) + publish.offset_of(published), 16);
    assert_eq!(production.offset_of(l0) + l0.offset_of(published), production.offset_of(published));
    assert!(!Mark::start(false).enabled());
}

#[cfg(all(test, feature = "checkpoint-bench"))]
#[test]
fn checkpoint_catalog_probe_reports_adjacent_encode_and_hash_timings() {
    let mut probe = CatalogProbe::new(true);
    let (bytes, hash) = probe.encode_table(|| vec![11u8, 24], |bytes| bytes[0] + bytes[1]);
    assert_eq!((bytes, hash), (vec![11, 24], 35));
    let sample = probe.sample.unwrap();
    assert_eq!(sample.table_encode.wall_ns + sample.table_hash.wall_ns, sample.table_encode_and_hash.wall_ns);
}

#[cfg(all(test, feature = "checkpoint-bench"))]
#[test]
fn checkpoint_staging_probe_excludes_worker_time_from_join_tail() {
    let mut probe = BlockProbe::new(true);
    probe.prepared_catalog(1);
    probe.prepared_parallel_jobs(2, 3, false);
    probe.record(PrimaryProbe::new(true), 7, 30);
    probe.launched_worker(WorkerLaunch::new(5, 8, 7, 8, 30));
    probe.record(PrimaryProbe::new(true), 13, 25);
    probe.launched_worker(WorkerLaunch::new(9, 12, 13, 14, 25));
    probe.joined_workers(2, 3, 5, 12, 33, 35);

    let (last, _) = probe.last_worker.unwrap();
    assert_eq!((last.started_ns, last.finished_ns), (7, 30));
    let staging = serde_json::to_value(&probe.staging).unwrap();
    assert_eq!(staging["catalog_ready_ns"], 1);
    assert_eq!(staging["job_list_ready_ns"], 2);
    assert_eq!(staging["blocking_submitted_ns"], 3);
    assert_eq!(staging["worker_pool"], false);
    let workers = staging["worker_launches"].as_array().unwrap();
    assert_eq!(workers[0], serde_json::json!({
        "spawn_called_ns": 5, "spawn_returned_ns": 8, "started_ns": 7, "first_table_ns": 8, "finished_ns": 30,
    }));
    assert_eq!(workers[1], serde_json::json!({
        "spawn_called_ns": 9, "spawn_returned_ns": 12, "started_ns": 13, "first_table_ns": 14, "finished_ns": 25,
    }));
    let dispatch = probe.staging.parallel.unwrap();
    assert_eq!(dispatch.workers, 2);
    assert_eq!(dispatch.blocking_queue_wall_ns, 2);
    assert_eq!(dispatch.launch_wall_ns, 7);
    assert_eq!(dispatch.join_tail_wall_ns, 3);
    assert_eq!(dispatch.resume_wall_ns, 2);
}
