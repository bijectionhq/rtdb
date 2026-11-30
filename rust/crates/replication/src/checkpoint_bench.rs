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

    pub(crate) fn emit_replica_append(self, _block: BlockIndex) {
        #[cfg(feature = "checkpoint-bench")]
        eprintln!("RTDB_CHECKPOINT_APPEND {}", serde_json::json!({
            "block": _block.0, "replica_append_ns": self.elapsed_ns(),
        }));
    }
}

#[derive(Default)]
pub(crate) struct PrimaryProbe {
    #[cfg(feature = "checkpoint-bench")]
    enabled: bool,
    #[cfg(feature = "checkpoint-bench")]
    sample: PrimarySample,
}

#[derive(Clone, Copy)]
pub(crate) enum PrimaryMetadataPhase { Directory, Encode }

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

    pub(crate) fn metadata<T>(&mut self, _phase: PrimaryMetadataPhase, work: impl FnOnce() -> T) -> T {
        #[cfg(feature = "checkpoint-bench")]
        if self.enabled {
            let phase = match _phase {
                PrimaryMetadataPhase::Directory => &mut self.sample.page_directory,
                PrimaryMetadataPhase::Encode => &mut self.sample.metadata_encode,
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
    last_worker: Option<(u64, PrimarySample)>,
}

impl BlockProbe {
    pub(crate) fn new(_enabled: bool) -> Self {
        Self {
            #[cfg(feature = "checkpoint-bench")]
            primary: _enabled.then(Default::default),
            #[cfg(feature = "checkpoint-bench")]
            last_worker: None,
        }
    }

    pub(crate) fn enabled(&self) -> bool {
        #[cfg(feature = "checkpoint-bench")]
        return self.primary.is_some();
        #[cfg(not(feature = "checkpoint-bench"))]
        false
    }

    pub(crate) fn record(&mut self, _worker: PrimaryProbe, _finished_ns: u64) {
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
            if self.last_worker.is_none_or(|(finish, _)| finish < _finished_ns) {
                self.last_worker = Some((_finished_ns, sample));
            }
        }
    }

    pub(crate) fn emit(&self, _block: BlockIndex, _tries: usize, _primary_wall_ns: u64, _catalog_wall_ns: u64, _publish_wall_ns: u64) {
        #[cfg(feature = "checkpoint-bench")]
        if let Some(primary) = &self.primary {
            eprintln!("RTDB_CHECKPOINT_BUILD {}", serde_json::json!({
                "block": _block.0,
                "tries": _tries,
                "primary_wall_ns": _primary_wall_ns,
                "catalog_wall_ns": _catalog_wall_ns,
                "publish_wall_ns": _publish_wall_ns,
                "page_directory_mode": page_directory_mode(),
                "primary": primary,
                "last_worker": self.last_worker.map(|(_, worker)| worker),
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
    table_staging_wall_ns: u64,
    root_encode: PhaseTime,
}

#[derive(Clone, Copy)]
pub(crate) enum CatalogEncoding { Table, Root }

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

    pub(crate) fn encode<T>(&mut self, _encoding: CatalogEncoding, encode: impl FnOnce() -> T) -> T {
        #[cfg(feature = "checkpoint-bench")]
        if let Some(sample) = &mut self.sample {
            let phase = match _encoding {
                CatalogEncoding::Table => &mut sample.table_encode_and_hash,
                CatalogEncoding::Root => &mut sample.root_encode,
            };
            let started = ThreadMark::now();
            let encoded = encode();
            phase.record(started, ThreadMark::now());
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
