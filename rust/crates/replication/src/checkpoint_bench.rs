use rtdb_types::BlockIndex;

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
                "primary": primary,
                "last_worker": self.last_worker.map(|(_, worker)| worker),
            }));
        }
    }
}
