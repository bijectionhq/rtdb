//! Single-writer embedded storage for byte-keyed, labelled facts on Unix.
//! See the README for the checkpoint layout and the erasure boundary.
#![cfg(unix)]
#![forbid(unsafe_code)]
#![cfg_attr(
    not(test),
    deny(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::indexing_slicing,
        clippy::panic,
        clippy::unreachable,
        clippy::todo,
        clippy::unimplemented
    )
)]

mod checkpoint;
mod journal;
mod tables;

use std::{collections::BTreeMap, io, mem, path::PathBuf};

use anyhow::{ensure, Context, Result};
use rtdb_bitrot_scrubber::{BitrotScrubber, ScrubTickReport};
use rtdb_buffer_pool::{PoolStats, S3FifoBufferPool, PAGE_SIZE};
use rtdb_group_commit::{
    CommitTicket, FlushBatch, GroupCommitConfig, GroupCommitPipeline, PipelineMetrics,
};
use rtdb_lsm_compactor::{CompactionConfig, WriteStall};
use rtdb_vlog::{Config as LogConfig, StoredValue, ValueKey, ValueLog};
use rtdb_zone_maps::{BlockZoneMap, ZonePredicate, ZoneValue};
use serde::{de::DeserializeOwned, Deserialize, Serialize};

pub use rtdb_vlog::UnitId;

use crate::{
    checkpoint::{Catalog, Directory},
    journal::Journal,
    tables::NoReplica,
};

/// All four words use the caller's stable label vocabulary.
pub type Labels = [u64; 4];
const UNSCOPED: UnitId = UnitId(0);
const GROUP_SIZE: usize = 64;
// Leave room in both a WAL page and a standalone SST block for the key,
// sequence, labels, unit, value discriminator and length prefixes.
const MAX_KEY: usize = 1024;
const MAX_THRESHOLD: usize = 2048;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Durability {
    Wal,
    Shadow,
}

#[derive(Clone, Debug)]
pub struct StorageConfig {
    pub path: PathBuf,
    pub mode: Durability,
    /// Values of this size or larger go into the value log.
    pub value_threshold: usize,
    /// Flush after the group that reaches this many distinct active keys.
    pub memtable_entries: usize,
    pub cache_pages: usize,
    pub compaction: CompactionConfig,
    pub scrub_budget_bytes: u64,
}

impl StorageConfig {
    pub fn new(path: impl Into<PathBuf>, mode: Durability) -> Self {
        Self {
            path: path.into(),
            mode,
            value_threshold: LogConfig::default().value_threshold,
            memtable_entries: 1024,
            cache_pages: 256,
            compaction: CompactionConfig::default(),
            scrub_budget_bytes: 64 * 1024 * 1024,
        }
    }
}

pub struct FactWrite {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub labels: Labels,
    pub subject: Option<UnitId>,
}

#[derive(Debug)]
#[must_use]
pub struct MaintenanceReport {
    pub flushed_keys: usize,
    pub compacted_tables: usize,
    pub scrub: ScrubTickReport,
}

#[derive(Clone, Serialize, Deserialize)]
struct Row {
    sequence: u64,
    labels: Labels,
    unit: UnitId,
    value: StoredValue,
}

#[derive(Serialize, Deserialize)]
struct Record {
    key: Vec<u8>,
    row: Row,
}

type Rows = BTreeMap<Vec<u8>, Row>;

fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    let (value, rest) = postcard::take_from_bytes(bytes)?;
    ensure!(rest.is_empty(), "trailing bytes in storage record");
    Ok(value)
}

pub struct UnifiedStorageEngine {
    config: StorageConfig,
    catalog: Catalog,
    journal: Journal,
    values: ValueLog,
    sequence: u64,
    rows: Rows,
    active_zone: Option<BlockZoneMap>,
    shadow_pending: bool,
    cache: S3FifoBufferPool<Vec<u8>>,
    commits: GroupCommitPipeline<FactWrite>,
    scrubber: BitrotScrubber,
    now_us: u64,
    failed: bool,
    // Release the stable writer lock after the journal and value log close.
    dir: Directory,
}

impl UnifiedStorageEngine {
    pub fn open_or_create(config: StorageConfig) -> Result<Self> {
        ensure!(config.memtable_entries > 0, "empty memtable capacity");
        ensure!(
            config.value_threshold <= MAX_THRESHOLD,
            "inline threshold exceeds page limit"
        );
        let cache = S3FifoBufferPool::new(config.cache_pages)?;
        let (dir, create) = Directory::acquire(&config.path)?;
        let mut catalog = if create {
            Catalog::empty(config.mode)?
        } else {
            Catalog::open(&dir, config.mode)?
        };
        let (journal, recovered) = Journal::open(&dir, config.mode, catalog.through, create)?;
        let mut values = ValueLog::open(
            dir.root.join("values"),
            LogConfig {
                value_threshold: config.value_threshold,
                ..LogConfig::default()
            },
        )?;
        if create {
            catalog.publish(&dir, true)?;
        }
        // Repeat any interrupted erasures before serving the first read.
        for &unit in &catalog.inventory.erased {
            values.erase_unit(unit)?;
        }
        dir.retire(&catalog)?;
        let scrubber = catalog.scrubber()?;
        let mut engine = Self {
            config,
            sequence: catalog.through,
            catalog,
            journal,
            values,
            dir,
            rows: Rows::new(),
            active_zone: None,
            shadow_pending: recovered.is_none(),
            cache,
            scrubber,
            now_us: 0,
            failed: false,
            commits: GroupCommitPipeline::new(GroupCommitConfig {
                max_batch_items: GROUP_SIZE,
                max_wait_micros: 0,
                ..GroupCommitConfig::default()
            }),
        };
        if let Some(rows) = recovered {
            engine.restore(rows)?;
        }
        Ok(engine)
    }

    fn restore(&mut self, rows: Rows) -> Result<()> {
        for row in rows.values() {
            ensure!(
                row.sequence > self.catalog.through
                    && !self.catalog.inventory.erased.contains(&row.unit),
                "invalid active row"
            );
            self.sequence = self.sequence.max(row.sequence);
        }
        self.rows = rows;
        self.update_zone()
    }

    fn update_zone(&mut self) -> Result<()> {
        self.active_zone = if self.rows.is_empty() {
            None
        } else {
            Some(tables::zone(0, &self.rows)?)
        };
        Ok(())
    }

    fn ready(&mut self) -> Result<()> {
        ensure!(
            !self.failed,
            "reopen storage after an uncertain write or recovery error"
        );
        if self.shadow_pending {
            self.failed = true;
            let rows = self.journal.load_shadow()?;
            self.restore(rows)?;
            self.shadow_pending = false;
            self.failed = false;
        }
        Ok(())
    }

    /// Synchronous singleton group. Use put_facts to share barriers across writes.
    pub fn put_fact(
        &mut self,
        key: impl AsRef<[u8]>,
        value: impl AsRef<[u8]>,
        labels: Labels,
        subject: Option<UnitId>,
    ) -> Result<()> {
        self.put_facts(vec![FactWrite {
            key: key.as_ref().to_vec(),
            value: value.as_ref().to_vec(),
            labels,
            subject,
        }])
    }

    /// Validate the entire input before admission. Each sealed group is durable
    /// independently, so an I/O failure can leave a committed prefix.
    pub fn put_facts(&mut self, writes: Vec<FactWrite>) -> Result<()> {
        self.ready()?;
        for write in &writes {
            ensure!(write.key.len() <= MAX_KEY, "key exceeds storage page limit");
            ensure!(
                u32::try_from(write.value.len()).is_ok(),
                "value exceeds log record limit"
            );
            if let Some(unit) = write.subject {
                ensure!(unit != UNSCOPED, "unit zero is reserved");
                ensure!(
                    !self.catalog.inventory.erased.contains(&unit),
                    "erased subject"
                );
            }
        }
        ensure!(
            self.config
                .compaction
                .write_stall(self.catalog.log.version())
                != WriteStall::HardStop,
            "run maintenance before admitting more writes"
        );
        self.failed = true;
        for write in writes {
            let bytes = write.key.len().saturating_add(write.value.len());
            ensure!(
                self.commits.enqueue(write, bytes, self.now_us) != CommitTicket::NONE,
                "ticket exhaustion"
            );
        }
        while let Some(group) = self.commits.poll_ready_to_flush(self.now_us) {
            self.commit(group)?;
        }
        self.failed = false;
        Ok(())
    }

    fn commit(&mut self, group: FlushBatch<FactWrite>) -> Result<()> {
        let id = group.batch_id;
        let mut records = Vec::with_capacity(group.items.len());
        let mut invalidate = false;
        for write in group.items {
            self.sequence = self.sequence.checked_add(1).context("sequence exhausted")?;
            let unit = write.subject.unwrap_or(UNSCOPED);
            let key = ValueKey {
                unit,
                key: write.key,
            };
            let value = self.values.append(&key, &write.value)?;
            invalidate |= self.cache.contains(&key.key);
            records.push(Record {
                key: key.key,
                row: Row {
                    sequence: self.sequence,
                    labels: write.labels,
                    unit,
                    value,
                },
            });
        }
        self.values.sync()?;
        self.journal.stage(&records)?;
        // This private map is inaccessible until the barrier succeeds. Any
        // failure leaves the engine closed to reads as well as future writes.
        for Record { key, row } in records {
            self.rows.insert(key, row);
        }
        self.update_zone()?;
        ensure!(
            self.commits.mark_flushed(id) && self.commits.poll_ready_to_sync() == Some(id),
            "unexpected commit group"
        );
        self.journal.sync(&self.rows)?;
        ensure!(
            self.commits.mark_synced(id).last() == Some(&id.last),
            "missing durable ticket"
        );
        if invalidate {
            self.cache = S3FifoBufferPool::new(self.config.cache_pages)?;
        }
        if self.rows.len() >= self.config.memtable_entries {
            self.flush()?;
        }
        Ok(())
    }

    /// Missing and denied keys both return None. Cache entries carry the
    /// original labels and pointer, never a previous caller's access decision.
    pub fn get_fact(
        &mut self,
        key: impl AsRef<[u8]>,
        clearance: Labels,
    ) -> Result<Option<Vec<u8>>> {
        self.ready()?;
        let key = key.as_ref();
        ensure!(key.len() <= MAX_KEY, "key exceeds storage page limit");
        let owned = key.to_vec();
        let row: Row = if self.cache.contains(&owned) {
            let pin = self
                .cache
                .pin(owned, |_| Err(io::Error::other("lost resident page")))?;
            postcard::from_bytes(pin.as_slice())?
        } else {
            let pred = ZonePredicate::Eq("key".into(), ZoneValue::Bytes(owned.clone()));
            let active = self
                .active_zone
                .as_ref()
                .filter(|zone| tables::candidate(zone, &pred, [u64::MAX; 4]))
                .and_then(|_| self.rows.get(key));
            let row = match active {
                Some(row) => row.clone(),
                None => {
                    let Some(row) = self.catalog.lookup(&self.dir, key, &pred, clearance)? else {
                        return Ok(None);
                    };
                    row
                },
            };
            let _pin = self.cache.pin(owned, |_| {
                let mut page = [0; PAGE_SIZE];
                postcard::to_slice(&row, &mut page).map_err(io::Error::other)?;
                Ok(page)
            })?;
            row
        };
        if self.catalog.inventory.erased.contains(&row.unit)
            || row
                .labels
                .iter()
                .zip(clearance)
                .any(|(&need, have)| need & !have != 0)
        {
            return Ok(None);
        }
        Ok(Some(match row.value {
            StoredValue::Inline(bytes) => bytes,
            StoredValue::Pointer(ptr) => self.values.read(
                &ValueKey {
                    unit: row.unit,
                    key: key.to_vec(),
                },
                ptr,
            )?,
        }))
    }

    fn flush(&mut self) -> Result<()> {
        if !self.rows.is_empty() {
            self.catalog
                .flush(&self.dir, &self.rows, &mut self.scrubber)?;
            self.rotate()?;
        }
        Ok(())
    }

    fn rotate(&mut self) -> Result<()> {
        let (journal, _) = Journal::open(&self.dir, self.config.mode, self.sequence, true)?;
        self.catalog.through = self.sequence;
        self.catalog.publish(&self.dir, false)?;
        self.journal = journal;
        self.rows.clear();
        self.active_zone = None;
        self.dir.retire(&self.catalog)
    }

    /// Flush active rows, sweep immutable media and execute at most one plan.
    pub fn run_maintenance_tick(&mut self, now_us: u64) -> Result<MaintenanceReport> {
        self.ready()?;
        ensure!(now_us >= self.now_us, "maintenance clock regressed");
        self.now_us = now_us;
        self.failed = true;
        let flushed_keys = self.rows.len();
        self.flush()?;
        let scrub = self.scrubber.run_paced_tick(
            &mut &self.dir,
            &mut NoReplica,
            self.config.scrub_budget_bytes,
            now_us,
        );
        let mut compacted_tables = 0;
        if scrub.unrecoverable_count > 0 {
            self.cache = S3FifoBufferPool::new(self.config.cache_pages)?;
        } else {
            compacted_tables = self.catalog.compact(&self.dir, &self.config.compaction)?;
            if compacted_tables != 0 {
                self.catalog.publish(&self.dir, false)?;
                self.scrubber = self.catalog.scrubber()?;
                self.dir.retire(&self.catalog)?;
            }
        }
        self.failed = false;
        Ok(MaintenanceReport {
            flushed_keys,
            compacted_tables,
            scrub,
        })
    }

    /// Close one nonzero erasure incarnation permanently. The replacement
    /// checkpoint hides every old pointer before the value log destroys it.
    pub fn erase_subject(&mut self, subject: UnitId) -> Result<()> {
        self.ready()?;
        ensure!(subject != UNSCOPED, "unit zero is reserved");
        if self.catalog.inventory.erased.contains(&subject) {
            return Ok(());
        }
        self.failed = true;
        self.sequence = self.sequence.checked_add(1).context("sequence exhausted")?;
        self.catalog.inventory.erased.insert(subject);
        self.cache = S3FifoBufferPool::new(self.config.cache_pages)?;
        self.catalog.rebuild(&self.dir, mem::take(&mut self.rows))?;
        self.rotate()?;
        self.values.erase_unit(subject)?;
        self.scrubber = self.catalog.scrubber()?;
        self.failed = false;
        Ok(())
    }

    /// Last sequence covered by the published checkpoint, excluding its journal.
    pub fn checkpoint_position(&self) -> u64 {
        self.catalog.through
    }

    pub fn cache_stats(&self) -> PoolStats {
        self.cache.stats()
    }

    pub fn commit_metrics(&self) -> PipelineMetrics {
        self.commits.metrics()
    }
}

fn sha256_bytes(bytes: &[u8]) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    Sha256::digest(bytes).into()
}
