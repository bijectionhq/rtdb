//! Immutable runs. Selection is by fact sequence, never by file number:
//! a newly compacted file can contain older facts than an untouched run.

use std::{
    cmp::Reverse,
    collections::BTreeMap,
    fs::{self, File},
    io::Write,
    slice,
};

use anyhow::{ensure, Context, Result};
use rtdb_bitrot_scrubber::{BitrotScrubber, RepairSource, ScrubMedia};
use rtdb_lsm_compactor::{
    pick_next_compaction, CompactionConfig, FileMeta, KeyVersion, Level, VersionEdit,
};
use rtdb_sstable::{SstBuilder, SstReader};
use crate::sha256_bytes;
use rtdb_zone_maps::{prune_blocks, BlockZoneMap, Column, ZonePredicate};
use serde::{Deserialize, Serialize};

use crate::{
    checkpoint::{Catalog, Directory},
    decode, Labels, Row, Rows,
};

#[derive(Serialize, Deserialize)]
pub(crate) struct Summary {
    pub zone: BlockZoneMap,
    digest: [u8; 32],
}

pub(crate) fn zone(number: u64, rows: &Rows) -> Result<BlockZoneMap> {
    let labels: Vec<_> = rows.values().map(|row| row.labels).collect();
    let keys: Vec<_> = rows.keys().map(|key| Some(key.as_slice())).collect();
    BlockZoneMap::from_columns(number, &labels, [("key", Column::Bytes(&keys))])
}

pub(crate) fn candidate(zone: &BlockZoneMap, pred: &ZonePredicate, clearance: Labels) -> bool {
    !prune_blocks(slice::from_ref(zone), pred, clearance)
        .scan_blocks
        .is_empty()
}

impl Catalog {
    pub fn lookup(
        &self,
        dir: &Directory,
        key: &[u8],
        pred: &ZonePredicate,
        clearance: Labels,
    ) -> Result<Option<Row>> {
        let version = self.log.version();
        // A denied row can shadow a public one. Where ranges overlap, only
        // prune by key, then apply clearance to the winning sequence.
        let overlaps = version.files().filter(|f| f.contains(key)).take(2).count() > 1;
        let mask = if overlaps { [u64::MAX; 4] } else { clearance };
        let mut winner: Option<Row> = None;
        for (&number, summary) in &self.inventory.tables {
            if !candidate(&summary.zone, pred, mask) {
                continue;
            }
            let bytes = summary.read(dir, number)?;
            let reader = SstReader::open(&bytes)?;
            // get probes the blocked Bloom filter before seeking a data block.
            if let Some(value) = reader.get(key)? {
                let row: Row = decode(value)?;
                if winner
                    .as_ref()
                    .is_none_or(|old| row.sequence > old.sequence)
                {
                    winner = Some(row);
                }
            }
        }
        Ok(winner)
    }

    pub fn flush(
        &mut self,
        dir: &Directory,
        rows: &Rows,
        scrubber: &mut BitrotScrubber,
    ) -> Result<()> {
        let number = self.log.version().next_file_num();
        let (file, summary) = write(dir, number, Level::L0, rows)?;
        scrubber.register_segment(number, summary.digest, file.size_bytes, 0)?;
        self.log
            .append(self.log.version().edit([VersionEdit::AddFile(file)]))?;
        self.inventory.tables.insert(number, summary);
        Ok(())
    }

    pub fn compact(&mut self, dir: &Directory, config: &CompactionConfig) -> Result<usize> {
        let version = self.log.version();
        let Some(plan) = pick_next_compaction(version, config) else {
            return Ok(0);
        };
        let mut groups: BTreeMap<Vec<u8>, Vec<KeyVersion<Row>>> = BTreeMap::new();
        for meta in plan.inputs() {
            self.scan(dir, meta, |key, row| {
                groups.entry(key).or_default().push(KeyVersion {
                    sequence: row.sequence,
                    value: Some(row),
                });
            })?;
        }
        let mut merged = Rows::new();
        for (key, mut entries) in groups {
            entries.sort_unstable_by_key(|entry| Reverse(entry.sequence));
            plan.compact_key(&key, &mut entries, u64::MAX)?;
            if let Some(row) = entries.into_iter().next().and_then(|entry| entry.value) {
                merged.insert(key, row);
            }
        }
        let number = version.next_file_num();
        let (output, summary) = write(dir, number, plan.output_level(), &merged)?;
        let inputs: Vec<_> = plan.inputs().iter().map(|f| f.number).collect();
        let edit = plan.finish(vec![output])?;
        self.log.append(edit)?;
        for id in &inputs {
            self.inventory.tables.remove(id);
        }
        self.inventory.tables.insert(number, summary);
        Ok(inputs.len())
    }

    fn scan(
        &self,
        dir: &Directory,
        meta: &FileMeta,
        mut visit: impl FnMut(Vec<u8>, Row),
    ) -> Result<()> {
        let summary = self
            .inventory
            .tables
            .get(&meta.number)
            .context("missing table")?;
        let bytes = summary.read(dir, meta.number)?;
        let reader = SstReader::open(&bytes)?;
        let mut end = meta.largest.clone();
        end.push(0); // range is half-open, including the exact largest key.
        for item in reader.range(meta.smallest.as_slice()..end.as_slice()) {
            let (key, row) = item?;
            visit(key, decode(row)?);
        }
        Ok(())
    }

    /// Erasure needs the newest row for every key *before* removing subjects.
    /// Rebuild without superseded entries or old compaction cursor keys.
    pub fn rebuild(&mut self, dir: &Directory, mut rows: Rows) -> Result<()> {
        let version = self.log.version();
        let next = version.next_file_num();
        for meta in version.files() {
            self.scan(dir, meta, |key, row| {
                if rows.get(&key).is_none_or(|old| row.sequence > old.sequence) {
                    rows.insert(key, row);
                }
            })?;
        }
        rows.retain(|_, row| !self.inventory.erased.contains(&row.unit));
        self.inventory.tables.clear();
        self.log = rtdb_lsm_compactor::ManifestLog::replay(std::io::Cursor::default())?;
        let edit = if rows.is_empty() {
            VersionEdit::NextFileNum(next)
        } else {
            let (meta, summary) = write(dir, next, Level::L1, &rows)?;
            self.inventory.tables.insert(next, summary);
            VersionEdit::AddFile(meta)
        };
        self.log.append(self.log.version().edit([edit]))?;
        Ok(())
    }

    pub fn scrubber(&self) -> Result<BitrotScrubber> {
        let mut scrubber = BitrotScrubber::new();
        for meta in self.log.version().files() {
            let summary = self
                .inventory
                .tables
                .get(&meta.number)
                .context("missing table")?;
            scrubber.register_segment(meta.number, summary.digest, meta.size_bytes, 0)?;
        }
        Ok(scrubber)
    }
}

impl Summary {
    fn read(&self, dir: &Directory, number: u64) -> Result<Vec<u8>> {
        let bytes = fs::read(dir.table(number))?;
        ensure!(
            sha256_bytes(&bytes) == self.digest,
            "SSTable digest mismatch"
        );
        Ok(bytes)
    }
}

fn write(dir: &Directory, number: u64, level: Level, rows: &Rows) -> Result<(FileMeta, Summary)> {
    let mut builder = SstBuilder::new();
    for (key, row) in rows {
        builder.add(key, &postcard::to_stdvec(row)?)?;
    }
    let bytes = builder.finish()?;
    let meta = FileMeta {
        number,
        level,
        size_bytes: bytes.len() as u64,
        smallest: rows.first_key_value().context("empty table")?.0.clone(),
        largest: rows.last_key_value().context("empty table")?.0.clone(),
    };
    let summary = Summary {
        zone: zone(number, rows)?,
        digest: sha256_bytes(&bytes),
    };
    let mut file = crate::checkpoint::open_private(
        &dir.table(number),
        File::options().write(true).create_new(true),
    )?;
    file.write_all(&bytes)?;
    file.sync_all()?;
    crate::checkpoint::sync_directory(&dir.root)?;
    Ok((meta, summary))
}

impl ScrubMedia for &Directory {
    type Error = std::io::Error;

    fn read_segment(&mut self, id: u64, len: u64) -> std::io::Result<Vec<u8>> {
        let path = self.table(id);
        if fs::metadata(&path)?.len() != len {
            return Err(std::io::ErrorKind::InvalidData.into());
        }
        fs::read(path)
    }

    fn write_repaired_segment(&mut self, _: u64, _: &[u8]) -> std::io::Result<()> {
        Err(std::io::ErrorKind::Unsupported.into())
    }
}

/// A single local copy provides detection alone. Never bless damaged bytes
/// by deriving the reference digest from the copy under examination.
pub(crate) struct NoReplica;

impl RepairSource for NoReplica {
    type Error = ();

    fn fetch_verified_replacement(&mut self, _: u64, _: [u8; 32], _: u64) -> Result<Vec<u8>, ()> {
        Err(())
    }
}
