use std::{
    collections::BTreeMap,
    fs::File,
    io::{BufReader, Seek},
};

use anyhow::{ensure, Context, Result};

use crate::{
    manifest::{Disposal, Segment},
    record::Record,
    StoredValue, UnitId, ValueKey, ValueLog, ValuePtr,
};

mod gc_step;

use gc_step as step;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Relocation {
    pub key: ValueKey,
    pub old: ValuePtr,
    pub new: ValuePtr,
}

/// Hold a stable view of all reachable pointers for the whole collection.
/// A key must include any version needed to distinguish retained snapshots.
pub trait LiveChecker {
    /// Return None for a missing key, a tombstone or an inline value.
    fn lookup(&self, key: &ValueKey) -> Result<Option<ValuePtr>>;

    /// Compare all old pointers and replace them in one atomic, durable batch.
    /// On error the log keeps both generations, even for an ambiguous commit.
    fn replace_batch(&mut self, moves: &[Relocation]) -> Result<()>;
}

/// In-memory index for callers that need no durability across process loss.
impl LiveChecker for BTreeMap<ValueKey, StoredValue> {
    fn lookup(&self, key: &ValueKey) -> Result<Option<ValuePtr>> {
        Ok(match self.get(key) {
            Some(StoredValue::Pointer(ptr)) => Some(*ptr),
            Some(StoredValue::Inline(_)) | None => None,
        })
    }

    fn replace_batch(&mut self, moves: &[Relocation]) -> Result<()> {
        for change in moves {
            ensure!(
                self.lookup(&change.key)? == Some(change.old),
                "stale relocation"
            );
        }
        for change in moves {
            self.insert(change.key.clone(), StoredValue::Pointer(change.new));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct GcStats {
    pub retired_segments: usize,
    pub relocated_records: usize,
    /// Full encoded records, including headers and keys.
    pub bytes_rewritten: u64,
    /// Retired bytes less bytes written into fresh segments.
    pub bytes_reclaimed: u64,
}

impl ValueLog {
    /// Persist the closure before overwriting and unlinking every segment of
    /// this unit. A repeated closure is harmless, even before the first append.
    pub fn erase_unit(&mut self, unit: UnitId) -> Result<()> {
        self.ready()?;
        if !self.manifest.erased.insert(unit) {
            return Ok(());
        }
        let retired: Vec<_> = self
            .manifest
            .segments
            .iter()
            .filter_map(|(&id, s)| (s.unit == unit).then_some(id))
            .collect();
        self.retire(&retired, Disposal::Erase)
    }

    /// Scan a fixed set of segments, including partially filled heads. Only
    /// after every lookup succeeds do we start building a replacement set.
    pub fn collect_stale_segments(
        &mut self,
        live_checker: &mut impl LiveChecker,
    ) -> Result<GcStats> {
        self.ready()?;
        let mut retired = Vec::new();
        let mut survivors = Vec::new();
        let mut stats = GcStats::default();
        for (&id, &segment) in &self.manifest.segments {
            let start = survivors.len();
            let live_bytes = self.scan_segment(id, segment, live_checker, &mut survivors)?;
            let stale = step::stale_bytes(segment.len, live_bytes);
            let retires = stale as f64 / segment.len as f64 > self.config.stale_ratio_threshold;
            if retires {
                retired.push(id);
                stats.bytes_rewritten = step::tallied(stats.bytes_rewritten, live_bytes)
                    .context("rewritten byte count overflow")?;
                stats.bytes_reclaimed = step::tallied(stats.bytes_reclaimed, stale)
                    .context("reclaimed byte count overflow")?;
            }
            survivors.truncate(step::listed_survivors(start, survivors.len(), retires));
        }
        if !step::has_work(retired.len()) {
            return Ok(stats);
        }

        let moves = self.rewrite(survivors)?;
        if step::has_work(moves.len()) {
            self.sync()?;
            live_checker.replace_batch(&moves)?;
        }
        self.retire(&retired, Disposal::Reclaim)?;
        stats.retired_segments = retired.len();
        stats.relocated_records = moves.len();
        Ok(stats)
    }

    /// Adds the live records of one segment to `survivors`, and returns their
    /// bytes with headers and keys.
    fn scan_segment(
        &self,
        id: u32,
        segment: Segment,
        live_checker: &impl LiveChecker,
        survivors: &mut Vec<Record>,
    ) -> Result<u64> {
        let file = File::open(self.directory.path(id))?;
        ensure!(
            step::has_stated_length(file.metadata()?.len(), segment.len),
            "unexpected segment length"
        );
        let mut input = BufReader::new(file);
        let mut live_bytes = 0;
        let mut offset = 0;
        while step::reads_on(offset, segment.len) {
            let record = Record::read(&mut input, id, segment, offset)?;
            let end = record.end;
            Seek::seek_relative(&mut input, i64::from(record.ptr.len))?;
            if live_checker.lookup(&record.key)? == Some(record.ptr) {
                live_bytes = step::with_live(live_bytes, offset, end);
                survivors.push(record);
            }
            offset = end;
        }
        Ok(live_bytes)
    }

    /// Appends every survivor to a fresh segment.
    fn rewrite(&mut self, survivors: Vec<Record>) -> Result<Vec<Relocation>> {
        // Even a partly filled input head must never receive relocated bytes.
        for record in &survivors {
            self.heads.remove(&record.key.unit);
        }
        let mut moves = Vec::with_capacity(survivors.len());
        for record in survivors {
            let value = self.read(&record.key, record.ptr)?;
            let new = self.append_record(&record.key, &value, record.ptr.value_sha256)?;
            moves.push(Relocation {
                key: record.key,
                old: record.ptr,
                new,
            });
        }
        Ok(moves)
    }
}
