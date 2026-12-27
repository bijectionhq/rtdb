//! Deterministic compaction plans against a single immutable manifest version.

#![allow(unexpected_cfgs)]

use crate::{EditBatch, Error, FileMeta, Level, Result, Version, VersionEdit};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod scheduler_step;
use scheduler_step::Sweep;
pub use scheduler_step::WriteStall;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CompactionStyle {
    Leveled,
    Universal,
}

#[derive(Clone, Copy, Debug)]
pub struct CompactionConfig {
    style: CompactionStyle,
    l0_target_bytes: u64,
    trigger: usize,
    slowdown_at: usize,
    stop_at: usize,
}

impl Default for CompactionConfig {
    fn default() -> Self {
        Self {
            style: CompactionStyle::Leveled,
            l0_target_bytes: 4 * 1024 * 1024,
            trigger: 4,
            slowdown_at: 12,
            stop_at: 20,
        }
    }
}

impl CompactionConfig {
    pub fn new(
        style: CompactionStyle,
        l0_target_bytes: u64,
        trigger: usize,
        slowdown_at: usize,
        stop_at: usize,
    ) -> Result<Self> {
        if !scheduler_step::thresholds_agree(l0_target_bytes, trigger, slowdown_at, stop_at) {
            return Err(Error::InvalidCompaction("invalid size or L0 thresholds"));
        }
        Ok(Self {
            style,
            l0_target_bytes,
            trigger,
            slowdown_at,
            stop_at,
        })
    }

    pub fn target_bytes(&self, level: Level) -> u128 {
        scheduler_step::target_of(self.l0_target_bytes, level as u8)
    }

    pub fn write_stall(&self, version: &Version) -> WriteStall {
        self.stall_for_count(version.level(Level::L0).count())
    }

    fn stall_for_count(&self, count: usize) -> WriteStall {
        scheduler_step::stall_of(count, self.slowdown_at, self.stop_at)
    }
}

fn total_bytes<'a>(files: impl Iterator<Item = &'a FileMeta>) -> u128 {
    files.fold(0, |total, file| scheduler_step::with_file(total, file.size_bytes))
}

/// A stalled writer never prevents the compaction that would unblock it.
pub fn pick_next_compaction<'a>(
    version: &'a Version,
    config: &CompactionConfig,
) -> Option<Compaction<'a>> {
    let l0: Vec<_> = version.level(Level::L0).collect();
    let stalled = config.stall_for_count(l0.len()) != WriteStall::Normal;
    let l1_target = config.target_bytes(Level::L1);
    if !stalled && scheduler_step::is_full(total_bytes(version.level(Level::L1)), l1_target) {
        return pick_range(version, Level::L1, Level::L2);
    }
    match config.style {
        CompactionStyle::Leveled => pick_leveled(version, config, &l0),
        CompactionStyle::Universal => pick_universal(version, config, l0, stalled),
    }
}

fn pick_leveled<'a>(
    version: &'a Version,
    config: &CompactionConfig,
    l0: &[&'a FileMeta],
) -> Option<Compaction<'a>> {
    let bytes = total_bytes(l0.iter().copied());
    let target = config.target_bytes(Level::L0);
    if scheduler_step::may_wait(l0.len(), config.trigger, bytes, target) {
        return None;
    }
    pick_range(version, Level::L0, Level::L1)
}

fn pick_universal<'a>(
    version: &'a Version,
    config: &CompactionConfig,
    mut l0: Vec<&'a FileMeta>,
    stalled: bool,
) -> Option<Compaction<'a>> {
    // Small runs merge in L0. A major merge crosses every intervening level.
    let bytes = total_bytes(l0.iter().copied());
    if scheduler_step::is_full(bytes, config.target_bytes(Level::L1)) {
        return pick_range(version, Level::L0, Level::L2);
    }
    l0.sort_unstable_by_key(|file| (file.size_bytes, file.number));
    let runs = match l0.windows(config.trigger).find(|runs| is_tier(runs)) {
        Some(runs) => runs,
        None if stalled => l0.get(..config.trigger)?,
        None => return None,
    };
    Compaction::new(version, Level::L0, Level::L0, runs.to_vec())
}

/// Whether some runs in size order are of one tier.
fn is_tier(runs: &[&FileMeta]) -> bool {
    runs.first()
        .zip(runs.last())
        .is_some_and(|(small, large)| scheduler_step::is_one_tier(small.size_bytes, large.size_bytes))
}

// Among the source files, pick the first one strictly past the cursor, wrapping
// once. A sweep in start-key order finds its whole connected component, even
// when a destination file bridges several otherwise disjoint source files.
fn pick_range(version: &Version, from: Level, to: Level) -> Option<Compaction<'_>> {
    let files = sorted_files(version, from, to);
    let seed = seed_of(&files, from, version.compaction_pointer(from))?.number;
    Compaction::new(version, from, to, component(files, seed))
}

fn sorted_files(version: &Version, from: Level, to: Level) -> Vec<&FileMeta> {
    let mut files: Vec<_> = version
        .files()
        .filter(|file| (from..=to).contains(&file.level))
        .collect();
    files.sort_unstable_by(|a, b| {
        a.smallest
            .cmp(&b.smallest)
            .then_with(|| a.number.cmp(&b.number))
    });
    files
}

fn seed_of<'a>(
    files: &[&'a FileMeta],
    from: Level,
    cursor: Option<&[u8]>,
) -> Option<&'a FileMeta> {
    let mut sources = files.iter().copied().filter(|file| file.level == from);
    let first = sources.next()?;
    let seed = std::iter::once(first)
        .chain(sources)
        .find(|file| cursor.is_none_or(|key| file.smallest.as_slice() > key))
        .unwrap_or(first);
    Some(seed)
}

/// The files that hang together with the seed, from files in key order.
fn component(files: Vec<&FileMeta>, seed: u64) -> Vec<&FileMeta> {
    let mut inputs = Vec::new();
    let mut end: Option<&[u8]> = None;
    let mut selected = false;
    for file in files {
        let gap = end.is_some_and(|key| key < file.smallest.as_slice());
        match scheduler_step::sweep(gap, selected) {
            Sweep::Extend => {},
            Sweep::Restart => {
                inputs.clear();
                end = None;
            },
            Sweep::Stop => break,
        }
        selected |= file.number == seed;
        end = end.max(Some(file.largest.as_slice()));
        inputs.push(file);
    }
    inputs
}

/// One entry in a newest-first group for a user key. None denotes a deletion.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct KeyVersion<V> {
    pub sequence: u64,
    pub value: Option<V>,
}

/// Inputs and bounds borrow the exact version used to make the decision.
#[derive(Debug)]
pub struct Compaction<'a> {
    version: &'a Version,
    from: Level,
    to: Level,
    inputs: Vec<&'a FileMeta>,
    outside_l0: Vec<&'a FileMeta>,
    smallest: &'a [u8],
    largest: &'a [u8],
}

impl<'a> Compaction<'a> {
    fn new(
        version: &'a Version,
        from: Level,
        to: Level,
        inputs: Vec<&'a FileMeta>,
    ) -> Option<Self> {
        let smallest = inputs
            .iter()
            .copied()
            .map(|file| file.smallest.as_slice())
            .min()?;
        let largest = inputs
            .iter()
            .copied()
            .map(|file| file.largest.as_slice())
            .max()?;
        // Only L1 -> L2 can leave a file covering the same key outside a
        // bottommost merge. Do this scan once, before visiting individual keys.
        let outside_l0 = if from == Level::L1 {
            version
                .level(Level::L0)
                .filter(|file| {
                    file.smallest.as_slice() <= largest && smallest <= file.largest.as_slice()
                })
                .collect()
        } else {
            Vec::new()
        };
        Some(Self {
            version,
            from,
            to,
            inputs,
            outside_l0,
            smallest,
            largest,
        })
    }

    pub fn inputs(&self) -> &[&'a FileMeta] {
        &self.inputs
    }

    pub fn output_level(&self) -> Level {
        self.to
    }

    pub fn key_range(&self) -> (&[u8], &[u8]) {
        (self.smallest, self.largest)
    }

    /// Whether an input holds the key. Cross-level plans cover a connected range. A size tier can have gaps.
    fn holds(&self, key: &[u8]) -> bool {
        self.from != self.to || self.inputs.iter().any(|file| file.contains(key))
    }

    fn admits_versions<V>(&self, key: &[u8], entries: &[KeyVersion<V>]) -> bool {
        let ordered = entries
            .iter()
            .zip(entries.iter().skip(1))
            .all(|(newer, older)| scheduler_step::descends(newer.sequence, older.sequence));
        scheduler_step::admits_key(key < self.smallest, key > self.largest, self.holds(key), ordered)
    }

    /// Supply all input entries for the key, in strictly decreasing sequence order.
    /// Use u64::MAX when no snapshot is pinned.
    pub fn compact_key<V>(
        &self,
        key: &[u8],
        entries: &mut Vec<KeyVersion<V>>,
        oldest_snapshot: u64,
    ) -> Result<()> {
        if !self.admits_versions(key, entries) {
            return Err(Error::InvalidCompaction(
                "key outside inputs or unordered versions",
            ));
        }
        let Some((index, visible)) = entries
            .iter()
            .enumerate()
            .find(|(_, entry)| scheduler_step::is_visible(entry.sequence, oldest_snapshot))
        else {
            return Ok(());
        };

        // File numbers alone cannot prove an outside run contains only newer entries.
        let deleted = visible.value.is_none();
        let shadowed = deleted && self.outside_l0.iter().any(|file| file.contains(key));
        let dropped = scheduler_step::drops_marker(deleted, self.to == Level::L2, shadowed);
        entries.truncate(scheduler_step::kept(index, dropped));
        Ok(())
    }

    fn admits_outputs(&self, outputs: &[FileMeta]) -> bool {
        scheduler_step::may_end_in(outputs.len(), self.to == Level::L2, self.to == Level::L0)
            && outputs.iter().all(|file| {
                scheduler_step::admits_output(
                    file.level == self.to,
                    file.smallest.as_slice() < self.smallest,
                    file.largest.as_slice() > self.largest,
                )
            })
    }

    /// Turn the completed merge into one conditional MANIFEST replacement.
    pub fn finish(self, outputs: Vec<FileMeta>) -> Result<EditBatch> {
        if !self.admits_outputs(&outputs) {
            return Err(Error::InvalidCompaction(
                "invalid output level, count or range",
            ));
        }
        let mut edits: Vec<_> = self
            .inputs
            .iter()
            .map(|file| VersionEdit::RemoveFile {
                level: file.level,
                number: file.number,
            })
            .collect();
        edits.extend(outputs.into_iter().map(VersionEdit::AddFile));
        if self.from != self.to {
            edits.push(VersionEdit::CompactionPointer {
                level: self.from,
                key: self.largest.to_vec(),
            });
        }
        Ok(self.version.edit(edits))
    }
}
