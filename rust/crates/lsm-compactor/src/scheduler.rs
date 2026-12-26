//! Deterministic compaction plans against a single immutable manifest version.

use crate::{EditBatch, Error, FileMeta, Level, Result, Version, VersionEdit};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CompactionStyle {
    Leveled,
    Universal,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WriteStall {
    Normal,
    Slowdown,
    HardStop,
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
        if l0_target_bytes == 0 || trigger < 2 || trigger > slowdown_at || slowdown_at >= stop_at {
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
        let factor = match level {
            Level::L0 => 1,
            Level::L1 => 10,
            Level::L2 => 100,
        };
        u128::from(self.l0_target_bytes) * factor
    }

    pub fn write_stall(&self, version: &Version) -> WriteStall {
        self.stall_for_count(version.level(Level::L0).count())
    }

    fn stall_for_count(&self, count: usize) -> WriteStall {
        if count >= self.stop_at {
            WriteStall::HardStop
        } else if count >= self.slowdown_at {
            WriteStall::Slowdown
        } else {
            WriteStall::Normal
        }
    }
}

fn total_bytes<'a>(files: impl Iterator<Item = &'a FileMeta>) -> u128 {
    files.map(|file| u128::from(file.size_bytes)).sum()
}

/// A stalled writer never prevents the compaction that would unblock it.
pub fn pick_next_compaction<'a>(
    version: &'a Version,
    config: &CompactionConfig,
) -> Option<Compaction<'a>> {
    let mut l0: Vec<_> = version.level(Level::L0).collect();
    let stalled = config.stall_for_count(l0.len()) != WriteStall::Normal;
    let l1_target = config.target_bytes(Level::L1);
    if !stalled && total_bytes(version.level(Level::L1)) >= l1_target {
        return pick_range(version, Level::L1, Level::L2);
    }

    let bytes = total_bytes(l0.iter().copied());
    match config.style {
        CompactionStyle::Leveled => {
            if l0.len() < config.trigger && bytes < config.target_bytes(Level::L0) {
                return None;
            }
            pick_range(version, Level::L0, Level::L1)
        },
        CompactionStyle::Universal => {
            // Small runs merge in L0. A major merge crosses every intervening level.
            if bytes >= l1_target {
                return pick_range(version, Level::L0, Level::L2);
            }
            l0.sort_unstable_by_key(|file| (file.size_bytes, file.number));
            let tier = l0.windows(config.trigger).find(|runs| {
                runs.first().zip(runs.last()).is_some_and(|(small, large)| {
                    large.size_bytes <= small.size_bytes.saturating_mul(2)
                })
            });
            let runs = match tier {
                Some(runs) => runs,
                None if stalled => l0.get(..config.trigger)?,
                None => return None,
            };
            Compaction::new(version, Level::L0, Level::L0, runs.to_vec())
        },
    }
}

// Among the source files, pick the first one strictly past the cursor, wrapping
// once. A sweep in start-key order finds its whole connected component, even
// when a destination file bridges several otherwise disjoint source files.
fn pick_range(version: &Version, from: Level, to: Level) -> Option<Compaction<'_>> {
    let mut files: Vec<_> = version
        .files()
        .filter(|file| (from..=to).contains(&file.level))
        .collect();
    files.sort_unstable_by(|a, b| {
        a.smallest
            .cmp(&b.smallest)
            .then_with(|| a.number.cmp(&b.number))
    });
    let cursor = version.compaction_pointer(from);
    let mut sources = files.iter().copied().filter(|file| file.level == from);
    let first = sources.next()?;
    let seed = std::iter::once(first)
        .chain(sources)
        .find(|file| cursor.is_none_or(|key| file.smallest.as_slice() > key))
        .unwrap_or(first);

    let mut inputs = Vec::new();
    let mut end: Option<&[u8]> = None;
    let mut selected = false;
    for file in files {
        if end.is_some_and(|key| key < file.smallest.as_slice()) {
            if selected {
                break;
            }
            inputs.clear();
            end = None;
        }
        selected |= file.number == seed.number;
        end = end.max(Some(file.largest.as_slice()));
        inputs.push(file);
    }
    Compaction::new(version, from, to, inputs)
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

    /// Supply all input entries for the key, in strictly decreasing sequence order.
    /// Use u64::MAX when no snapshot is pinned.
    pub fn compact_key<V>(
        &self,
        key: &[u8],
        entries: &mut Vec<KeyVersion<V>>,
        oldest_snapshot: u64,
    ) -> Result<()> {
        // Cross-level plans cover a connected range. A size tier can have gaps.
        if key < self.smallest
            || key > self.largest
            || (self.from == self.to && !self.inputs.iter().any(|file| file.contains(key)))
            || entries
                .iter()
                .zip(entries.iter().skip(1))
                .any(|(newer, older)| newer.sequence <= older.sequence)
        {
            return Err(Error::InvalidCompaction(
                "key outside inputs or unordered versions",
            ));
        }
        let Some((index, visible)) = entries
            .iter()
            .enumerate()
            .find(|(_, entry)| entry.sequence <= oldest_snapshot)
        else {
            return Ok(());
        };

        // File numbers alone cannot prove an outside run contains only newer entries.
        let drop_marker = visible.value.is_none()
            && self.to == Level::L2
            && !self.outside_l0.iter().any(|file| file.contains(key));
        entries.truncate(if drop_marker { index } else { index + 1 });
        Ok(())
    }

    /// Turn the completed merge into one conditional MANIFEST replacement.
    pub fn finish(self, outputs: Vec<FileMeta>) -> Result<EditBatch> {
        if (outputs.is_empty() && self.to != Level::L2)
            || (self.to == Level::L0 && outputs.len() != 1)
            || outputs.iter().any(|file| {
                file.level != self.to
                    || file.smallest.as_slice() < self.smallest
                    || file.largest.as_slice() > self.largest
            })
        {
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
