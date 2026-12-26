#![forbid(unsafe_code)]

use std::io::{self, Cursor, Read, Seek, SeekFrom, Write};

use anyhow::{Context, Result};
use rtdb_lsm_compactor::{
    pick_next_compaction, Compaction, CompactionConfig, CompactionStyle, Error, FileMeta,
    KeyVersion, Level, ManifestLog, ManifestStorage, Version, VersionEdit, WriteStall,
};
use CompactionStyle::{Leveled, Universal};
use Level::{L0, L1, L2};
use VersionEdit::{AddFile, CompactionPointer, NextFileNum, RemoveFile};
use WriteStall::{HardStop, Normal, Slowdown};

type MemoryLog = ManifestLog<Cursor<Vec<u8>>>;

fn file(number: u64, level: Level, size_bytes: u64, lo: u8, hi: u8) -> FileMeta {
    FileMeta {
        number,
        level,
        size_bytes,
        smallest: vec![lo],
        largest: vec![hi],
    }
}

fn manifest(files: impl IntoIterator<Item = FileMeta>) -> Result<MemoryLog> {
    let mut log = ManifestLog::replay(Cursor::new(Vec::new()))?;
    log.append(log.version().edit(files.into_iter().map(AddFile)))?;
    Ok(log)
}

fn numbers(plan: &Compaction<'_>) -> Vec<u64> {
    plan.inputs().iter().map(|file| file.number).collect()
}

// Model a lossless table rewrite and use the exact same edit path as recovery.
fn merge(log: &mut MemoryLog, config: &CompactionConfig) -> Result<Level> {
    let plan = pick_next_compaction(log.version(), config).context("expected compaction")?;
    let level = plan.output_level();
    let (lo, hi) = plan.key_range();
    let output = FileMeta {
        number: log.version().next_file_num(),
        level,
        size_bytes: plan.inputs().iter().map(|file| file.size_bytes).sum(),
        smallest: lo.to_vec(),
        largest: hi.to_vec(),
    };
    let batch = plan.finish(vec![output])?;
    log.append(batch)?;
    Ok(level)
}

#[test]
fn fifty_flushes_compact_through_both_levels_and_replay_exactly() -> Result<()> {
    let config = CompactionConfig::new(Leveled, 10, 4, 6, 12)?;
    assert_eq!(config.target_bytes(L0), 10);
    assert_eq!(config.target_bytes(L1), 100);
    assert_eq!(config.target_bytes(L2), 1000);

    let mut log = MemoryLog::replay(Cursor::default())?;
    for index in 0..50u8 {
        let start = (index % 10) * 10;
        let flush = file(u64::from(index) + 1, L0, 10, start, start + 4);
        log.append(log.version().edit([AddFile(flush)]))?;
    }
    assert_eq!(config.write_stall(log.version()), HardStop);
    let mut promotions = Vec::new();
    for _ in 0..20 {
        if pick_next_compaction(log.version(), &config).is_none() {
            break;
        }
        promotions.push(merge(&mut log, &config)?);
    }
    let version = log.version();
    assert!(pick_next_compaction(version, &config).is_none());
    assert_eq!(promotions.iter().filter(|&&level| level == L1).count(), 10);
    assert_eq!(promotions.iter().filter(|&&level| level == L2).count(), 9);
    assert_eq!(version.level(L0).count(), 0);
    assert_eq!(version.level(L1).count(), 1);
    assert_eq!(version.level(L2).count(), 9);
    assert_eq!(config.write_stall(version), Normal);
    for group in 0..10u8 {
        let start = group * 10;
        let mut covers = version.files().filter(|file| file.contains(&[start]));
        let table = covers.next().context("lost key range")?;
        assert_eq!(table.largest, [start + 4]);
        assert_eq!(table.size_bytes, 50);
        assert!(covers.next().is_none());
    }
    assert_eq!(version.next_file_num(), 70);
    assert_eq!(version.revision(), 69);
    let expected = version.clone();
    let recovered = MemoryLog::replay(log.into_storage())?;
    assert_eq!(recovered.version(), &expected);
    Ok(())
}

#[test]
fn write_stalls_start_at_each_cap_and_clear_as_l0_drains() -> Result<()> {
    assert!(CompactionConfig::new(Leveled, 0, 2, 3, 5).is_err());
    assert!(CompactionConfig::new(Universal, 10, 4, 3, 5).is_err());
    assert!(CompactionConfig::new(Universal, 10, 2, 5, 5).is_err());
    let config = CompactionConfig::new(Leveled, 100, 2, 3, 5)?;
    let mut log = manifest([file(1, L0, 1, 1, 1)])?;
    assert!(pick_next_compaction(log.version(), &config).is_none());
    for (key, state) in [(2, Normal), (3, Slowdown), (4, Slowdown), (5, HardStop)] {
        let flush = file(u64::from(key), L0, 1, key, key);
        log.append(log.version().edit([AddFile(flush)]))?;
        assert_eq!(config.write_stall(log.version()), state);
    }
    for state in [Slowdown, Slowdown, Normal] {
        assert_eq!(merge(&mut log, &config)?, L1);
        assert_eq!(config.write_stall(log.version()), state);
    }
    Ok(())
}

#[test]
fn inclusive_transitive_overlap_cursor_wrap_and_stale_plan() -> Result<()> {
    let config = CompactionConfig::new(Leveled, 100, 2, 8, 12)?;
    let mut log = manifest([
        file(1, L0, 1, 2, 3),
        file(2, L0, 1, 3, 5),
        file(3, L1, 1, 5, 7),
        file(4, L0, 1, 6, 8),
        file(5, L1, 1, 8, 10),
        file(6, L0, 1, 12, 14),
        file(7, L2, 1, 6, 8),
        file(8, L1, 1, 1, 1),
    ])?;
    let plan = pick_next_compaction(log.version(), &config).context("first range")?;
    assert_eq!(numbers(&plan), [1, 2, 3, 4, 5]);
    assert_eq!(plan.key_range(), ([2].as_slice(), [10].as_slice()));
    assert!(plan.finish(vec![file(9, L1, 5, 1, 10)]).is_err());
    merge(&mut log, &config)?;
    assert_eq!(log.version().compaction_pointer(L0), Some([10].as_slice()));
    log.append(log.version().edit([AddFile(file(10, L0, 1, 0, 0))]))?;
    let plan = pick_next_compaction(log.version(), &config).context("past cursor")?;
    assert_eq!(numbers(&plan), [6]);
    let stale = plan.finish(vec![file(11, L1, 1, 12, 14)])?;
    log.append(log.version().edit([AddFile(file(11, L0, 1, 0, 0))]))?;
    assert!(matches!(log.append(stale), Err(Error::StaleEdit { .. })));
    merge(&mut log, &config)?;
    let recovered = MemoryLog::replay(log.into_storage())?;
    let plan = pick_next_compaction(recovered.version(), &config).context("wrapped cursor")?;
    assert_eq!(numbers(&plan), [10, 11]);
    Ok(())
}

#[test]
fn universal_tiers_similar_runs_and_forces_progress_under_pressure() -> Result<()> {
    let config = CompactionConfig::new(Universal, 100, 2, 5, 7)?;
    let mut log = manifest([
        file(1, L0, 1, 1, 2),
        file(2, L0, 12, 2, 5),
        file(3, L0, 10, 3, 6),
        file(4, L0, 100, 2, 8),
    ])?;
    let plan = pick_next_compaction(log.version(), &config).context("size tier")?;
    assert_eq!(numbers(&plan), [3, 2]);
    assert_eq!(merge(&mut log, &config)?, L0);
    assert!(pick_next_compaction(log.version(), &config).is_none());
    let pressured = CompactionConfig::new(Universal, 100, 2, 3, 4)?;
    assert_eq!(pressured.write_stall(log.version()), Slowdown);
    let plan = pick_next_compaction(log.version(), &pressured).context("forced tier")?;
    assert_eq!(numbers(&plan), [1, 5]);
    merge(&mut log, &pressured)?;
    assert_eq!(pressured.write_stall(log.version()), Normal);
    Ok(())
}

#[test]
fn universal_major_merge_includes_intervening_levels_and_can_remove_every_key() -> Result<()> {
    let config = CompactionConfig::new(Universal, 10, 2, 5, 7)?;
    let mut log = manifest([
        file(1, L0, 100, 1, 2),
        file(2, L1, 10, 2, 3),
        file(3, L2, 10, 3, 4),
        file(4, L0, 1, 4, 5),
        file(5, L2, 1, 7, 8),
    ])?;
    let plan = pick_next_compaction(log.version(), &config).context("major merge")?;
    assert_eq!(numbers(&plan), [1, 2, 3, 4]);
    assert_eq!(plan.output_level(), L2);
    let mut entries = history();
    plan.compact_key(&[4], &mut entries, u64::MAX)?;
    assert!(entries.is_empty());
    let batch = plan.finish(Vec::new())?;
    log.append(batch)?;
    assert_eq!(
        log.version().files().collect::<Vec<_>>(),
        [&file(5, L2, 1, 7, 8)]
    );
    Ok(())
}

fn history() -> Vec<KeyVersion<u8>> {
    vec![
        KeyVersion {
            sequence: 10,
            value: None,
        },
        KeyVersion {
            sequence: 7,
            value: Some(42),
        },
        KeyVersion {
            sequence: 3,
            value: Some(24),
        },
    ]
}

#[test]
fn reclamation_requires_the_bottom_snapshot_floor_and_full_key_coverage() -> Result<()> {
    let config = CompactionConfig::new(Leveled, 10, 2, 3, 5)?;
    let mut log = manifest([file(1, L0, 100, 1, 4), file(2, L2, 1, 1, 4)])?;
    let first = pick_next_compaction(log.version(), &config).context("L0")?;
    let mut above_bottom = history();
    first.compact_key(&[2], &mut above_bottom, u64::MAX)?;
    assert_eq!(above_bottom, &history()[..1]);
    merge(&mut log, &config)?;
    log.append(log.version().edit([AddFile(file(4, L0, 1, 1, 1))]))?;
    let plan = pick_next_compaction(log.version(), &config).context("bottom")?;
    assert_eq!(numbers(&plan), [2, 3]);

    let mut pinned = history();
    plan.compact_key(&[2], &mut pinned, 9)?;
    assert_eq!(pinned, &history()[..2]);
    let mut uncovered = history();
    plan.compact_key(&[1], &mut uncovered, u64::MAX)?;
    assert_eq!(uncovered, above_bottom);
    let mut reclaimed = history();
    plan.compact_key(&[2], &mut reclaimed, 10)?;
    assert!(reclaimed.is_empty());
    let mut unsorted = history();
    unsorted.reverse();
    assert!(plan.compact_key(&[2], &mut unsorted, u64::MAX).is_err());
    assert!(plan.compact_key(&[5], &mut history(), u64::MAX).is_err());
    Ok(())
}

#[test]
fn every_crash_prefix_recovers_an_exact_version_and_accepts_a_retry() -> Result<()> {
    let empty = Version::default();
    let mut log = MemoryLog::replay(Cursor::default())?;
    let flush = empty.edit([AddFile(file(1, L1, 25, 2, 8))]);
    log.append(flush.clone())?;
    let base = log.version().clone();
    let storage = log.into_storage();
    let boundary = storage.get_ref().len();
    let mut log = MemoryLog::replay(storage)?;
    let replace = base.edit([
        AddFile(file(2, L1, 12, 2, 4)),
        AddFile(file(3, L1, 13, 5, 8)),
        RemoveFile {
            level: L1,
            number: 1,
        },
        NextFileNum(15),
        CompactionPointer {
            level: L0,
            key: vec![8],
        },
    ]);
    log.append(replace.clone())?;
    let committed = log.version().clone();
    assert_eq!(committed.next_file_num(), 15);
    let bytes = log.into_storage().into_inner();

    for cut in 0..=bytes.len() {
        let mut recovered = MemoryLog::replay(Cursor::new(bytes[..cut].to_vec()))?;
        if cut < boundary {
            assert_eq!(recovered.version(), &empty);
            recovered.append(flush.clone())?;
        }
        if cut < bytes.len() {
            assert_eq!(recovered.version(), &base);
            recovered.append(replace.clone())?;
        }
        assert_eq!(recovered.version(), &committed);
        assert_eq!(recovered.into_storage().into_inner(), bytes, "cut {cut}");
    }
    Ok(())
}

#[test]
fn reject_tampered_lengths_contents_checksums_and_spliced_histories() -> Result<()> {
    let original = manifest([file(1, L0, 10, 1, 2)])?.into_storage();
    let boundary = original.get_ref().len();
    let mut log = MemoryLog::replay(original)?;
    log.append(log.version().edit([NextFileNum(17)]))?;
    let bytes = log.into_storage().into_inner();
    for index in 0..bytes.len() {
        let mut damaged = bytes.clone();
        damaged[index] ^= 0x40;
        assert!(
            matches!(
                MemoryLog::replay(Cursor::new(damaged)),
                Err(Error::CorruptFrame(_))
            ),
            "corruption at byte {index}"
        );
    }

    // Same revision and legal edits, but the second frame belongs to a different history.
    let mut splice = manifest([file(1, L0, 11, 1, 2)])?
        .into_storage()
        .into_inner();
    splice.extend_from_slice(&bytes[boundary..]);
    let mut duplicate = bytes.clone();
    duplicate.extend_from_slice(&bytes[boundary..]);
    for broken in [splice, duplicate, bytes[boundary..].to_vec()] {
        assert!(matches!(
            MemoryLog::replay(Cursor::new(broken)),
            Err(Error::CorruptFrame(_))
        ));
    }
    Ok(())
}

#[test]
fn rejected_batches_modify_neither_version_nor_log() -> Result<()> {
    let initial = manifest([file(1, L1, 5, 2, 6)])?
        .into_storage()
        .into_inner();
    let mut log = MemoryLog::replay(Cursor::new(initial.clone()))?;
    let base = log.version().clone();
    let remove = RemoveFile {
        level: L1,
        number: 1,
    };
    for edits in [
        vec![],
        vec![remove.clone(), AddFile(file(1, L1, 1, 2, 6))],
        vec![remove.clone(), remove.clone()],
        vec![RemoveFile {
            level: L0,
            number: 1,
        }],
        vec![remove.clone(), AddFile(file(2, L0, 1, 9, 1))],
        vec![AddFile(file(2, L0, 0, 1, 9))],
        vec![AddFile(file(2, L1, 1, 6, 9))],
        vec![AddFile(file(2, L2, 1, 1, 3)), AddFile(file(3, L2, 1, 2, 4))],
        vec![AddFile(file(2, L0, 1, 1, 3)), AddFile(file(2, L0, 1, 1, 3))],
        vec![AddFile(file(u64::MAX, L0, 1, 1, 2))],
        vec![NextFileNum(1)],
        vec![AddFile(file(2, L0, 1, 1, 3)), NextFileNum(2)],
        vec![NextFileNum(4), NextFileNum(5)],
        vec![
            remove,
            CompactionPointer {
                level: L2,
                key: vec![9],
            },
        ],
    ] {
        assert!(matches!(
            log.append(base.edit(edits)),
            Err(Error::InvalidEdit(_))
        ));
        assert_eq!(log.version(), &base);
    }
    assert_eq!(log.into_storage().into_inner(), initial);
    Ok(())
}

struct FailingStorage {
    bytes: Cursor<Vec<u8>>,
    remaining: usize,
}

impl Read for FailingStorage {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.bytes.read(buf)
    }
}

impl Seek for FailingStorage {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.bytes.seek(position)
    }
}

impl Write for FailingStorage {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let written = self.bytes.write(&buf[..buf.len().min(self.remaining)])?;
        self.remaining -= written;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl ManifestStorage for FailingStorage {
    fn truncate(&mut self, len: u64) -> io::Result<()> {
        self.bytes.truncate(len)
    }

    fn sync(&mut self) -> io::Result<()> {
        if self.bytes.get_ref().is_empty() {
            Ok(())
        } else {
            Err(io::Error::other("injected sync failure"))
        }
    }
}

#[test]
fn uncertain_write_or_barrier_failure_requires_recovery_before_reuse() -> Result<()> {
    for (remaining, recovered_revision) in [(10, 0), (usize::MAX, 1)] {
        let mut log = ManifestLog::replay(FailingStorage {
            bytes: Cursor::default(),
            remaining,
        })?;
        let batch = log.version().edit([AddFile(file(1, L0, 1, 2, 3))]);
        assert!(matches!(log.append(batch.clone()), Err(Error::Io(_))));
        assert_eq!(log.version(), &Version::default());
        assert!(matches!(log.append(batch), Err(Error::RecoveryRequired)));
        let recovered = MemoryLog::replay(log.into_storage().bytes)?;
        assert_eq!(recovered.version().revision(), recovered_revision);
    }
    Ok(())
}
