#![cfg(unix)]
#![forbid(unsafe_code)]

use std::{
    fs::{self, File},
    io::Write,
    os::unix::fs::FileExt,
    path::Path,
};

use anyhow::Result;
use rtdb_bitrot_scrubber::ScrubEvent;
use rtdb_fact_store::{
    Durability, FactWrite, StorageConfig, UnifiedStorageEngine, UnitId,
};
use rtdb_lsm_compactor::{CompactionConfig, CompactionStyle};
use rtdb_uring_shell::PAGE_SIZE;
use tempfile::tempdir;

const MODES: [Durability; 2] = [Durability::Wal, Durability::Shadow];
const PUBLIC: [u64; 4] = [0; 4];
const PRIVATE: [u64; 4] = [1, 0, 0, 1 << 63];
const ALICE: UnitId = UnitId(1);
const BOB: UnitId = UnitId(2);

fn write(key: &[u8], value: &[u8]) -> FactWrite {
    FactWrite {
        key: key.to_vec(),
        value: value.to_vec(),
        labels: PUBLIC,
        subject: None,
    }
}

fn flip(path: &Path, offset: u64) -> Result<()> {
    let file = File::options().read(true).write(true).open(path)?;
    let mut byte = [0];
    file.read_exact_at(&mut byte, offset)?;
    byte[0] ^= 0x80;
    file.write_all_at(&byte, offset)?;
    file.sync_all()?;
    Ok(())
}

#[test]
fn grouped_rows_survive_reopen_and_clearance_is_checked_on_every_hit() -> Result<()> {
    for mode in MODES {
        let dir = tempdir()?;
        let config = StorageConfig::new(dir.path().join("store.facts"), mode);
        let mut engine = UnifiedStorageEngine::open_or_create(config.clone())?;
        assert!(UnifiedStorageEngine::open_or_create(config.clone()).is_err());
        let mut group: Vec<_> = (0u8..65).map(|id| write(&[0xff, id], &[id; 300])).collect();
        group.push(write(b"same", b"first"));
        group.push(write(b"same", b"last"));
        engine.put_facts(group)?;
        let metrics = engine.commit_metrics();
        assert_eq!(
            (
                metrics.total_commits,
                metrics.total_fsyncs,
                metrics.max_batch_size
            ),
            (67, 2, 64)
        );
        assert_eq!(engine.get_fact(b"same", PUBLIC)?, Some(b"last".to_vec()));
        engine.put_fact(b"same", b"secret", PRIVATE, Some(ALICE))?;
        assert_eq!(engine.get_fact(b"same", PUBLIC)?, None);
        assert_eq!(engine.get_fact(b"same", PRIVATE)?, Some(b"secret".to_vec()));
        assert_eq!(engine.get_fact(b"same", [1, 0, 0, 0])?, None);
        assert!(engine.cache_stats().hits >= 2);
        drop(engine);

        let mut wrong = config.clone();
        wrong.mode = match mode {
            Durability::Wal => Durability::Shadow,
            Durability::Shadow => Durability::Wal,
        };
        assert!(UnifiedStorageEngine::open_or_create(wrong).is_err());
        let mut engine = UnifiedStorageEngine::open_or_create(config.clone())?;
        for id in 0u8..65 {
            assert_eq!(engine.get_fact([0xff, id], PUBLIC)?, Some(vec![id; 300]));
        }
        assert_eq!(engine.get_fact(b"same", PUBLIC)?, None);
        let report = engine.run_maintenance_tick(10)?;
        assert_eq!(report.flushed_keys, 66);
        assert_eq!(report.scrub.segments_verified, 1);
        assert_eq!(engine.checkpoint_position(), 68);
        drop(engine);
        let mut engine = UnifiedStorageEngine::open_or_create(config)?;
        assert_eq!(engine.get_fact(b"same", PRIVATE)?, Some(b"secret".to_vec()));
        assert_eq!(engine.get_fact(b"same", PUBLIC)?, None);
        assert_eq!(engine.get_fact([0xff, 66], PRIVATE)?, None);
    }
    Ok(())
}

#[test]
fn newer_denied_run_masks_public_history_before_and_after_compaction() -> Result<()> {
    for mode in MODES {
        let dir = tempdir()?;
        let mut config = StorageConfig::new(dir.path().join("levels.facts"), mode);
        config.memtable_entries = 1;
        config.compaction = CompactionConfig::new(CompactionStyle::Leveled, 1 << 20, 2, 4, 8)?;
        let mut engine = UnifiedStorageEngine::open_or_create(config.clone())?;
        engine.put_facts(vec![
            write(b"a", b"keep"),
            write(b"k", b"public"),
            write(b"z", b"end"),
        ])?;
        engine.put_fact(b"k", vec![7; 16384], PRIVATE, Some(ALICE))?;
        assert_eq!(engine.get_fact(b"k", PUBLIC)?, None);
        assert_eq!(engine.get_fact(b"k", PRIVATE)?, Some(vec![7; 16384]));
        let report = engine.run_maintenance_tick(100)?;
        assert_eq!(report.compacted_tables, 2);
        assert_eq!(report.scrub.segments_verified, 2);
        assert!(engine.run_maintenance_tick(99).is_err());
        drop(engine);

        let mut engine = UnifiedStorageEngine::open_or_create(config)?;
        assert_eq!(engine.get_fact(b"k", PUBLIC)?, None);
        assert_eq!(engine.get_fact(b"k", PRIVATE)?, Some(vec![7; 16384]));
        assert_eq!(engine.get_fact(b"a", PUBLIC)?, Some(b"keep".to_vec()));
        assert_eq!(engine.get_fact(b"z", PUBLIC)?, Some(b"end".to_vec()));
        assert_eq!(engine.get_fact(b"middle", PRIVATE)?, None);
        assert_eq!(engine.run_maintenance_tick(200)?.scrub.segments_verified, 1);
    }
    Ok(())
}

#[test]
fn erasure_retires_inline_and_external_history_without_resurrecting_old_keys() -> Result<()> {
    for mode in MODES {
        let dir = tempdir()?;
        let mut config = StorageConfig::new(dir.path().join("erase.facts"), mode);
        config.value_threshold = 16;
        let mut engine = UnifiedStorageEngine::open_or_create(config.clone())?;
        engine.put_fact(b"reassigned", b"older", PUBLIC, Some(BOB))?;
        engine.put_fact(b"gone", b"inline", PUBLIC, Some(ALICE))?;
        engine.put_fact(b"large", [5; 16], PUBLIC, Some(ALICE))?;
        engine.put_fact(b"untouched", [6; 5000], PRIVATE, Some(BOB))?;
        engine.put_fact(b"shared", [9; 2000], PUBLIC, None)?;
        assert_eq!(engine.run_maintenance_tick(1)?.flushed_keys, 5);
        engine.put_fact(b"reassigned", b"latest", PRIVATE, Some(ALICE))?;
        engine.put_fact(b"active", [3; 4096], PUBLIC, Some(ALICE))?;
        for key in [b"gone".as_slice(), b"large", b"active", b"reassigned"] {
            assert!(engine.get_fact(key, PRIVATE)?.is_some());
        }
        let segment = dir.path().join("erase.facts.d/values/00000001.vlog");
        assert!(segment.is_file());
        engine.erase_subject(ALICE)?;
        assert!(!segment.exists());
        assert_eq!(engine.cache_stats().hits + engine.cache_stats().misses, 0);
        assert_eq!(engine.get_fact(b"active", PRIVATE)?, None);
        assert_eq!(engine.get_fact(b"large", PRIVATE)?, None);
        drop(engine);

        let mut engine = UnifiedStorageEngine::open_or_create(config)?;
        engine.erase_subject(ALICE)?;
        assert!(engine.erase_subject(UnitId(0)).is_err());
        assert!(engine
            .put_fact(b"new", b"small", PUBLIC, Some(ALICE))
            .is_err());
        for key in [b"gone".as_slice(), b"large", b"active", b"reassigned"] {
            assert_eq!(engine.get_fact(key, PRIVATE)?, None);
        }
        assert_eq!(engine.get_fact(b"untouched", PRIVATE)?, Some(vec![6; 5000]));
        assert_eq!(engine.get_fact(b"shared", PUBLIC)?, Some(vec![9; 2000]));
    }
    Ok(())
}

#[test]
fn torn_group_is_discarded_as_a_unit_but_a_damaged_complete_group_is_refused() -> Result<()> {
    let dir = tempdir()?;
    let config = StorageConfig::new(dir.path().join("log.facts"), Durability::Wal);
    let wal = dir.path().join("log.facts.d/0.wal");
    let mut engine = UnifiedStorageEngine::open_or_create(config.clone())?;
    engine.put_fact(b"before", b"one", PUBLIC, None)?;
    engine.put_facts(vec![write(b"a", b"two"), write(b"b", b"three")])?;
    drop(engine);
    File::options()
        .write(true)
        .open(&wal)?
        .set_len((2 * PAGE_SIZE + 17) as u64)?;
    let mut engine = UnifiedStorageEngine::open_or_create(config.clone())?;
    assert_eq!(fs::metadata(&wal)?.len(), PAGE_SIZE as u64);
    assert_eq!(engine.get_fact(b"before", PUBLIC)?, Some(b"one".to_vec()));
    assert_eq!(engine.get_fact(b"a", PUBLIC)?, None);
    assert_eq!(engine.get_fact(b"b", PUBLIC)?, None);
    engine.put_fact(b"after", b"four", PUBLIC, None)?;
    drop(engine);
    flip(&wal, PAGE_SIZE as u64 + 20)?;
    assert!(UnifiedStorageEngine::open_or_create(config).is_err());
    assert_eq!(fs::metadata(wal)?.len(), 2 * PAGE_SIZE as u64);
    Ok(())
}

#[test]
fn shadow_recovers_the_previous_root_after_a_torn_superblock() -> Result<()> {
    let dir = tempdir()?;
    let config = StorageConfig::new(dir.path().join("shadow.facts"), Durability::Shadow);
    let mut engine = UnifiedStorageEngine::open_or_create(config.clone())?;
    engine.put_facts((0u8..12).map(|id| write(&[id], &[id; 900])).collect())?;
    engine.put_fact([7], b"replacement", PUBLIC, None)?;
    drop(engine);
    assert!(!dir.path().join("shadow.facts.d/0.wal").exists());
    flip(&dir.path().join("shadow.facts.d/0.pages"), 0)?;
    let mut engine = UnifiedStorageEngine::open_or_create(config.clone())?;
    assert_eq!(engine.get_fact([7], PUBLIC)?, Some(vec![7; 900]));
    engine.put_fact(b"next", b"value", PUBLIC, None)?;
    drop(engine);
    let mut engine = UnifiedStorageEngine::open_or_create(config)?;
    assert_eq!(engine.get_fact(b"next", PUBLIC)?, Some(b"value".to_vec()));
    assert_eq!(engine.get_fact([11], PUBLIC)?, Some(vec![11; 900]));
    Ok(())
}

#[test]
fn pruning_skips_damaged_media_but_scrubbing_reads_it_even_on_a_cache_hit() -> Result<()> {
    let dir = tempdir()?;
    let mut config = StorageConfig::new(dir.path().join("health.facts"), Durability::Wal);
    config.memtable_entries = 1;
    let mut engine = UnifiedStorageEngine::open_or_create(config.clone())?;
    engine.put_fact(b"secret", b"payload", PRIVATE, None)?;
    assert_eq!(
        engine.get_fact(b"secret", PRIVATE)?,
        Some(b"payload".to_vec())
    );
    flip(&dir.path().join("health.facts.d/1.sst"), 0)?;
    assert_eq!(
        engine.get_fact(b"secret", PRIVATE)?,
        Some(b"payload".to_vec())
    );
    let report = engine.run_maintenance_tick(1)?;
    assert_eq!(report.scrub.unrecoverable_count, 1);
    assert!(report
        .scrub
        .events
        .contains(&ScrubEvent::CorruptSegmentDetected { segment_id: 1 }));
    drop(engine);

    let mut engine = UnifiedStorageEngine::open_or_create(config)?;
    assert_eq!(engine.get_fact(b"elsewhere", PRIVATE)?, None);
    assert_eq!(engine.get_fact(b"secret", PUBLIC)?, None);
    assert!(engine.get_fact(b"secret", PRIVATE).is_err());
    Ok(())
}

#[test]
fn invalid_group_is_refused_before_any_append_and_checkpoint_damage_is_fatal() -> Result<()> {
    let dir = tempdir()?;
    let config = StorageConfig::new(dir.path().join("empty.facts"), Durability::Wal);
    let mut engine = UnifiedStorageEngine::open_or_create(config.clone())?;
    assert!(engine
        .put_facts(vec![write(b"valid", b"one"), write(&[0; 1025], b"two")])
        .is_err());
    assert_eq!(engine.commit_metrics().total_commits, 0);
    assert_eq!(engine.get_fact(b"valid", PUBLIC)?, None);
    engine.put_fact([0xff; 1024], [0; 1023], PUBLIC, None)?;
    drop(engine);
    let mut file = File::options()
        .append(true)
        .open(dir.path().join("empty.facts.d/0.wal"))?;
    file.write_all(b"short")?;
    drop(file);
    let mut engine = UnifiedStorageEngine::open_or_create(config.clone())?;
    assert_eq!(engine.get_fact([0xff; 1024], PUBLIC)?, Some(vec![0; 1023]));
    drop(engine);
    flip(&config.path, PAGE_SIZE as u64)?;
    assert!(UnifiedStorageEngine::open_or_create(config).is_err());
    Ok(())
}

#[test]
fn rejects_damage_to_the_checkpoint_before_retiring_files() -> Result<()> {
    for mode in MODES {
        let dir = tempdir()?;
        let config = StorageConfig::new(dir.path().join("store.facts"), mode);
        let mut store = UnifiedStorageEngine::open_or_create(config.clone())?;
        store.put_facts(vec![write(b"k", b"v")])?;
        let _report = store.run_maintenance_tick(1)?;
        drop(store);
        let original = fs::read(&config.path)?;
        let pending = dir.path().join("store.facts.d/pending");
        fs::write(&pending, b"unfinished")?;
        flip(&config.path, 0)?;
        assert!(UnifiedStorageEngine::open_or_create(config.clone()).is_err());
        assert!(pending.exists());
        fs::write(&config.path, original)?;
        let mut reopened = UnifiedStorageEngine::open_or_create(config)?;
        assert_eq!(reopened.checkpoint_position(), 1);
        assert_eq!(reopened.get_fact(b"k", PUBLIC)?, Some(b"v".to_vec()));
        assert!(!pending.exists());
    }
    Ok(())
}
