#![forbid(unsafe_code)]

use std::{
    collections::BTreeMap,
    env,
    fs::{self, File},
    io::{self, Read, Seek, SeekFrom, Write},
    path::PathBuf,
    process,
    sync::atomic::{AtomicUsize, Ordering},
};

use anyhow::{bail, Context, Result};
use rtdb_vlog::{
    Config, GcStats, LiveChecker, Relocation, StoredValue, UnitId, ValueKey, ValueLog, ValuePtr,
};
use sha2::{Digest, Sha256};

struct Directory(PathBuf);

impl Directory {
    fn new() -> io::Result<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        loop {
            let id = NEXT.fetch_add(1, Ordering::Relaxed);
            let path = env::temp_dir().join(format!("rtdb-vlog-{}-{id}", process::id()));
            match fs::create_dir(&path) {
                Ok(()) => return Ok(Self(path)),
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(err) => return Err(err),
            }
        }
    }

    fn segment(&self, ptr: ValuePtr) -> PathBuf {
        self.0.join(format!("{:08x}.vlog", ptr.segment_id))
    }

    fn bytes(&self, segments_only: bool) -> io::Result<u64> {
        let mut total = 0;
        for entry in fs::read_dir(&self.0)? {
            let entry = entry?;
            if !segments_only || entry.path().extension().is_some_and(|ext| ext == "vlog") {
                total += entry.metadata()?.len();
            }
        }
        Ok(total)
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn key(unit: u64, number: u32) -> ValueKey {
    ValueKey {
        unit: UnitId(unit),
        key: number.to_be_bytes().to_vec(),
    }
}

fn pointer(value: StoredValue) -> Result<ValuePtr> {
    match value {
        StoredValue::Pointer(ptr) => Ok(ptr),
        StoredValue::Inline(_) => bail!("expected a separated value"),
    }
}

fn payload(number: u32, replacement: bool, len: usize) -> Vec<u8> {
    let mut value = vec![if replacement { 0x55 } else { 0xaa }; len];
    value[..4].copy_from_slice(&number.to_le_bytes());
    value
}

fn overwrite_workload(original_len: usize, replacement_len: usize) -> Result<()> {
    let dir = Directory::new()?;
    // Ten records per segment fills more segments than the open file budget.
    // Keeping every fifth key forces a rewrite of every original segment.
    let config = Config {
        segment_bytes: 10 * (72 + 4 + original_len as u64),
        stale_ratio_threshold: 0.7,
        ..Config::default()
    };
    let mut log = ValueLog::open(&dir.0, config)?;
    let mut index = BTreeMap::new();
    for n in 0..1000 {
        let k = key(1, n);
        index.insert(k.clone(), log.append(&k, &payload(n, false, original_len))?);
    }
    log.sync()?;
    let original_bytes = dir.bytes(true)?;
    for n in (0..1000).filter(|n| n % 5 != 0) {
        let k = key(1, n);
        index.insert(
            k.clone(),
            log.append(&k, &payload(n, true, replacement_len))?,
        );
    }
    log.sync()?;
    let before = dir.bytes(false)?;
    let before_segments = dir.bytes(true)?;
    let last_head = index
        .lookup(&key(1, 999))?
        .context("inline overwrite")?
        .segment_id;
    let stats = log.collect_stale_segments(&mut index)?;
    let after = dir.bytes(false)?;
    assert_eq!(stats.retired_segments, 100);
    assert_eq!(stats.relocated_records, 200);
    assert_eq!(stats.bytes_rewritten * 5, original_bytes);
    assert_eq!(stats.bytes_reclaimed, before_segments - dir.bytes(true)?);
    assert_eq!(stats.bytes_reclaimed * 5, original_bytes * 4);
    if original_len != replacement_len {
        // Count every file, including the manifest and the replacement values.
        assert!((before - after) * 10 > before * 7);
    } else {
        assert_eq!(dir.bytes(true)?, original_bytes);
    }

    drop(log);
    let mut log = ValueLog::open(&dir.0, config)?;
    assert_eq!(index.len(), 1000);
    for n in 0..1000 {
        let k = key(1, n);
        let replaced = n % 5 != 0;
        let len = if replaced {
            replacement_len
        } else {
            original_len
        };
        let expected = payload(n, replaced, len);
        let ptr = index.lookup(&k)?.context("missing live pointer")?;
        assert_eq!(ptr.segment_id > last_head, !replaced);
        let digest: [u8; 32] = Sha256::digest(&expected).into();
        assert_eq!(ptr.value_sha256, digest);
        let actual = log.read(&k, ptr)?;
        assert_eq!(Sha256::digest(&actual), Sha256::digest(&expected));
        assert_eq!(actual, expected);
    }
    assert_eq!(log.collect_stale_segments(&mut index)?, GcStats::default());
    Ok(())
}

#[test]
fn eighty_percent_overwritten_reclaims_over_seventy_percent_of_all_bytes() -> Result<()> {
    overwrite_workload(16 * 1024, 2 * 1024)
}

#[test]
fn equal_size_overwrites_reclaim_eighty_percent_of_the_original_generation() -> Result<()> {
    overwrite_workload(1024, 1024)
}

#[test]
fn inline_boundary_exact_pointer_and_strict_byte_ratio() -> Result<()> {
    let dir = Directory::new()?;
    let mut log = ValueLog::open(&dir.0, Config::default())?;
    let a = key(1, 1);
    let b = key(2, 1);
    let inline = log.append(&a, &[1; 1023])?;
    assert_eq!(inline, StoredValue::Inline(vec![1; 1023]));
    assert_eq!(dir.bytes(true)?, 0);
    let old = pointer(log.append(&a, &[1; 1024])?)?;
    let newest = log.append(&a, &[1; 1024])?;
    let current = pointer(newest.clone())?;
    assert_ne!(old, current);
    assert_eq!(old.value_sha256, current.value_sha256);
    let mut index = BTreeMap::from([(a.clone(), newest)]);
    log.sync()?;
    assert_eq!(log.collect_stale_segments(&mut index)?, GcStats::default());
    assert_eq!(index.lookup(&a)?, Some(current));

    // This unit is 50% stale by count, but over 75% stale by bytes.
    let c = key(2, 2);
    log.append(&b, &[2; 4096])?;
    index.insert(b.clone(), log.append(&b, b"inline")?);
    let small = log.append(&c, &[3; 1024])?;
    index.insert(c.clone(), small);
    let stats = log.collect_stale_segments(&mut index)?;
    assert_eq!(stats.retired_segments, 1);
    assert_eq!(stats.relocated_records, 1);
    let moved = index.lookup(&c)?.context("lost surviving record")?;
    assert_eq!(log.read(&c, moved)?, vec![3; 1024]);
    assert_eq!(index.lookup(&a)?, Some(current));
    index.insert(a.clone(), inline);
    let dead = log.collect_stale_segments(&mut index)?;
    assert_eq!(dead.relocated_records, 0);
    assert_eq!(dead.retired_segments, 1);
    assert!(log.read(&a, current).is_err());
    Ok(())
}

struct FailingBatch {
    index: BTreeMap<ValueKey, StoredValue>,
    commit_before_error: bool,
    calls: usize,
}

impl LiveChecker for FailingBatch {
    fn lookup(&self, key: &ValueKey) -> Result<Option<ValuePtr>> {
        self.index.lookup(key)
    }

    fn replace_batch(&mut self, moves: &[Relocation]) -> Result<()> {
        self.calls += 1;
        assert_eq!(moves.len(), 2);
        assert_ne!(moves[0].old.segment_id, moves[1].old.segment_id);
        if self.commit_before_error {
            self.index.replace_batch(moves)?;
        }
        bail!("lost index commit response")
    }
}

#[test]
fn ambiguous_batch_keeps_both_generations_until_retry() -> Result<()> {
    for commit_before_error in [false, true] {
        let dir = Directory::new()?;
        let config = Config {
            stale_ratio_threshold: 0.4,
            ..Config::default()
        };
        let mut log = ValueLog::open(&dir.0, config)?;
        let mut checker = FailingBatch {
            index: BTreeMap::new(),
            commit_before_error,
            calls: 0,
        };
        for unit in [1, 2] {
            let k = key(unit, 1);
            log.append(&k, &[0; 1024])?;
            checker.index.insert(k.clone(), log.append(&k, &[1; 1024])?);
        }
        log.sync()?;
        let old = checker.index.clone();
        assert!(log.collect_stale_segments(&mut checker).is_err());
        assert_eq!(checker.calls, 1);
        drop(log);

        let mut log = ValueLog::open(&dir.0, config)?;
        for k in old.keys() {
            let ptr = checker.lookup(k)?.context("missing pointer")?;
            assert_eq!(Some(ptr) != old.lookup(k)?, commit_before_error);
            assert_eq!(log.read(k, ptr)?, vec![1; 1024]);
        }
        log.collect_stale_segments(&mut checker.index)?;
        assert_eq!(dir.bytes(true)?, 2 * (72 + 4 + 1024));
        for k in old.keys() {
            let ptr = checker.lookup(k)?.context("missing pointer after retry")?;
            assert_eq!(log.read(k, ptr)?, vec![1; 1024]);
        }
    }
    Ok(())
}

#[test]
fn erased_units_are_zeroed_before_unlink_and_stay_closed() -> Result<()> {
    let dir = Directory::new()?;
    let config = Config {
        segment_bytes: 1024,
        stale_ratio_threshold: 1.0,
        ..Config::default()
    };
    let mut log = ValueLog::open(&dir.0, config)?;
    let a = key(1, 1);
    let b = key(2, 1);
    let first = pointer(log.append(&a, &[1; 1024])?)?;
    let other = pointer(log.append(&b, &[2; 1024])?)?;
    log.sync()?;
    let second = pointer(log.append(&a, &[3; 1024])?)?;
    let mut handles = [
        File::open(dir.segment(first))?,
        File::open(dir.segment(second))?,
    ];
    log.erase_unit(a.unit)?;
    log.erase_unit(a.unit)?;
    log.erase_unit(UnitId(3))?;
    for (file, ptr) in handles.iter_mut().zip([first, second]) {
        assert!(!dir.segment(ptr).exists());
        assert!(log.read(&a, ptr).is_err());
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        assert_eq!(bytes, vec![0; 72 + 4 + 1024]);
    }
    assert_eq!(log.read(&b, other)?, vec![2; 1024]);
    drop(log);

    // Reproduce a crash after the closure became durable but before wiping.
    fs::write(dir.segment(first), [0x55; 512])?;
    let mut orphan = File::open(dir.segment(first))?;
    let mut log = ValueLog::open(&dir.0, config)?;
    assert!(!dir.segment(first).exists());
    let mut bytes = Vec::new();
    orphan.read_to_end(&mut bytes)?;
    assert_eq!(bytes, vec![0; 512]);
    assert!(log.append(&a, b"inline").is_err());
    assert!(log.append(&key(3, 1), &[1; 1024]).is_err());
    assert_eq!(log.read(&b, other)?, vec![2; 1024]);
    let next = pointer(log.append(&b, &[4; 1024])?)?;
    assert!(next.segment_id > second.segment_id);
    Ok(())
}

#[test]
fn torn_header_and_payload_recover_only_the_synced_prefix() -> Result<()> {
    for tail_bytes in [3, 72 + 2, 72 + 4 + 1023] {
        let dir = Directory::new()?;
        let config = Config::default();
        let k = key(1, 1);
        let mut log = ValueLog::open(&dir.0, config)?;
        let first = pointer(log.append(&k, &[7; 1024])?)?;
        log.sync()?;
        let tail = pointer(log.append(&k, &[8; 1024])?)?;
        let orphan = pointer(log.append(&key(2, 1), &[9; 1024])?)?;
        drop(log);
        let path = dir.segment(first);
        File::options()
            .write(true)
            .open(&path)?
            .set_len(tail.offset + tail_bytes)?;

        let mut log = ValueLog::open(&dir.0, config)?;
        assert_eq!(fs::metadata(&path)?.len(), tail.offset);
        assert!(!dir.segment(orphan).exists());
        assert_eq!(log.read(&k, first)?, vec![7; 1024]);
        assert!(log.read(&k, tail).is_err());
        let next = pointer(log.append(&k, &[6; 1024])?)?;
        assert_eq!(next.offset, tail.offset);
        assert!(log.read(&k, tail).is_err());
        log.sync()?;
        drop(log);
        let log = ValueLog::open(&dir.0, config)?;
        assert_eq!(log.read(&k, next)?, vec![6; 1024]);
        drop(log);

        // A missing byte inside the durable prefix is corruption.
        File::options()
            .write(true)
            .open(&path)?
            .set_len(fs::metadata(&path)?.len() - 1)?;
        assert!(ValueLog::open(&dir.0, config).is_err());
    }
    Ok(())
}

#[test]
fn damaged_values_and_forged_pointers_never_reach_the_index() -> Result<()> {
    let dir = Directory::new()?;
    let mut log = ValueLog::open(&dir.0, Config::default())?;
    let k = key(1, 1);
    log.append(&k, &[1; 4096])?;
    let ptr = pointer(log.append(&k, &[2; 1024])?)?;
    log.sync()?;
    assert!(log.read(&key(2, 1), ptr).is_err());
    assert!(log.read(&key(1, 2), ptr).is_err());
    assert!(log.read(&k, ValuePtr { len: 1, ..ptr }).is_err());
    assert!(log
        .read(
            &k,
            ValuePtr {
                offset: u64::MAX,
                ..ptr
            }
        )
        .is_err());
    assert!(log
        .read(
            &k,
            ValuePtr {
                value_sha256: [0; 32],
                ..ptr
            }
        )
        .is_err());

    let mut file = File::options().write(true).open(dir.segment(ptr))?;
    file.seek(SeekFrom::End(-1))?;
    file.write_all(&[0])?;
    assert!(log.read(&k, ptr).is_err());
    let mut index = BTreeMap::from([(k.clone(), StoredValue::Pointer(ptr))]);
    assert!(log.collect_stale_segments(&mut index).is_err());
    assert_eq!(index.lookup(&k)?, Some(ptr));
    assert!(dir.segment(ptr).exists());
    Ok(())
}

#[test]
fn damaged_metadata_cannot_turn_a_live_key_into_garbage() -> Result<()> {
    let dir = Directory::new()?;
    let config = Config::default();
    let mut log = ValueLog::open(&dir.0, config)?;
    let k = key(1, 1);
    let ptr = pointer(log.append(&k, &[2; 1024])?)?;
    log.sync()?;
    drop(log);

    fs::write(dir.0.join("MANIFEST.tmp"), b"incomplete")?;
    let mut log = ValueLog::open(&dir.0, config)?;
    assert_eq!(log.read(&k, ptr)?, vec![2; 1024]);
    let mut file = File::options().write(true).open(dir.segment(ptr))?;
    file.seek(SeekFrom::Start(ptr.offset + 72))?;
    file.write_all(&[0xff])?;
    let mut index = BTreeMap::from([(k.clone(), StoredValue::Pointer(ptr))]);
    assert!(log.collect_stale_segments(&mut index).is_err());
    assert_eq!(index.lookup(&k)?, Some(ptr));
    assert!(dir.segment(ptr).exists());
    drop(log);

    let manifest = dir.0.join("MANIFEST");
    let mut bytes = fs::read(&manifest)?;
    bytes[0] ^= 1;
    fs::write(manifest, bytes)?;
    assert!(ValueLog::open(&dir.0, config).is_err());
    assert!(dir.segment(ptr).exists());
    Ok(())
}
