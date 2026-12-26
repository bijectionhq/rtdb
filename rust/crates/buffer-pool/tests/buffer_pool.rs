#![forbid(unsafe_code)]

use std::{io, ptr, sync::Barrier, thread};

use rtdb_buffer_pool::{Page, PagePin, PoolError, PoolStats, S3FifoBufferPool, PAGE_SIZE};

type Pool = S3FifoBufferPool<u64>;

fn page(key: u64) -> Page {
    let mut bytes = [0; PAGE_SIZE];
    for chunk in bytes.chunks_exact_mut(8) {
        chunk.copy_from_slice(&key.to_le_bytes());
    }
    bytes
}

fn read(pool: &Pool, key: u64) -> Result<PagePin, PoolError> {
    pool.pin(key, |&k| Ok(page(k)))
}

#[test]
fn hot_index_survives_ten_thousand_one_touch_pages() -> Result<(), PoolError> {
    let pool = Pool::new(128)?;
    for _ in 0..8 {
        for key in 0..64 {
            drop(read(&pool, key)?);
        }
    }
    assert_eq!(pool.stats().pinned_frames, 0);

    for key in 64..10_064 {
        let pin = read(&pool, key)?;
        assert_eq!(*pin, page(key));
    }

    // Count before touching any hot page again. A reload cannot hide a miss.
    let before = pool.stats();
    let survivors = (0..64).filter(|key| pool.contains(key)).count();
    assert!(
        survivors * 10 > 64 * 9,
        "only {survivors} hot pages survived"
    );
    assert_eq!(pool.stats(), before);
    assert_eq!(before.hits, 7 * 64);
    assert_eq!(before.misses, 10_064);
    assert_eq!(before.evictions, 10_064 - 128);
    assert_eq!(before.scan_bypasses, before.evictions);
    assert_eq!(before.pinned_frames, 0);
    Ok(())
}

#[test]
fn only_the_last_guard_releases_a_frame() -> Result<(), PoolError> {
    let pool = Pool::new(2)?;
    assert_eq!(pool.stats(), PoolStats::default());
    let first = read(&pool, 1)?;
    let other = read(&pool, 2)?;
    let second = pool.pin(1, |_| panic!("a hit must not call the loader"))?;
    assert!(ptr::eq(&*first, &*second));
    assert_eq!(pool.stats().pinned_frames, 2);
    drop(first);
    assert!(matches!(
        pool.pin(3, |_| panic!("no frame is available")),
        Err(PoolError::AllFramesPinned)
    ));
    assert_eq!(pool.stats().evictions, 0);
    drop(other);

    for key in 3..103 {
        drop(read(&pool, key)?);
        assert!(pool.contains(&1));
    }
    assert_eq!(*second, page(1));
    let held = read(&pool, 103)?;
    let address = second.as_ptr();
    drop(second);
    assert_eq!(pool.stats().pinned_frames, 1);
    let replacement = read(&pool, 104)?;
    assert_eq!(address, replacement.as_ptr());
    assert!(!pool.contains(&1));
    assert_eq!(*held, page(103));
    Ok(())
}

#[test]
fn full_main_prefers_the_more_frequent_challenger() -> Result<(), PoolError> {
    let pool = Pool::new(2)?;
    for _ in 0..5 {
        drop(read(&pool, 1)?);
    }
    drop(read(&pool, 2)?);
    drop(read(&pool, 3)?); // 1 graduates to Main, 2 goes to Ghost.
    assert!(!pool.contains(&2));
    drop(read(&pool, 2)?); // A weak ghost hit loses to 1 and stays in Small.
    assert!(pool.contains(&1));
    assert!(!pool.contains(&3));

    for _ in 0..6 {
        drop(read(&pool, 2)?);
    }
    drop(read(&pool, 4)?); // Small now wins the frequency comparison.
    assert!(!pool.contains(&1));
    assert!(pool.contains(&2));
    assert_eq!(pool.stats().scan_bypasses, 2);
    Ok(())
}

#[test]
fn ghost_hits_skip_small_until_the_ring_wraps() -> Result<(), PoolError> {
    let pool = Pool::new(3)?;
    for key in 1..=7 {
        drop(read(&pool, key)?);
    }
    // Ghost holds 2, 3 and 4. The older 1 must repeat probation.
    drop(read(&pool, 1)?);
    drop(read(&pool, 4)?);
    for key in 8..=20 {
        drop(read(&pool, key)?);
    }
    assert!(!pool.contains(&1));
    assert!(pool.contains(&4));
    Ok(())
}

#[test]
fn saturated_main_credits_and_pinned_queues_still_allow_progress() -> Result<(), PoolError> {
    let pool = Pool::new(3)?;
    for _ in 0..12 {
        drop(read(&pool, 1)?);
    }
    for _ in 0..4 {
        drop(read(&pool, 2)?);
    }
    let small = read(&pool, 3)?;
    // Both Main pages have three credits. FIFO breaks the tie once spent.
    let replacement = read(&pool, 4)?;
    assert!(!pool.contains(&1));
    assert!(pool.contains(&2));
    drop(small);
    let main = read(&pool, 2)?;
    drop(read(&pool, 5)?);
    assert!(!pool.contains(&3));
    assert_eq!(*main, page(2));
    assert_eq!(*replacement, page(4));
    Ok(())
}

#[test]
fn pinned_main_head_is_skipped_when_small_is_pinned() -> Result<(), PoolError> {
    let pool = Pool::new(3)?;
    for key in [1, 1, 2, 2, 3] {
        drop(read(&pool, key)?);
    }
    let small = read(&pool, 4)?; // Promote 1 and 2, then evict 3.
    let head = read(&pool, 1)?;
    let next = read(&pool, 5)?;
    assert!(!pool.contains(&2));
    assert!(pool.contains(&1));
    assert_eq!(*head, page(1));
    assert_eq!(*small, page(4));
    assert_eq!(*next, page(5));
    Ok(())
}

#[test]
fn failed_load_and_late_pin_preserve_the_resident() -> Result<(), PoolError> {
    assert!(matches!(Pool::new(0), Err(PoolError::InvalidCapacity)));
    let pool = Pool::new(1)?;
    drop(read(&pool, 1)?);
    assert!(matches!(
        pool.pin(2, |_| Err(io::Error::other("read failed"))),
        Err(PoolError::Load(_))
    ));
    assert!(pool.contains(&1));
    let mut held = None;
    let result = pool.pin(2, |_| {
        held = Some(read(&pool, 1).unwrap());
        Ok(page(2))
    });
    assert!(matches!(result, Err(PoolError::AllFramesPinned)));
    assert_eq!(pool.stats().misses, 3);
    assert_eq!(pool.stats().hits, 1);
    assert_eq!(pool.stats().hit_ratio, 0.25);
    assert_eq!(pool.stats().evictions, 0);
    drop(held);
    drop(read(&pool, 2)?);
    assert!(!pool.contains(&1));
    Ok(())
}

#[test]
fn racing_loaders_share_one_resident_copy() -> Result<(), PoolError> {
    let pool = Pool::new(1)?;
    let loading = Barrier::new(2);
    let load = |&key: &u64| {
        loading.wait();
        Ok(page(key))
    };
    thread::scope(|scope| {
        let worker = scope.spawn(|| pool.pin(7, load));
        let a = pool.pin(7, load).unwrap();
        let b = worker.join().unwrap().unwrap();
        assert!(ptr::eq(&*a, &*b));
        assert_eq!(pool.stats().pinned_frames, 1);
    });
    assert_eq!(pool.stats().pinned_frames, 0);
    assert_eq!(pool.stats().misses, 2);
    assert_eq!(pool.stats().evictions, 0);
    Ok(())
}

#[test]
fn concurrent_scans_and_shared_hits_keep_guards_stable() -> Result<(), PoolError> {
    const WORKERS: u64 = 8;
    const STEPS: u64 = 1_000;
    let pool = Pool::new(32)?;
    let start = Barrier::new(WORKERS as usize);
    thread::scope(|scope| {
        for worker in 0..WORKERS {
            let pool = &pool;
            let start = &start;
            scope.spawn(move || {
                start.wait();
                for step in 0..STEPS {
                    let key = 16 + worker * STEPS + step;
                    let scan = read(pool, key).unwrap();
                    let shared = read(pool, step % 8).unwrap();
                    let repeat = read(pool, key).unwrap();
                    assert!(ptr::eq(&*scan, &*repeat));
                    assert_eq!(*scan, page(key));
                    assert_eq!(*shared, page(step % 8));
                    assert!(pool.contains(&key));
                }
            });
        }
    });
    let stats = pool.stats();
    assert_eq!(stats.pinned_frames, 0);
    assert_eq!(stats.hits + stats.misses, 3 * WORKERS * STEPS);
    assert!(stats.hits >= WORKERS * STEPS);
    assert!(stats.evictions >= WORKERS * STEPS - 32);
    Ok(())
}
