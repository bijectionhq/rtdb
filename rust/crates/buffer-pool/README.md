# RTDB page buffer pool

`S3FifoBufferPool<K>` caches immutable 4 KiB pages. It lets hot index, grant
and custody pages share a fixed frame budget with sequential Polars or
snapshot reads. The caller supplies authorized bytes and owns the file format,
access checks and key lifetime.

A key must identify the same bytes across loads. Include the snapshot and
page number, and scope the pool or the key to the caller's access boundary.
For example, this function reads page 12 of an immutable snapshot.

```rust
use std::io::{Read, Seek, SeekFrom};

use rtdb_buffer_pool::{PagePin, PoolError, S3FifoBufferPool, PAGE_SIZE};

fn index_page(
    pool: &S3FifoBufferPool<(u64, u64)>,
    snapshot: u64,
    reader: &mut (impl Read + Seek),
) -> Result<PagePin, PoolError> {
    pool.pin((snapshot, 12), |&(_, number)| {
        let mut page = [0; PAGE_SIZE];
        reader.seek(SeekFrom::Start(number * PAGE_SIZE as u64))?;
        reader.read_exact(&mut page)?;
        Ok(page)
    })
}
```

## Pinning and loading

`new(n)` requires a positive frame count. Frames are allocated on first use
and reused on eviction. At most `n * 4096` bytes of resident page data are
held, plus keys, metadata and the caller's temporary load buffers.

A hit returns a `PagePin` that dereferences to `[u8; 4096]`. The directory
owns one reference to each frame and each pin owns another. The last pin's
drop restores evictability. Keep a pin for a strict residency guarantee.
A miss with every frame pinned returns `PoolError::AllFramesPinned`. Hits
remain available.

The loader runs outside the mutex. A failed load preserves the residents.
Concurrent misses for the same key can both load, then share the first copy
still resident at installation. If the last available frame was pinned during
the load, installation can also return `AllFramesPinned`.

## Replacement

- **Small** is the FIFO admission window. Its target is 10% of the frames,
  rounded down with a minimum of one. It borrows unused Main space during
  warm-up. Under pressure a one-touch page goes to Ghost. A page hit again
  in Small competes for Main.
- **Main** holds the remaining 90% target. Hits saturate a two-bit counter
  at three. At eviction, a page with credit spends one and moves to the tail.
  A zero-credit page can be replaced. Both queues skip pinned frames.
- **Ghost** records keys rejected from Small in a ring with one slot per
  frame. A returning key can enter Main directly. If it loses the admission
  comparison, it gets another turn in Small.

When Main is full, a candidate needs a strictly higher TinyLFU estimate
than the eligible Main victim. Ties favor the resident. A first observation
sets a doorkeeper bit. Repeats increment four packed 4-bit Count-Min Sketch
counters. The score is their minimum plus the bit, capped at 15. Each period
spans `10 * n` lookups. The first request of the next period clears the
doorkeeper and halves the counters. Aging uses request order and no clock.

## Observing a scan

`stats()` counts one hit or miss per initial lookup, including failed misses.
`hit_ratio` is zero before the first request. `pinned_frames` counts distinct
frames. `evictions` counts physical replacements and `scan_bypasses` counts the
subset that left Small without entering Main. `contains` observes residency
without touching counters or queue order.

The [scan test](tests/buffer_pool.rs) warms 64 pages in a 128-frame pool,
releases every guard and streams 10,000 distinct pages. It requires more
than 90% of the warm pages to remain resident before any are read again.
Under LRU the last 128 scan pages would occupy the entire pool.
