# RTDB shadow pager

`ShadowPager<D>` commits a tree of opaque 4 KiB pages under one root. It
provides one writer, pinned readers and a constant-time recovery path.
The caller owns the page contents, reachability and access policy.

```rust
use std::io;

use rtdb_shadow_pager::{MemoryPageDevice, Page, ShadowPager, PAGE_SIZE};

fn round_trip() -> io::Result<()> {
    let pager = ShadowPager::create(MemoryPageDevice::default())?;
    let mut tx = pager.begin_write()?;
    let child = tx.write_page(Page([7; PAGE_SIZE]))?;
    let mut root = Page::default();
    root.0[..8].copy_from_slice(&child.to_le_bytes());
    tx.commit(root)?;

    let pager = ShadowPager::open_recover(pager.into_device())?;
    let view = pager.snapshot()?;
    let root = view.read_page(view.root_page_id())?;
    assert_eq!(&root.0[..8], &child.to_le_bytes());
    assert_eq!(view.read_page(child)?.0, [7; PAGE_SIZE]);
    Ok(())
}
```

## Publication and recovery

Page 0 holds MetaA for even transaction IDs. Page 1 holds MetaB for odd
IDs. Each page starts with the following fields and ends in zero padding.
All integers are little-endian.

| Offset | Bytes | Field |
| --- | --- | --- |
| 0 | 8 | Magic `BIJSHD01` |
| 8 | 8 | `tx_id` |
| 16 | 8 | `root_page_id` |
| 24 | 8 | `free_list_page_id`, zero for an empty list |
| 32 | 8 | `page_count`, the first unallocated page ID above the file's logical extent |
| 40 | 32 | `meta_sha256`, SHA-256 of bytes 0 through 39 |

`create` requires an empty device. Transaction zero has no root and reserves
both metadata pages. Each writer stages new children and a fresh root.
Dropping the writer discards staged changes. To commit transaction T, the
writer performs these steps in order.

1. Write all shadow pages, including the replacement free-list chain.
2. Sync the device.
3. Write only superblock T modulo 2, then sync again.
4. Publish T to readers and acknowledge the commit.

`open_recover` reads pages 0 and 1 exactly once each, validates their
digests, magic, padding, slot parity and page bounds, and selects the
highest valid transaction. It performs no log replay, file scan or
free-list traversal. If both copies are invalid it returns `InvalidData`.
A short page counts as invalid. Other read errors propagate.

After a write or sync failure, readers retain the last published root.
Recover the device before another write. A failed final sync can leave
either generation durable. Only a successful commit acknowledges durability.
The device must honor sync barriers and isolate writes to distinct pages.
The checksums detect damage to metadata. Callers own data-page integrity.

## Snapshots and reuse

`snapshot` reserves an atomic reader slot before sampling the published
transaction. It copies the corresponding head and retries if publication
changed during the copy. A paused writer always leaves a complete head
available. Readers take no writer lock and release their slot on drop.
Each pager supports 256 concurrent pins. A full table or busy writer
returns `WouldBlock`. Device I/O can still block.

The writer retires the previous root and allocator pages automatically.
Call `free_page` for each committed child whose last reference the new
root removes. Retained children keep their IDs. The writer may reuse a
page retired in F only when T is at least F + 2 and every pinned
`SnapshotTxId` exceeds F. This protects both recoverable generations
during staging and keeps older readers' pages intact. Long-lived pins
can increase the required device capacity.

The free list stores pairs of page ID and retirement transaction in linked
`BIJFRE01` pages. Each node binds its transaction, own ID, successor,
count and entries under SHA-256. A writer loads the chain at
`begin_write` and shadows it at commit. A root read costs one page read.
The first child read per snapshot also loads its chain to reject retired
and internal IDs. Subsequent child reads reuse that allocation map.

## Devices and fault cases

- `FilePageDevice::open(path)` opens or creates a file on Unix and Windows,
  takes an exclusive file lock and uses positional I/O at `id * 4096`.
  It uses `sync_all` for both barriers. The caller owns durable creation
  of the containing directory entry and keeps the file identity stable.
- `MemoryPageDevice` reserves 16,384 slots by default and allocates buffers
  on demand. `with_capacity` changes the slot count. `power_loss` drops
  unsynced writes. `tear_next_superblock` persists only the new header
  at the next metadata sync and returns an error.

The [integration cases](tests/shadow_pager.rs) cover barrier ordering,
recovery of all 50 children after a torn transaction 51, a reader pinned
at transaction 10 through transaction 30, and reuse across remounts.
