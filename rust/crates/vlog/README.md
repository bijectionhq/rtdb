# RTDB value log

`rtdb_vlog` keeps large values out of LSM compaction. The LSM stores the
key and either inline bytes or a `ValuePtr`. The log stores enough key material
to look up each record during garbage collection.

## Write and read

Give `ValueLog::open` an existing, private directory on a filesystem with
exclusive file locks, atomic rename, file sync and directory sync. The caller
owns durable directory creation. Use one log per access boundary. A log holds
the directory's writer lock until drop.

```rust
use std::{collections::BTreeMap, path::Path};

use anyhow::Result;
use rtdb_vlog::{Config, StoredValue, UnitId, ValueKey, ValueLog};

fn example(directory: &Path) -> Result<()> {
    let mut log = ValueLog::open(directory, Config::default())?;
    let mut index = BTreeMap::new();
    let key = ValueKey { unit: UnitId(7), key: b"item/42".to_vec() };
    let entry = log.append(&key, &[42; 2048])?;
    log.sync()?;
    index.insert(key.clone(), entry);

    if let Some(StoredValue::Pointer(ptr)) = index.get(&key) {
        assert_eq!(log.read(&key, *ptr)?, vec![42; 2048]);
    }

    let replacement = log.append(&key, b"small")?;
    index.insert(key, replacement);
    log.collect_stale_segments(&mut index)?;
    Ok(())
}
```

By default, values below 1,024 bytes stay inline. Values of exactly 1,024 bytes
or more go to the append head for their unit. A record that would cross the
64 MiB segment target starts a new segment. Oversized records occupy a segment
alone. Both thresholds are configurable.

Batch appends, call `sync`, then publish the returned entries in the LSM's
durable write batch. Dropping the log leaves unsynced pointers provisional.
Retain existing index entries until their replacements commit. Exclude GC
between append and index publication, including while resolving failed writes.
An abandoned append is garbage once no index entry refers to it.

## Record format and recovery

Segments have globally increasing 32-bit IDs within one log. The manifest
retains the high-water mark across collection and erasure. Each record starts
at `ValuePtr.offset` and contains the following fields in order.

| Bytes | Field |
| ---: | --- |
| 4 | Little-endian key length |
| 4 | Little-endian payload length, also `ValuePtr.len` |
| 32 | SHA-256 of exactly the payload, also `ValuePtr.value_sha256` |
| 32 | SHA-256 binding the unit, segment, offset, lengths, payload digest and key |
| variable | Key bytes followed by payload bytes |

`sync` flushes dirty segments and publishes the segment lengths, unit bindings,
last allocated ID and closed units in a SHA-256 checked manifest. It syncs the
temporary manifest and directory before rename, then syncs the directory again.
Recovery truncates every byte beyond the published lengths, including a torn
header, a partial payload or an entire uncommitted append. The log refuses
to open with missing committed bytes or a damaged manifest. Reads verify the key, exact
pointer and payload digest. The checksums detect damage. The caller must
protect the files against tampering and rollback.

After a failed file mutation, reopen the directory before proceeding. After an
interrupted sync, recover the LSM's committed view before collecting garbage.

## Collection and publication

Call `collect_stale_segments(&mut index)` while holding a stable view of all
reachable entries, including retained versions. Encode version identity in
the key when several versions of a logical key are live. Exclude readers
holding old pointers until they finish or reacquire them from the new view.

1. For each segment, including a partial head, compare each record's full
   pointer to `LiveChecker::lookup`. A missing or inline value makes the record
   stale. Select segments whose stale fraction by encoded bytes strictly
   exceeds `stale_ratio_threshold` (default 0.5).
2. Verify and copy only surviving payloads into fresh heads for the same
   units. Sync the new files while both generations remain readable.
3. Submit all relocations to `LiveChecker::replace_batch` together. The LSM
   must compare every old pointer and durably commit all replacements
   atomically. The supplied `BTreeMap` implementation is in-memory only.
4. Retire the inputs in the manifest, then unlink them. An ambiguous index
   response keeps both generations. Resolve the index outcome before retrying.
   A retry rechecks liveness and can reclaim unused copies.

## Erasure

Use an opaque `UnitId` for one erasure incarnation.
The caller enforces access, holds and all applicable erasure dependencies.
Upon closure, mask the LSM entries, including inline values, and call
`erase_unit` immediately. It persists the closure, overwrites every segment
of that unit with zeroes, syncs and unlinks the files regardless of liveness.
A closed ID cannot accept further appends. Recovery wipes any unlisted files
left by an interruption before serving reads. Reapply authoritative closures
after restoring a backup or if erasure failed before publication.

File overwrites cannot guarantee physical sanitization of SSDs, snapshots
or copy-on-write storage. The caller owns backup and key destruction, cached
values and the index itself.

## Space accounting

The [integration cases](tests/vlog.rs) write 1,000 values of 16 KiB and
replace four of every five with 2 KiB values. All 1,000 live values remain
separated. With four-byte keys and 72-byte headers, the expected saving is
13,168,000 of 18,159,200 segment bytes, about 72.5%. The assertion uses the
actual sum of **all file lengths** in the log directory, including metadata.
After reopening, the case compares every pointer digest and payload against
independently reconstructed expected bytes.

The equal-size case keeps 1,000 of 1,800 records. It expects to reclaim 80%
of the original generation, or 44.4% of pre-GC segment bytes. Both cases
compare the reported net savings to file lengths. These are logical bytes,
independent of filesystem allocation units and compression.
