# Embedded RTDB storage

`UnifiedStorageEngine` stores the latest labelled byte value for each byte key.
It runs on one Unix worker with exclusive ownership of the store. Call it from
trusted embedded code after admission. The caller supplies the label vocabulary,
clearance, erasure authority and maintenance clock.
This experimental database has a separate file format and lifecycle.
It implements no typed writer, hosted replication or application authorization.

```rust
use anyhow::Result;
use rtdb_fact_store::{Durability, StorageConfig, UnifiedStorageEngine, UnitId};

fn example(path: &std::path::Path) -> Result<()> {
    let config = StorageConfig::new(path, Durability::Wal);
    let mut store = UnifiedStorageEngine::open_or_create(config)?;
    let subject = UnitId(17);
    let labels = [8, 0, 0, 0];
    store.put_fact(b"photo", vec![42; 8192], labels, Some(subject))?;
    assert_eq!(store.get_fact(b"photo", [0; 4])?, None);
    assert_eq!(store.get_fact(b"photo", labels)?, Some(vec![42; 8192]));
    let report = store.run_maintenance_tick(1_000)?;
    assert_eq!(report.scrub.unrecoverable_count, 0);
    store.erase_subject(subject)?;
    Ok(())
}
```

## What must stay together

Use an existing private parent directory on a local filesystem supporting locks,
hard links, atomic replacement and durable file and directory sync. Keep
`store.facts` and the engine-owned `store.facts.d/` together. Copy them only after
dropping the writer. A missing checkpoint beside an existing directory is an
error. The files are plaintext. Protect them against disclosure, replacement
and rollback.

The checkpoint begins with the NUL-terminated tag `rtdb.fact-store.v1`.
A postcard tuple holds the journal cut, inventory and compacted manifest log.
A SHA-256 checksum covers the tag and tuple.
The inventory binds the mode, closed units, zone maps and table digests.
Open the checkpoint with `UnifiedStorageEngine` and keep its directory private.
Publication uses Logkeeper's durable file states and full sync policy.

The sibling directory holds the writer lock, numbered SSTables, the active
journal and the [value log](../vlog/README.md). A checkpoint switch
syncs new files and their names, publishes the replacement and syncs its parent
before reclaiming old files. Recovery repeats unfinished cleanup. An interrupted
initial creation may leave a detached directory requiring inspection.

## Durability and reads

Choose the mode at creation and use it on every reopen.

- **Wal** uses the POSIX completion backend. Each ordered group has one
  checksummed page per row and a final sync. Recovery replays complete groups
  after the cut, truncates a short final group and rejects damaged complete
  groups.
- **Shadow** stores the active map as a checksummed chain of copy-on-write
  pages. Each group replaces that chain and publishes an alternating
  superblock. The pager mounts from two superblock reads without WAL replay.
  Decoding the active map waits for the first operation. Opening the engine
  also loads catalog metadata and recovers the value log, so whole-store
  startup cost depends on file and segment counts.

`put_fact` waits for a single write. Pass an ordered `Vec<FactWrite>` to
`put_facts` to share durability barriers. The pipeline seals groups at 64 rows
or 1 MiB of input key and value bytes. An oversized value travels alone. The
value log syncs before a group can publish any pointer. Each group commits
independently. A failed operation can leave a durable prefix, including a group
whose acknowledgement was lost. Drop and reopen after a storage mutation
error. `commit_metrics()` counts group barriers separately from the underlying
file syncs.

Keys can contain up to 1,024 bytes. The configurable value threshold defaults
to 1,024 bytes and can be at most 2,048 so each encoded row fits a standalone
block. Values at or above the threshold go into the log and must fit a u32
length. Later writes replace the whole row, including its labels and subject.

Reads consult the S3-FIFO page pool, active map and immutable runs in order.
Each run has a key and label zone map. Where runs overlap, the engine prunes
only by key until it knows the newest sequence. SSTable lookups probe the
blocked Bloom filter before decoding a candidate block. The reader takes a
whole table as input. A negative Bloom result saves decoding work after the
file read. The cache holds labelled inline rows or pointers. The caller must
cover all required bits across all four words on every read, including hits.
Only then does a pointer read verify the log key and digest. Denial and absence
both return `None`. Overwriting a resident key resets the pool.

## Maintenance and erasure

Call `run_maintenance_tick(now_us)` with nondecreasing microseconds. The engine
flushes remaining rows, scrubs immutable tables directly from disk against the
checkpoint digests and executes at most one compaction plan. It also flushes
after groups that reach `memtable_entries`. Keep ticking under write pressure.
An L0 hard stop refuses new writes until compaction advances. Merges and
erasure materialize their input rows in memory.

Inspect `report.scrub.events` and `deferred_budget`. The scrubber needs room
for four transfers of a table to begin a check. A single local copy has no
repair source. Detected loss clears the cache and suspends compaction for that
tick. The sweep covers SSTables. The value log verifies payloads on read.
Ordinary overwrites can leave obsolete log records until unit erasure.

Use a distinct nonzero `UnitId` for each
erasure incarnation. Zero belongs to
unscoped writes. Erasure resolves the latest version of every key, removes
closed units, drops the pool and publishes only survivors under a fresh journal.
This prevents a superseded row from reappearing. The value log overwrites and
unlinks the unit's segments. Reopening repeats recorded closures before reads.
Closing an ID again is harmless. Future writes for a closed ID fail.

This removes live engine references. Filesystem snapshots, retired blocks,
backups and caller-held copies require separate custody and disposal.

[Integration cases](tests/unified_storage.rs) exercise both modes on temporary
local files, including interrupted writes, label changes, compaction, erasure
and media damage.
