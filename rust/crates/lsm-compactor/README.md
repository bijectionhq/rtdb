# RTDB LSM compactor

This crate picks immutable sorted tables to merge and publishes their replacement
in one MANIFEST record. The caller owns table I/O, sequence assignment, snapshot
pins and write admission. Keys use the inclusive lexicographic byte bounds of
each file.

## Publishing a version

```rust
use std::fs::File;
use rtdb_lsm_compactor::{FileMeta, ManifestLog, Result, VersionEdit};

fn publish_flush(manifest: File, durable_table: FileMeta) -> Result<()> {
    let mut log = ManifestLog::replay(manifest)?;
    let batch = log.version().edit([VersionEdit::AddFile(durable_table)]);
    log.append(batch)
}
```

Open an existing MANIFEST for reading and writing under exclusive ownership.
Keep the log open between appends. The caller must durably establish the file
and its directory entry before relying on it. An empty file starts at revision
zero with next file number one.

1. Pick a plan with `pick_next_compaction(log.version(), &config)`. Merge the
   listed inputs in key order. Use the record sequence to order versions of a
   key, since a newly numbered table can contain old values.
2. Write fresh output files starting at `version.next_file_num()`. Sync their
   contents and directory entries. Call `plan.finish(outputs)` to combine all
   removals, additions and the source compaction pointer in one `EditBatch`.
3. Call `log.append(batch)`. A stale base revision requires a new plan. The
   writer validates the final layout, writes the frame and syncs before
   publishing the next revision. Retire old files only after successful
   publication and release of any readers that still depend on them.

L0 files may overlap. L1 and L2 each require disjoint files, including their
endpoints. A batch may list additions before removals. Each removal must name
a live file at the specified level. File numbers never repeat. Additions
advance the allocator past the largest new number. An explicit `NextFileNum`
can skip further ahead, for example past orphaned outputs after recovery.

## Picking work

`CompactionConfig::default()` selects leveled compaction. L0, L1 and L2 target
4, 40 and 400 MiB. The bottom level can grow beyond its target. The L0 file
thresholds for compaction, slowdown and hard stop default to 4, 12 and 20.
`write_stall` returns `Normal` below the slowdown threshold, `Slowdown` at
or above it and `HardStop` at or above the stop threshold. Throttle or pause
new writes accordingly. Keep driving compaction in all three states.

- **Leveled** promotes L0 to L1 at either the file or byte threshold. A full
  L1 moves to L2 first unless L0 is throttled. Starting after the persisted
  source pointer and wrapping once, the picker includes the entire connected
  range across both levels. A destination file can bridge several inputs.
- **Universal** groups L0 runs by size. The smallest group of the configured
  width whose largest run is at most twice its smallest merges into one L0
  run. Under pressure the smallest runs can merge even without a size match.
  At the L1 byte target, L0 instead merges a connected range down to L2,
  including overlapping files at every intervening level.

For each key, pass all selected entries to `plan.compact_key` in strictly
descending sequence order. `KeyVersion::value = None` marks a deletion.
Keep all entries newer than the oldest pinned snapshot and the first visible
entry at that snapshot. Use `u64::MAX` with no pins. A visible deletion and
the values it hides can disappear together only at L2 with no outside file
covering the key. The caller must include all older data in the manifest and
prevent new snapshots below the supplied floor. A fully reclaimed bottom
range can finish with zero output files.

## MANIFEST v1 and recovery

Each frame is a single revision. Concatenation in the digest inputs below
uses the exact stored bytes. The first previous digest is 32 zero bytes.

| Field | Encoding |
| --- | --- |
| Magic | Eight ASCII bytes `BIJLSM01` |
| Length | Little-endian `u32` payload size, at most 16 MiB |
| Header digest | SHA-256 of previous record digest, magic and length |
| Payload | UTF-8 JSON `EditBatch` with base revision and ordered edits |
| Record digest | SHA-256 of header digest and payload |

Recovery assumes an interrupted append leaves a prefix and successful sync
preserves that prefix. `ManifestLog::replay` checks the header before trusting
a length, validates each complete record and truncates an unfinished final
frame to its starting offset. It syncs before returning a writable log.
A bad checksum, mismatched history, invalid edit or read error stops recovery.

A write or sync failure leaves the last published in-memory version intact
and blocks more appends. Replay the storage before retiring files or retrying.
A complete but unacknowledged frame may survive. Checksums detect corruption.
They cannot authenticate a writer or detect removal of a complete suffix
without a separate trusted record of the head.

[Integration cases](tests/lsm_compactor.rs) use volatile cursor storage for
the 50-file simulation, both policies, snapshot retention, byte-by-byte
crash cuts, corruption and injected I/O failures. Physical persistence depends
on the storage implementation. The `File` adapter uses `sync_all`.
