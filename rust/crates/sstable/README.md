# RTDB SSTables

`rtdb_sstable` builds an immutable sorted table in memory and reads it from
a borrowed byte slice. The caller supplies the keys and values and owns storage.
Keys follow lexicographic byte order. Empty keys and values are valid.

```rust
use rtdb_sstable::{Result, SstBuilder, SstReader};

fn example() -> Result<()> {
    let mut builder = SstBuilder::new();
    builder.add(b"inst/table/row_000001", b"one")?;
    builder.add(b"inst/table/row_000002", b"two")?;
    let bytes = builder.finish()?;

    let table = SstReader::open(&bytes)?;
    assert_eq!(table.get(b"inst/table/row_000001")?, Some(b"one".as_slice()));
    for entry in table.range(b"inst/table/"..b"inst/table0") {
        let (key, value) = entry?;
        assert!(key.starts_with(b"inst/table/"));
        assert!(!value.is_empty());
    }
    Ok(())
}
```

Add each key once, in increasing order. The builder starts a new block before
an entry would exceed 4,096 bytes including the directory and digest. An entry
that cannot fit alone returns `SstError::BlockFull`. A failed addition leaves
the builder unchanged. File size is limited to `u32::MAX` bytes.

## Reading

Opening a table verifies the footer, index and filter digests, the layout,
index order and entry counts. It borrows the filter and index keys. The first
read of each data block verifies its digest, encoding, restart boundaries,
order, count and key bounds. The reader caches this result for the lifetime
of the immutable slice. Corruption in an untouched data block is reported
when that block is read. SHA-256 here detects corruption. Authenticating the
source of a table is the caller's responsibility.

`get` first probes the Bloom filter. A negative skips the index and all data
blocks. A possible match selects the first block whose last key is at least
the target. A second binary search finds the last restart at or below the
target, followed by at most 16 entry decodes. After block validation the lookup
cost is O(log blocks + log restarts + 16) key comparisons.

`range(start..end)` includes the start and excludes the end. It seeks to the
first candidate block and streams in order. Each item contains an owned key
and a value borrowed from the table. An error ends the stream after one
`Err` item. Equal or reversed bounds give an empty stream.

## BIJSST01 layout

All fixed-width integers use little-endian byte order. The file contains
consecutive data blocks, the filter, the sparse index and the 64-byte footer.
Each component ends with the full 32-byte SHA-256 of its preceding bytes.
Handles include that digest in their length. Blocks have no padding.

* **Data block**. Each record starts with three unsigned LEB128 lengths for the
  shared key prefix, key suffix and value. The suffix bytes and value follow.
  The prefix refers to the previous key in the block. Rows 0, 16, 32 and so on
  store full keys with zero shared bytes. The records are followed by one
  `u32` byte offset per restart relative to the block start, then a `u32`
  restart count and the digest.
* **Blocked Bloom filter**. Allocate one 64-byte region per 32 keys, rounding
  up and keeping at least one region. Interpret the first two words of the
  key's SHA-256 as little-endian `u32` values. The first word modulo the region
  count selects a region. The second word supplies the initial bit from its
  low 9 bits and the stride from bits 16–24 with the low bit set. Probe eight
  positions modulo 512, starting at the initial bit. Bit zero is the least
  significant bit of the first byte.
* **Sparse index**. For each data block in file order, store the last key's
  `u32` length, its full bytes, the block handle and a `u32` row count.
  Every handle is a `u32` absolute file offset followed by a `u32` byte length.
  An empty table has no data blocks and an empty index body.

| Footer offset | Bytes | Field |
| --- | --- | --- |
| 0 | 8 | ASCII `BIJSST01` |
| 8 | 8 | Index handle |
| 16 | 8 | Filter handle |
| 24 | 8 | Total row count as `u64` |
| 32 | 32 | SHA-256 of footer bytes 0 through 31 |
