# ObjectStore reads

`rtdb_unit_store::ObjectStore` reads an object's bytes through two methods.
`read_object(key, ObjectRead)` returns the bytes; `observe_object(key, ObservedRead)` returns them with the physical version of the response that supplied them.
The variant says which tiers may serve the read and what the store checks, so a caller names one read rather than picking among near-synonyms.

## The read surface

| Method | Returns | Variants |
| --- | --- | --- |
| `read_object` | `Bytes` | `Whole`, `Expecting(&[u8; 32])`, `Sealed(&ExpectedObject)`, `Range(Range<u64>)`, `Fresh`, `FreshExact(usize)` |
| `observe_object` | `ObjectObservation<Bytes>` | `Exact(usize)`, `Range(Range<u64>)` |
| `get_tail` | `(u64, Bytes)` | the size and the last `length` bytes, in one request where the provider can |
| `local_file` | `Option<LocalFile>` | the object as a file on this node's disk, for a reader that maps it |
| `head`, `head_fresh`, `observe_head` | metadata | cached, fresh, fresh with a version |
| `prefetch_sealed` | `()` | fills this node's cache from a zone peer; reads nothing back |

`ReservedReads`, reached through `reserved_reads()`, stays the separate capability for reads into memory the caller has already charged.

## What the variants rule out

A cached read may be served by any tier the store reads through: the plaintext cache, the disk cache, a zone peer.
A fresh read bypasses every node-local cache and leaves no durable copy behind; a wrapper forwards it across any cache boundary.
A digest check names a cached read only, because a fresh read has no copy to doubt: `Fresh` carries no digest, and `Expecting` and `Sealed` are not fresh.
An observed read is the only read that returns a version, so a caller cannot ask a cached read for one and get `None` by accident.

## Defaults

A store answers every `ObjectRead` variant in its own `read_object`; there is no fallback that silently treats one variant as another.
Where a store has nothing of its own for a variant, it calls the shared helper that states the general behaviour:

- `object_store::read_expecting(store, key, digest)` reads `Whole` and checks the digest of the bytes returned.
- `object_store::read_fresh_exact(store, key, length)` checks `head_fresh` against `length`, reads `Fresh`, and checks the length again.
- `object_store::unobserved(store, key, read)` answers an `ObservedRead` with the matching `ObjectRead` and no version; it is `observe_object`'s default.

A leaf with no cache (memory, the local disk, a provider, a pinned S3 version) serves `Fresh` as `Whole`, and leaves `Sealed` to the sealing layer above, which holds the read tiers.

## Mapping from the methods it replaced

| Before | After |
| --- | --- |
| `get(key)` | `read_object(key, ObjectRead::Whole)` |
| `get_expecting(key, digest)` | `read_object(key, ObjectRead::Expecting(digest))` |
| `get_expecting_sealed(key, expected)` | `read_object(key, ObjectRead::Sealed(expected))` |
| `get_range(key, range)` | `read_object(key, ObjectRead::Range(range))` |
| `get_fresh(key)` | `read_object(key, ObjectRead::Fresh)` |
| `get_fresh_exact(key, length)` | `read_object(key, ObjectRead::FreshExact(length))` |
| `observe_fresh_exact(key, length)` | `observe_object(key, ObservedRead::Exact(length))` |
| `observe_range(key, range)` | `observe_object(key, ObservedRead::Range(range))` |

The trait went from 37 methods to 31, and its byte reads from 8 to 2.
Each store's arm for a variant is the body of the method that variant replaces, and each default the old trait default, so no read changed what it serves or what it checks.

## Pass L read boundary

Provider leaves now implement `rtdb_blob::BlobStore` (required methods only: `read(key, Option<Range<u64>>)`, `head`, `get_tagged`, `create`, `replace`, `delete_tagged`, `list_page`, and revocable staging) and open into disjoint spaces (`UnitSpace`, `ImmutableSpace`, `RegisterSpace`, `RetirementHandle`).
`OpenedProvider` keeps `UnitSpace` private and moves it exclusively into `UnitStore::open_provider`, while sealed-byte read caching (`DiskCache`, peer fetch, and concrete `ReadTiers::read_reserved_*`) lives in `rtdb-read-tiers` with no keys or plaintext.

## Not yet cut

`ReservedReads` still carries seven read entry points (`get_reserved_range`, `get_reserved_object`, `get_reserved_scan_range`, `_with_length`, `get_reserved_versioned_scan_range`, `get_reserved_exact_scan_range`, `get_reserved_scan_chunks`, `get_reserved_scan_ranges`).
They differ by known length, version and priority, the same dimensions as above, and are the next candidate for one request type.
`head`, `head_fresh` and `observe_head` could likewise become one metadata read with a freshness variant.
