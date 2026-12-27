# The shared scalar leaf

`rtdb-scalar` holds the pure primitives on which every value of RTDB rests, and which another repository can link without RTDB.
It is MPL-2.0, has no dependency, and is the lowest crate of Foundation.
`rtdb-value` depends on it and re-exports its modules, so a crate of RTDB names them through `rtdb_value`.
A consumer that needs only these primitives, such as Bijection's `crates/value`, depends on `rtdb-scalar` alone.

## What it owns

| Family | Modules |
| --- | --- |
| Order of bytes and text | `lex`, `lex_native`, `byte_order_keys`, `text_order`, `text_lookup`, `comparison`, `lookup`, `byte_difference`, `key_bounds` |
| Bytes of numbers | `big_endian`, `signed_bytes`, `varint`, `decimal20`, `ordered_hex`, `word_bits` |
| Order of values | `truth`, `native_order`, `key_order`, `scalar_order`, `float_bits`, `float_order`, `decimal_order`, `float_as_decimal`, `extremum` |
| Exact arithmetic | `division`, `nearest_integer`, `whole_part`, `whole_float`, `tens`, `limbs`, `sum_total` |
| Text and hashes | `float_text`, `utf8`, `murmur3` |

## What may enter

A module belongs here only if all of these hold:

- It names no error of RTDB. A function that can fail returns an `Option` or a small type of its own, and its caller raises the `Anomaly`.
- It names no identity, label, cell, claim, epoch, receipt or digest domain.
- It needs no crate, not even `serde`. `vstd` enters only in the copy that `verification/verus_workspace.py` makes.

`permits` in `tools/crate-graph/ideal.py` refuses an edge from `rtdb-scalar` to any workspace crate, dev-dependencies included.
`rust/crates/scalar/tests/leaf.rs` refuses an external one.

## What stays in `rtdb-value`

These modules are pure in intent, but their public functions or types are tied to more than a scalar:

| Module | What ties it |
| --- | --- |
| `calendar`, `zone`, `sql_time`, `uri`, `decimal_text` | Their constructors return `Anomaly`, and the contracts of `calendar`, `zone` and `sql_time` name its codes. `CivilDate` has those constructors as inherent methods, so the type cannot move without them. |
| `ordered_hex::{parse_simple_uuid, parse_lex_hex, invalid_storage_key}` | `uuid` and `Anomaly`. The codec below them is in `rtdb-scalar`. |
| `timestamp` | Derives `serde`. |
| `canonical_size` | Measures `Value`, a type of `rtdb-value`. |

To move the calendar, give it a refusal type of its own that `rtdb-value` maps to its codes, and restate the contracts over that type.

## Proofs

The Verus contracts moved with their files, and each area of `verification/verus/` mounts them at `rust/crates/scalar/src/`.
`verification/in_place.json` registers the crate on its own.
The feature `verus` of `rtdb-value` turns on that of `rtdb-scalar`.
