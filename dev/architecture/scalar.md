# The shared scalar leaf

`rtdb-scalar` holds the pure primitives on which every value of RTDB rests, and which another repository can link without RTDB.
It is MPL-2.0, has no default dependency, and is the lowest crate of Foundation.
`rtdb-value` depends on it and re-exports its modules, so a crate of RTDB names them through `rtdb_value`.
`window_target` is the exception: the place of a row in its window is no value, so the two engines that evaluate windows depend on this crate for it.
A consumer that needs only these primitives, such as Bijection's `crates/value`, depends on `rtdb-scalar` alone.

## What it owns

| Family | Modules |
| --- | --- |
| Order of bytes and text | `lex`, `lex_native`, `byte_order_keys`, `text_order`, `text_lookup`, `comparison`, `lookup`, `byte_difference`, `key_bounds` |
| Bytes of numbers | `big_endian`, `signed_bytes`, `varint`, `decimal20`, `ordered_hex`, `word_bits` |
| Order of values | `truth`, `native_order`, `key_order`, `scalar_order`, `float_bits`, `float_order`, `decimal_order`, `float_as_decimal`, `extremum` |
| Exact arithmetic | `arithmetic`, `division`, `nearest_integer`, `whole_part`, `whole_float`, `tens`, `limbs`, `wide`, `decimal_shape`, `decimal_row`, `decimal128`, `sum_total` |
| Keys of scalars | `scalar_key` |
| Microsecond time and its order | `timestamp`, `timestamp_order`, `lawful_keys` |
| Rows of a window | `window_target` |
| Text and hashes | `float_text`, `utf8`, `murmur3` |

## The key of a scalar

`scalar_key` gives every scalar one key, and the byte order of the keys is the order of the scalars.
A key is a tag and a payload, and no key begins another, so keys can stand one after the other in a compound key.

| Kind | Tag | Payload |
| --- | --- | --- |
| Boolean | 3 | `00` or `01` |
| Integer | 4 | 8 bytes, big-endian, the sign bit flipped |
| Float | 5 | 8 bytes, the word of `float_bits::key`, big-endian |
| Decimal | 6 | sign, place of the leading digit, digits in pairs, `00`; all after the sign complemented for a negative number |
| Date | 7 | days, 4 bytes, the sign bit flipped |
| Instant | 8 | microseconds, 8 bytes, the sign bit flipped |
| Text | 9 | UTF-8 with `00` written `00 ff`, ended by `00 01` |
| Bytes | 10 | the same as text |
| Duration | 14 | `00`, then nanoseconds, 16 bytes, the sign bit flipped |

Tags 1, 2 and 11 to 13 are left to the crate that composes keys: an absent field, a null, references and containers.
A duration in months or days has no fixed length and so no order, and `scalar_key` gives it no key.

Floats sort as `totalOrder` does, with all NaNs as one value after positive infinity.
That NaN has the word `ff` eight times, and reads back as `0x7ff8_0000_0000_0000`.
Negative zero is before positive zero, and the two are different scalars.

The forms `1`, `1.0` and `1.00` of a decimal are one scalar with one key, which reads back in the form of `decimal_order::reduced`.

Reading is strict: it takes only the bytes that writing gives.
The module has unit tests of its order and of reading back, and no Verus contract yet.
RTDB's own stored keys, in `key_order` and `ordered_hex`, do not use it.

## Exact decimals

`decimal_row` adds, subtracts and multiplies decimals exactly in 640 bits, and its caller names the shape that the result must fit.
SQL names the shape that its plan computed for the row.
The typed profile goes through `decimal128`, which keeps every fraction digit, drops trailing zeros only where 38 digits need it, and gives each step 128 bits.
So a typed sum is refused where one operand passes 128 bits at the common scale, even if the exact sum has 38 digits.
`decimal128` itself has unit tests and no Verus contract; the steps below it have theirs.

## What may enter

A module belongs here only if all of these hold:

- It names no error of RTDB. A function that can fail returns an `Option` or a small type of its own, and its caller raises the `Anomaly`.
- It names no identity, label, cell, claim, epoch, receipt or digest domain.
- It needs no crate by default.
  The optional `serde` feature derives timestamp serialization for `rtdb-lineage` and `rtdb-value`. `vstd` enters only in the copy that `verification/verus_workspace.py` makes.

`permits` in `tools/crate-graph/ideal.py` refuses an edge from `rtdb-scalar` to any workspace crate, dev-dependencies included.
`rust/crates/scalar/tests/leaf.rs` checks the default build and permits only Serde with all features.

## What stays in `rtdb-value`

These modules are pure in intent, but their public functions or types are tied to more than a scalar:

| Module | What ties it |
| --- | --- |
| `calendar`, `zone`, `sql_time`, `uri`, `decimal_text` | Their constructors return `Anomaly`, and the contracts of `calendar`, `zone` and `sql_time` name its codes. `CivilDate` has those constructors as inherent methods, so the type cannot move without them. |
| `ordered_hex::{parse_simple_uuid, parse_lex_hex, invalid_storage_key}` | `uuid` and `Anomaly`. The codec below them is in `rtdb-scalar`. |
| `epoch_timestamp` | Maps an invalid fractional second, epoch overflow and a missing successor to typed anomalies. |
| `canonical_size` | Measures `Value`, a type of `rtdb-value`. |

To move the calendar, give it a refusal type of its own that `rtdb-value` maps to its codes, and restate the contracts over that type.

## Proofs

The Verus contracts moved with their files, and each area of `verification/verus/` mounts them at `rust/crates/scalar/src/`.
`verification/in_place.json` registers the crate on its own.
The feature `verus` of `rtdb-value` turns on that of `rtdb-scalar`.
