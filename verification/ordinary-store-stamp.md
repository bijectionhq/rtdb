# Stamp substitution in ordinary Store writes

This local Lean slice covers one ordinary accepted primary Store write list after placeholder admission.
It follows the resolver's original receiver sample and assigned ordered position through `StoreStamp::encode` and the actual `stamp_writes` list mapping.

The source loader reads the native stamp width, signed-clock bias, and both word byte orders, and checks the existing Verus byte-frame contract of `stamp::fill`.
It lowers how `stamp_writes` clones each key, applies the key's own offset, and maps the value's own offset only over a present value.
The [native stamp proofs](verus/retained_store_watch/proof.rs) and [Store application proof](verus/store_append_application/laws.rs) already check the underlying encoder and bounded in-place replacement.
The new check lifts those byte contracts to the real resolver's candidate stamp and every original write occurrence in the list.

The same 16 bytes replace each admitted slot while the field keeps its original prefix, suffix, and length.
Key and value offsets address separate buffers, so a key-stamped delete retains its absent value and a present empty value without a value placeholder remains present.
The list retains its original length and each original position.
The synthetic case uses different offsets in the key and value, a negative Store sample distinct from the previous SQL clock, and a position with two nonzero bytes.
Six controls substitute the previous SQL clock, substitute the previous ordered position, shift the key offset, use the key offset for the value, turn a delete into an empty put, and reverse the list.

The check assumes native `i64` clock, `u64` position, byte values, admitted placeholder offsets, and complete ordinary primary inputs.
Placeholder and collision admission, cross-write key uniqueness, writer authority, derived and bound writes, final record encoding, async replay, and installed durability remain correspondence obligations.
The output is the ordered key and optional value sequence consumed by the ordinary effect selection path.

```sh
BIJECTION_LOCAL_EXECUTION=owner-authorized PYTHONDONTWRITEBYTECODE=1 python3 verification/lean/ordinary_store_stamp.py \
  --lean /path/to/lean --output target/ordinary-store-stamp
```
