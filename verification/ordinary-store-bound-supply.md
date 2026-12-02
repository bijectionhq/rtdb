# Supplying ordinary same-key bounded-counter effects

This local Lean slice covers a primary Store append with a nonempty bound list for one exact binary key.
It uses the held counter already decoded as an `i64`, including zero for absence, and conditions the terminal result on each bound succeeding and the primary path being selected.

The source loader reads the actual `resolve_store` staging branch, including use of the latest staged value before any held value, checked addition, inclusive bounds, and the same-key map insertion.
The one-key map projection carries one optional staged value.
The native suffix uses the counter's signed eight-byte big-endian representation in a present Store image.
The previous [ordinary batching proof](ordinary-store-selection.md) supplies the direct theorem that selection preserves the order of the already-resolved preceding stream and the bound stream.

The proof shows by induction that every accepted bound contributes exactly once to the cumulative value.
Successful nonempty staging supplies one bound effect for that key at the original candidate cut, after all preceding selected effects.
Four controls reload the held value instead of using staging, exclude the lower endpoint, replace big-endian with little-endian bytes, and place the bound effect ahead of the preceding stream.

The model assumes native counter decoding, one common key, bound input shape, admitted read and clock state, and successful primary candidate application.
Distinct-key map ordering, denial and refusal publication, complete preceding effects and input admission, codec and async correspondence, and installed durability remain separate obligations.

```sh
BIJECTION_LOCAL_EXECUTION=owner-authorized PYTHONDONTWRITEBYTECODE=1 python3 verification/lean/ordinary_store_bound_supply.py \
  --lean /path/to/lean --output target/ordinary-store-bound-supply
```
