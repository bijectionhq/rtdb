# Selecting the complete ordinary Store effect vector

This local Lean slice starts with an admitted ordinary primary Store append whose writes carry no stamp placeholders and whose derived and bound effect streams are empty.
It follows the original `StoreWrite` list into the `BranchEffect::Write` vector selected before encoding.

On this path, `stamp_writes` visits each original write in order and carries its exact key and optional bytes.
`resolve_store` batches only adjacent operations of the same kind, appending to the last Put's row list or the last Delete's key list.
The model holds the newest batch at the head of its operation list to express the same last-batch update and traverses the list back in execution order.
`Candidate::execute` visits each operation and each row or key in order, and `Candidate::push` appends the original typed effect after its private application succeeds.

The check proves that adding a write extends the flattened effect vector by one effect and that the selected vector preserves every original occurrence, count, and relative order.
Each projected effect retains the binary key, Root Store relation, complete candidate cut, and optional bytes.
An empty binary value remains a live image, and a delete yields a write with an absent image.
The synthetic sequence includes repeated keys, adjacent puts, and adjacent deletes.
Six controls reverse the input, prepend within a Put batch, overwrite a prior Delete, collapse empty bytes into absence, replace a binary key, and redirect a Delete to another relation.

This slice supplies the direct write-list premise of the [ordered supplier](ordered-effect-supplier.md) and [held-read composition](ordered-effect-composition.md).
It assumes successful candidate admission and constraint checking and treats the index's per-effect interpretation as a separate premise.
Stamp substitution, deriving and bound updates, denial alternatives, writer authority, full row and index correspondence, encoding and async replay, and installed durability remain obligations for their respective owners.

```sh
BIJECTION_LOCAL_EXECUTION=owner-authorized PYTHONDONTWRITEBYTECODE=1 python3 verification/lean/ordinary_store_selection.py \
  --lean /path/to/lean --output target/ordinary-store-selection
```
