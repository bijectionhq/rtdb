# From stamped Store publication to exact held points

This local Lean composition uses two ordinary admitted Root Store groups at distinct ordered positions.
The first supplies a put, and the second supplies a delete of the same physical key after an independently admitted generation change on another relation.
Each group has one occurrence at the queried key and can contain any number of other-key occurrences.

The checker directly loads the checked [stamped publication](ordinary-stamped-effect-composition.md), [held composition](ordered-effect-composition.md), and [raw and live winner](branch-index-store-put-delete.md) modules and their source projections.
The adapter preserves the typed effect's branch, relation, key, optional image and receipt cut.
It supplies the default ordinary valid interval from the write's SQL cut through `Timestamp::MAX` and admits the held model's local incarnation tag only for the matching native incarnation bytes.
The separately checked publication theorem supplies the observed terminal state, stored receipt identity and entire captured effect vector.
The held query consumes the snapshot projected from that observed publication result.

Each chosen write is identified by its original prefix length in the request list.
The native history premise appends the addressed projection of the complete captured vector in order.
The new proof derives the single resulting event at the chosen key from the original occurrence and the distinct addresses of the other inputs.
The later publication's live predecessor is the very state produced by the intervening relation transition.
The earlier retained cut returns the put and its exact bytes, and the later cut returns the raw tombstone with an absent live value.

The synthetic list stamps the put's key and value separately, then deletes the exact stamped key bytes in the later group.
Both groups contain repeated other-key deletes, and the intervening generation belongs to a different relation.
Three controls substitute a different query key, admit foreign incarnation bytes with the same local tag, and substitute the minimum timestamp for the ordinary valid start.

The result assumes complete admitted primary inputs, placeholder admission, exact codec and authenticated journal payload correspondence, successful private application, and the native terminal-state, history, and retained generation projections.
Full row and index correspondence, absence of unobserved inputs, checkpoint and framing completeness, async operation, and installed durability and deployment remain obligations.

```sh
BIJECTION_LOCAL_EXECUTION=owner-authorized PYTHONDONTWRITEBYTECODE=1 python3 verification/lean/ordinary_stamped_held_composition.py \
  --lean /path/to/lean --output target/ordinary-stamped-held-composition
```
