# Composing stamped Store writes with ordered publication

This local Lean composition starts with an admitted ordinary primary Store list and follows its stamped key and optional value pairs into the exact selected effect vector, ordered supplier, and successful live publication.
It covers primary lists with empty derived and bound effect streams.

The checker loads the existing [stamp](ordinary-store-stamp.md), [batching](ordinary-store-selection.md), [ordered supplier](ordered-effect-supplier.md), and [live installation](ordered-effect-publication.md) proof modules from their source projections.
The adapter passes each stamped pair directly to the existing batching fold and carries the modeled receipt address and cut to the existing installation function.
It invokes the checked batching theorem after stamping, and the supplier and installation theorems on the resulting typed effect vector.

The new source projection reads the ordinary resolver's stamp handoff, the position and SQL time used to form its `BranchCut`, and the position it forwards in `PreparedAppend`.
The original receiver sample supplies the stamp's clock bytes, while the resolved SQL time supplies the cut on every emitted write.
The stamp position, append position, and receipt cut use the same assigned order position.
The theorem establishes equality of the whole selected vector and its original occurrence-wise projection, including the absence of an effect past the original end.
An effect at a doubly stamped input's original list position carries each field's exact prefix, replacement bytes, and suffix.
Under exact codec and successful private application premises, the delivered vector and stored receipt match that projected sequence and its cut.

The synthetic list includes a key and value stamped at separate offsets, a stamped delete with a different key prefix, and two occurrences of the same unstamped delete.
Three controls substitute a different effect position, substitute the receiver sample for the resolved SQL time, and reverse the stamp-to-batching handoff.
The unchanged prior modules supply their theorems in both the baseline and the controls.

The model assumes admitted placeholders and cross-write collision checks, the agreed native stamp width and representable coordinates, the selected ordinary cut and candidate admission, and complete inputs for the scoped write list.
Full row and index correspondence, the actual codec round trip and authenticated journal slot, async replay, and installed durability and deployment remain separate obligations.

```sh
BIJECTION_LOCAL_EXECUTION=owner-authorized PYTHONDONTWRITEBYTECODE=1 python3 verification/lean/ordinary_stamped_effect_composition.py \
  --lean /path/to/lean --output target/ordinary-stamped-effect-composition
```
