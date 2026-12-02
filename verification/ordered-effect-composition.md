# Composing ordinary Root Store replay and held reads

This local Lean composition begins with an ordinary Root Store append's exact selected effects and follows their decoded vector, live publication, and held point observations.
It covers a put followed at a later ordered position by a delete of the same key, with an ordinary generation change on another relation between the two receipts.
The Store history and the other relation keep distinct typed addresses, and the two Store clocks may tie.

The [ordered supplier](ordered-effect-supplier.md) provides the exact decoded effect vector.
The [installation gate](ordered-effect-publication.md) provides the published receipt, terminal candidate and full captured vector after success, and accounts for failures before the candidate is exposed.
The [ordinary put projection](branch-index-store-put.md) and [put-to-delete proof](branch-index-store-put-delete.md) provide the exact addressed appends and held winner rules.
The [table generation proof](branch-index-table-generation.md) supplies the frame for the untouched Root Store relation when another table is redeclared.
The composition uses the earlier supplier, installation, and generation statements as independent premises and directly invokes the earlier Lean raw and live winner theorems.

At the source joins, the mapped original ordered position identifies the receipt, the candidate advances to the exact receipt cut, the write supplies that same incarnation, position and clock, and capture keeps the entire vector.
Receipt storage uses the exact namespace and key, and the held selector uses the Root Store relation's generation at the original retained cut.
The Lean `Boundary` combines facts from those separate source sites.
The composition proves that the final history still answers the earlier cut with the exact put and its bytes, while the later cut retains the raw tombstone and has no live value.
An ordinary generation change on a separate relation preserves the Root Store point answer when its catalog and addressed history stay fixed.

The synthetic route has a put and a delete of a different key in one Store vector, a tied-clock later tombstone for the original key, and another relation changing from generation 2 to generation 8.
Five controls substitute an ordered position, drop the effect clock, capture only the first effect, change the receipt namespace, and read the other relation's generation.
Each control is checked against the new joins with the original winner proof supplied from its unchanged source.

The model uses ordinary admitted effects within one retained incarnation and includes the Store key, namespace, cut, and modelled row bytes.
It requires the original complete candidate vector and exact codec and authentication correspondence through the live journal, exact held cuts, and the supplied native history and generation projections.
Upstream completeness, absence of unobserved inputs, checkpoint and framing correspondence, full async execution, and installed durability and deployment remain obligations.

```sh
BIJECTION_LOCAL_EXECUTION=owner-authorized PYTHONDONTWRITEBYTECODE=1 python3 verification/lean/ordered_effect_composition.py \
  --lean /path/to/lean --output target/ordered-effect-composition
```
