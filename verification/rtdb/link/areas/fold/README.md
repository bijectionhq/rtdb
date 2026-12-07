# Recovery link names

The portable runner derives Lean theorem names by prefixing each function key in the fold section of [specs.json](../../specs.json) with `link_`.
The following table relates the design names to the implemented checks.

| Design name | Implemented check |
| --- | --- |
| `link_decide` | `link_decision_code` proves equality of the four cursor decisions after enum projection. |
| `link_step` | The fold differential applies native deliveries and compares the resulting installed state to the Lean oracle. The portable decision link covers admission separately. |
| `link_rank` | `rank_sound_greatest` proves the Lean ordering result. The native rank test checks filtering, order and verified conflicts. |
| `link_bases` | `link_eligible_position` proves equality of the selection predicate. `bases_sorted` and the native bases test cover the two ordering implementations. |
| `link_sigma_cat` | The fold differential compares the exact catalog and fold-metadata encoding before hashing to `Oracle.sigmaBytes`. |

The rank order and whole base list still need portable cross-language equivalence proofs.
