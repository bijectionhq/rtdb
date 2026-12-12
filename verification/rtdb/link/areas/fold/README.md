# Recovery link names

The portable runner derives Lean theorem names by prefixing each function key in the fold section of [specs.json](../../specs.json) with `link_`.
The following table relates the design names to the implemented checks.

| Design name | Implemented check |
| --- | --- |
| `link_decide` | `link_decision_code` proves equality of the four cursor decisions after enum projection. |
| `link_rank` | `rank_sound_greatest` proves the Lean ordering result. The native rank test checks filtering, order and verified conflicts. |
| `link_bases` | `link_eligible_position` proves equality of the selection predicate. `bases_sorted` and the native bases test cover the two ordering implementations. |

The former fold differential for replay, install refusal and pre-hash encoding is archived at [RTDB revision b4033d9565](https://github.com/bijectionhq/rtdb/blob/b4033d9565fb016431455682a23aba12fb63d3f5/verification/rtdb/RTDB/Recovery/Oracle.lean).

The rank order and whole base list still need portable cross-language equivalence proofs.
