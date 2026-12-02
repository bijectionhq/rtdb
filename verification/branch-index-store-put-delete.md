# Root Store put and delete at retained exact cuts

This local Lean check covers an admitted ordinary Root Store put and a later delete of the same binary key in one retained incarnation and one Store table generation.
It requires their exact histories after replay, a retained exact basis for each observation, and ordinary valid-time and binary-value inputs.

The ordered Store lowering produces `Op::Put` with a binary row and `Op::Delete` with the same binary entity ID and Root Store address.
Both operations publish `BranchEffect::Write` at their original receipt cut through the same candidate and BranchIndex append.
The delete has a missing row image.
The [exact Put projection](branch-index-store-put.md) supplies the append and address-frame shape, and the [Verus raw-point delete proof](verus/root_store_tombstone/proof.rs) supplies the exact tombstone readback and publication decision for a furnished winner.
The new check uses the two per-record append and frame equalities as inputs and proves their retained-read composition.

The lowered selector reads the requested key's rows in reverse append order, uses the retained basis position and the half-open valid-time interval separately, and retains the selected raw event even if its image is absent.
Store value observation projects the image only after raw selection and accepts a zero-length binary value.
For every admitted cut between the two positions at which the put still applies, the put is the raw winner and supplies its exact bytes.
At a retained cut at or after the delete's position where the tombstone applies, the raw winner is the tombstone and the Store value is absent.
The two observations hold when the receipt clocks tie, and the two frame inputs imply unchanged histories and observations for every other key.

The loader checks the source path from ordered Store lowering into `Candidate::write`, the common BranchIndex append, exact cut lookup, the raw winner and `BranchView::store_value`.
It translates the candidate order, position predicate, raw candidate eligibility and visible value projection into the Lean slice.
It checks one synthetic replay history containing a live older event, an empty put, and a later tombstone tied with the put's clock.
Five controls substitute clock order, exclude the exact position, scan oldest first, skip the raw tombstone, and collapse empty bytes into absence.

The model holds the Root branch and table generation fixed and assumes each used exact cut survives the Store history floor.
It covers ordinary non-expiring clear Store images and supplies the selected key's retained history.
Concrete table iteration, catalog and lifetime effects, physical erasure, codec and async replay, checkpoint ancestry and suffix completeness, and installed durability remain correspondence obligations.

```sh
BIJECTION_LOCAL_EXECUTION=owner-authorized PYTHONDONTWRITEBYTECODE=1 python3 verification/lean/branch_index_store_put_delete.py \
  --lean /path/to/lean --output target/branch-index-store-put-delete
```
