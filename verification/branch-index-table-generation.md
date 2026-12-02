# BranchIndex table generation across drop and redeclaration

This local Lean slice covers a selected ordinary Root relation with an existing table definition, a table drop, a schema redeclaration, and an admitted put immediately after that redeclaration in effect order.
The drop and redeclaration may occur at separate receipt positions or in the same effect group.
It uses the exact admitted cuts and a clear, non-expiring row whose valid interval is supplied by the ordered effect.

In `Candidate::declare`, the drop carries the ordered receipt position into the new generation and marks the definition dropped.
A subsequent schema declaration reads the selected table's latest applicable definition, clears its dropped bit, and carries the same generation into the next definition.
`BranchIndex::apply_effect` appends each declaration to that relation's catalog and tags the following put from that relation's last applied definition.
`BranchIndex::definition` reads the last revision at or before the held basis, including the last revision among effects at a shared basis.
`BranchView::table` suppresses a dropped definition, and the point winner only accepts a row with the generation of the selected definition.

The check proves the two exact catalog appends and the put's generation tag while preserving unrelated tables' catalog and row histories.
Every retained earlier position keeps its original definition and point observation.
Any retained position from the drop up to a later redeclaration sees the relation as dropped.
At the redeclaration position, the put is visible when its valid interval permits the read.
An untouched key with only older-generation events remains absent at the reopened cut even though the original row history is retained.

The loader uses the native resolver, BranchIndex storage and cut lookup, row winner, and ordered publication source.
Seven synthetic controls reject a default drop generation, a redeclaration that replaces the original generation, oldest-first write stamping, oldest-first catalog lookup, a visible dropped revision, a winner that ignores generation, and a declaration redirected to a different table.
The [exact Put projection](branch-index-store-put.md) and [Put to Delete comparison](branch-index-store-put-delete.md) cover ordinary Store effects in a fixed generation.
This check adds the generation change to a single ordinary relation and assumes the original relation histories, including exact decoded row and catalog effects.

The check holds one ordered incarnation and the ordinary Root layer fixed.
It assumes valid admitted declarations, no intervening effects on that relation, retained exact cuts and complete input histories.
Native maps and row layout, schema and label admission, async replay and codec, checkpoint completeness, installed log durability and deployment correspondence remain outside the checked projection.

```sh
BIJECTION_LOCAL_EXECUTION=owner-authorized PYTHONDONTWRITEBYTECODE=1 python3 verification/lean/branch_index_table_generation.py \
  --lean /path/to/lean --output target/branch-index-table-generation
```
