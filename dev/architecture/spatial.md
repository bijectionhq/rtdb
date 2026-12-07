# Spatial subsystem

Spec: [spatial.allium](../../spec/spatial.allium) · Lean namespace: `RTDB.Spatial` · Crates: `rtdb-geometry`, `rtdb-spatial`.

## Scope and invariants

`rtdb-geometry` owns the pure geometry kernel, coordinate spaces, tagged-WKB codec (tag 0 geometry, tag 1 observed point, tag 2 observed point with accuracy in metres), exact and prepared predicates, WGS84 measures, and bounded spatial covering keys.
`rtdb-spatial` builds deterministic Arrow IPC posting objects per live trie with authenticated directory and page digests, declines to exact scan whenever any live segment or trie lacks coverage for the active declaration, and applies exact geometric refinement on resolved visible rows at the captured cut.
