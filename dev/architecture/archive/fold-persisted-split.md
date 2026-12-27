# Splitting rtdb-fold-persisted

Design pass of the rsplit-fold-persisted session, 2026-12-13, for the owner's request to split `rtdb-fold-persisted` along sharp concepts.
Source citations name RTDB `1ad00e2e943afa3f40ff27293a3e827a3022daac`.
Every move below is an equivalence change: no behaviour, wire format, schema identity, register key or error code changes.

## Evidence

The crate holds 54,287 lines of Rust in `src/` and 711 in `tests/`; 17 workspace crates depend on it.
The [historical module graph tool](https://github.com/bijectionhq/rtdb/blob/1ad00e2e943afa3f40ff27293a3e827a3022daac/tools/crate-graph/modgraph.py) used production references, resolved `pub use` re-exports to the declaring module, and took `history` and `catalog` two levels deep.
One strongly connected component holds 50 of the 77 units and 42,723 lines, and needs 70 backward edges cut.

Three findings decide the shape.

1. **The head and its registers are one concept.**
   `history.rs` declares the aggregate `IndexHead` and `DbHead = Head<HostRegisters>`, and each register module carries the fold rule for its own register as an `impl DbHead` block beside the register type: `text_epochs.rs:315–783`, `erasure.rs:130–359`, `owner_counters.rs:433–519`, `fork_child.rs:16–239` and eleven more, about 1,650 lines, plus `meta/fold_meta.rs:308–732`.
   Inherent impls must live in `DbHead`'s crate, and the blocks touch private register fields in their own module.
   Putting the register types in a crate below the head would split each register's state from its fold rule and make its private fields public.
   Registers, sections, census, fold metadata and the head therefore stay together in one crate.
2. **Once those `impl` blocks are charged to the head, the component falls into a strict order.**
   The order is cow tree, row deadlines, erase ledger, catalog model, head, catalog pages, durable roots, installed index.
   Only nine item-level backward edges remain, each an item declared in the wrong module (see [Cuts](#cuts)).
3. **The installed index is a knot of its own and stays whole.**
   `live` ↔ `index`, `live` ↔ `snapshot`, `persisted` ↔ `snapshot` and `index` ↔ `persisted` reference each other for the types an installed head reads through (`LiveTable`, `Snapshot`, `HeadState`, `Selected`).
   They are one concept, the installed index, and remain `rtdb-fold-persisted`.

The starting scan suggested merging the register vocabulary into `rtdb-history`.
That crate is Foundation and holds the passive register contracts (`Register`, `RegisterSet`, `Entry`, `Section`).
The registers here are implementations that need storage (`staging` pages through the cow tree and `BufferPool`), and they cannot be separated from the head (finding 1).
They do not merge into `rtdb-history`.

## Target crates

All new crates join the Index band of [the crate taxonomy](../README.md).
`A → B` means A depends on B.

| Crate | Current source | Concept | Takes from `fold-persisted` | Depends on (split crates) | Lines |
| --- | --- | --- | --- | --- | --- |
| `rtdb-cow-tree` | `rust/crates/cow-tree` | Copy-on-write page tree traversal and editing over page reader and store ports | Extracted to `cow-tree/src/lib.rs` | none | ~1,000 |
| `rtdb-row-deadlines` | `rust/crates/row-deadlines` | Folded row-deadline slots, expiry timers and reaction lanes | Extracted to `row-deadlines/src/` | cow-tree | ~2,900 |
| `rtdb-erase-ledger` | `rust/crates/erase-ledger` | The durable erase ledger, masking marks, purge archive and bulk closures | Extracted to `erase-ledger/src/` | none | ~2,650 |
| `rtdb-catalog` | `rust/crates/catalog` | The table and trie catalog model: table entries, publish records and decisions, the trie catalog, the table registry, write pressure, derived artefacts | `catalog/{publish, publish_record, publication (part), taint, unit_set, unit_filter, trie_catalog, registry, pressure, erasure_behind, extension, successors, page_view}`, `derived/` without `kinds.rs`, `io/`, `TableOids`, `ForkCap` | cow-tree | ~6,600 |
| `rtdb-head` | `rust/crates/fold-persisted/src/head.rs` | The database head: the registers folded from one history entry, their sections and snapshots, and the fold | `history.rs` and `history/`, `meta/`, `sections.rs` and `sections/`, `census.rs` and `census/`, `scoped_hold.rs`, `head_extension.rs`, `catalog/placed.rs`, `base_inventory`, `FeedBound` | catalog, cow-tree | ~18,900 |
| `rtdb-catalog-pages` | `rust/crates/fold-persisted/src/catalog/pages.rs` | The paged Merkle catalog image of a head and its catalog, and what a root retires and adds | `catalog/pages.rs` and `catalog/pages/`, `catalog/retirement.rs`, `PublicationView`, `sketch.rs` | head, catalog, cow-tree | ~5,200 |
| `rtdb-durable-roots` | `rust/crates/fold-persisted/src/durable_roots.rs` | Root objects: the root a `Cold` head names, retained roots and fork births | `durable_roots.rs` and `durable_roots/` | catalog-pages, head, catalog | ~1,950 |
| `rtdb-fold-persisted` | `rust/crates/fold-persisted` | The installed index: live and persisted index, snapshots, reads, partitions and opening a head from a root | `live/`, `persisted/`, `index/`, `snapshot/`, `read/`, `partition/`, `head/`, `exact_mirror.rs`, `typed_definition.rs`, `table_history.rs`, `catalog/roots.rs` (as `roots.rs`), `DerivedKinds` | all of the above | ~15,200 |

Each crate gets an `errors.rs` holding the codes it raises.
A code raised in several crates lives in the lowest of them, and the others import it from there.
Code strings and kinds do not change.

Module paths keep their shape, so most callers change only the crate prefix.
`rtdb-head` keeps `history` as a module, because `history/scoped_hold.rs` and the top-level `scoped_hold.rs` would otherwise collide: `rtdb_fold_persisted::history::DbHead` becomes `rtdb_head::history::DbHead`, and `rtdb_fold_persisted::meta::BranchTable` becomes `rtdb_head::meta::BranchTable`.
`rtdb-catalog`'s `lib.rs` declares its model modules and exports `rtdb_catalog::TableCat` at the crate root.
`rtdb-catalog-pages`'s `lib.rs` is `pages.rs`, so `rtdb_fold_persisted::catalog::BoundedCatalog` becomes `rtdb_catalog_pages::BoundedCatalog`.
`catalog.rs` re-exports `rtdb_typed::{erase::hold_unit, seek::is_held_units}`; that re-export is dropped and its callers name `rtdb_typed` directly.

## Cuts

Each remaining backward edge, and its cut:

| Edge | Item | Cut |
| --- | --- | --- |
| head → installed index | `base_inventory` (`catalog/roots.rs:101–161`) registers every head family and is used by the head's fold | Moves down into `rtdb-head` as `inventory.rs`; the root-opening code in `roots.rs` stays in `rtdb-fold-persisted` |
| head → installed index | `FeedBound` (`read.rs:37`) is a value `restore.rs` computes | Moves down to `rtdb-head`'s `restore` module |
| head → installed index | `TableOids` (`lib.rs:55`) is implemented by `TableCatalog` and used by `history/addresses.rs` | Moves down to `rtdb-catalog`'s `registry` module |
| catalog → head | `ForkCap` (`meta/fold_meta.rs:276`) is the cap a `CatalogTrie` carries | Moves down to `rtdb-catalog`'s `trie_catalog` module |
| catalog → catalog pages | `PublicationView` and `check_bounds` (`catalog/publication.rs:73–98`) decide against a `BoundedCatalog` | Move up into `rtdb-catalog-pages`; `Decision` and `PublicationRequest` stay in `rtdb-catalog` |
| catalog → catalog pages | `catalog/retirement.rs` reads `BoundedCatalog` and staging pages | Moves up into `rtdb-catalog-pages` |
| catalog → installed index | `DerivedKinds` (`derived/kinds.rs`) holds an `Arc<dyn Projections>`, a port over `HeadState` | Moves up into `rtdb-fold-persisted` as `derived_kinds.rs`; the rest of `derived` stays in `rtdb-catalog` |
| erase ledger → installed index | `ExactMasking` is the port the ledger implements to report its marks unchanged | Extracted to `erase-ledger/src/erase_ledger.rs`; `ExactQuorumMirror` stays |
| catalog pages → catalog | `pub(in crate::catalog)` items `pages/` uses from `publish.rs`, `publish_record.rs`, `extension.rs` and `unit_filter.rs` | Visibility widens to `pub` only where `rtdb-catalog-pages` uses the item |

Modules outside the component stay with their only users.
`typed_definition` and `table_history` are used only by the installed index, so they stay in `rtdb-fold-persisted`.
`sketch` declares `SketchCatalog`, which only `catalog/pages/sketch_images.rs` implements, so it moves with the pages.

## Protos and schema identity

A family's `SchemaId` is the SHA-256 of its file descriptor and the descriptors it imports, keyed by file name (`build.rs`, `include_dependencies`).
Each proto file keeps its name, so the identities do not change.
`tools/crate-graph/persisted.py --meta <manifest-metadata> --check` confirms it.

- `publication.proto` (package `rtdb.fold.catalog`) moves to `rtdb-catalog`.
  It holds the inherent impls on `publication::File`, `Summary`, `PhysicalObject`, `SealedUnder` and `DerivedFile` (`catalog/publish_record.rs`, `catalog/unit_filter.rs`), which must live in the crate that generates the package.
- Every other proto, including `staging_part.proto`, moves to `rtdb-head`.
  `rtdb-head`'s `build.rs` maps `.rtdb.fold.catalog` to `::rtdb_catalog::proto` and adds `../catalog/proto` to its include path.
- `rtdb-tx`'s `build.rs` maps `.rtdb.fold` to `::rtdb_head::proto` and includes `../head/proto` and `../catalog/proto`.
- The `schemas` constants follow the families: each crate generates its own `schemas.rs` from its own family list, as `rtdb-history` already does.

## Batches

Batches run in this order because each depends on the crate the previous one creates.
Each batch is one or two commits pushed to `main`.

1. `rfp-1`: `rtdb-cow-tree`, then `rtdb-row-deadlines`.
2. `rfp-2`: `rtdb-erase-ledger`.
3. `rfp-3`: `rtdb-catalog`.
   `PublicationView` and `retirement.rs` go into `fold-persisted`'s `catalog/pages/`, so `rfp-5` carries them with the pages.
4. `rfp-4`: `rtdb-head`.
5. `rfp-5`: `rtdb-catalog-pages`, then `rtdb-durable-roots`, then `catalog/roots.rs` becomes `rtdb_fold_persisted::roots`.

Every batch also updates:

- `tools/crate-graph/ideal.py` (`BANDS`, `USES`, `FORBIDDEN`) and `dev/architecture/README.md` (Index band, subsystem map, forbidden edges).
  The forbidden edges from `rtdb-session`, `rtdb-flight-sql` and `rtdb-native-api` to `rtdb-fold-persisted` extend to each new crate.
- `verification/rtdb/shell_gate.py` and `verification/rtdb/shells/*.json`, whose patterns quote moved source, together with every `verification/`, `spec/`, `dev/` and `PROOF-TASKS.md` path that names a moved file.
- `dev/lint-schema-families.py`, whose inventory path follows `base_inventory` (its `host_inventory` name is already stale on main and is not this split's to fix), and `rust/crates/fold-persisted/tests/deps.rs`.

Tracing targets follow their modules, so log filters naming `rtdb_fold_persisted::<module>` follow the moved module.
No metric name, register key or persisted name embeds the crate name: `fold-persisted` declares no `register_owner!()`.

## Not split

- The installed index (finding 3).
- Registers apart from the head (finding 1).
- `rtdb-catalog` and `rtdb-catalog-pages` as one crate: `rtdb-head` depends on the catalog model (`CatalogHead` snapshots, `ForkEdge`, `TableCat` in sections), and the pages depend on the head (the top page holds the head image).
  A merged crate would form a cycle with `rtdb-head`.

## Bijection

Bijection's pinned crates (`rtdb-typed-memory`, `rtdb-geometry`, `rtdb-history`, `rtdb-index`, `rtdb-typed`, `rtdb-value`, `rtdb-conformance`) do not depend on `rtdb-fold-persisted`, so no public path they use moves.
Doc comments in `rtdb-typed` (`read.rs:12,20`) name `rtdb_fold_persisted::index` and `::persisted` items, which stay where they are.
