import RTDB.Repr.Flush

/-!
SHARD-v1 F6: `image_complete` per shard root of the root of roots (SHARD-v1 §4, §8, §11 F6).

Source, bound in `shells/shard-image.json`:
- `fold-persisted/src/pages/pages.rs`: `FoldImage::with_frontier(frontier, through)` records `frontier` only where it
  differs from `Version(through)`, and `FoldImage::frontier(through)` reads the record, else `Version(through)`;
  `BoundedCatalog::frontier` reads it at the root's own position. `fold-persisted/src/sections/catalog.rs` writes and reads
  `catalog::publish::RootPublish.frontier` the same way and refuses a recorded frontier equal to the covered position.
- `writer/src/multi/shard/catalog_flush.rs` (`flush_shard`): a shard's root records `with_frontier(frontier, through)`
  and its root of roots entry is `ShardRoot { .., frontier, through }`, the same pair.
- `fold-persisted/src/pages/pages/shards.rs`: `ShardRoot::serves_exact_read(v)` is `frontier <= v`, and
  `exact_read_root` picks, among a shard's candidates that serve `v`, the greatest by `(frontier, through)`.
- `writer/src/multi/shard/exact.rs` (`plan_exact`): every listed shard's part starts from its `exact_read_root` and
  adds its stream's frames with versions in `(frontier, v]` (`StreamIndex::frames_in`); home starts from its own root
  where its frontier is at or below `v`.
- `fold-persisted/src/pages/pages/tables.rs`: `image_complete(frontier)` is `RTDB.Repr.Flush.imageComplete`.

A shard's root holds the events of its stream that are at or below its frontier and flushed; every event is written by
the shard owning its place at its version (V3), the premise `owned`.
-/

namespace RTDB.Repr.ShardImage

open RTDB.Repr.Flush

/-- `FoldImage::with_frontier`'s record, and `RootPublish`'s wire field: `none` where the frontier is the
version of the covered position. -/
def recordFrontier (frontier : Version) (through : Pos) : Option Version :=
  if frontier = ⟨through⟩ then none else some frontier

/-- `FoldImage::frontier(through)`: the record, else the version of the covered position. -/
def imageFrontier (recorded : Option Version) (through : Pos) : Version := recorded.getD ⟨through⟩

/-- A shard root's own frontier is the one its entry in the root of roots carries: `flush_shard` records the pair the
entry holds, and reading the record back at the root's position gives the entry's frontier. -/
theorem a_shard_root_s_frontier_is_its_entry_s (frontier : Version) (through : Pos) :
    imageFrontier (recordFrontier frontier through) through = frontier := by
  by_cases same : frontier = ⟨through⟩
  · subst same
    simp [recordFrontier, imageFrontier]
  · simp [recordFrontier, imageFrontier, same]

/-- A recorded frontier never repeats the covered position, so each root has one encoding, and at N = 1, where the
frontier is the version of the position, nothing is recorded and the root's bytes are unchanged. -/
theorem a_recorded_frontier_differs_from_its_position (frontier : Version) (through : Pos) :
    recordFrontier frontier through ≠ some ⟨through⟩ ∧ recordFrontier ⟨through⟩ through = none := by
  refine ⟨?_, by simp [recordFrontier]⟩
  intro recorded
  by_cases same : frontier = ⟨through⟩
  · rw [recordFrontier, if_pos same] at recorded
    cases recorded
  · rw [recordFrontier, if_neg same] at recorded
    exact same (Option.some.inj recorded)

/-- One entry of the root of roots, as an exact read selects it. -/
structure Entry (Shard : Type) where
  shard : Shard
  frontier : Version
  through : Pos

variable {Shard Place Row Table : Type}

/-- `max_by_key(|root| (root.frontier, root.through))` over a shard's candidates. -/
def newest : List (Entry Shard) → Option (Entry Shard)
  | [] => none
  | candidate :: rest =>
    match newest rest with
    | none => some candidate
    | some best =>
      if best.frontier.val < candidate.frontier.val ∨
          (best.frontier.val = candidate.frontier.val ∧ best.through < candidate.through) then some candidate
      else some best

/-- `exact_read_root`: the newest candidate that serves `v` (`ShardRoot::serves_exact_read`). -/
def exactReadRoot (candidates : List (Entry Shard)) (v : Version) : Option (Entry Shard) :=
  newest (candidates.filter fun root => decide (root.frontier ≤ v))

theorem newest_mem {chosen : Entry Shard} (candidates : List (Entry Shard))
    (found : newest candidates = some chosen) : chosen ∈ candidates := by
  induction candidates generalizing chosen with
  | nil => simp [newest] at found
  | cons candidate rest ih =>
    cases older : newest rest with
    | none =>
      simp only [newest, older] at found
      cases found
      simp
    | some best =>
      have inRest : best ∈ rest := ih (chosen := best) older
      simp only [newest, older] at found
      split at found
      · cases found
        simp
      · cases found
        simp [inRest]

/-- The root an exact read at `v` starts from is one of its shard's candidates and covers no version above `v`. -/
theorem the_read_root_serves_the_read {candidates : List (Entry Shard)} {v : Version} {chosen : Entry Shard}
    (selected : exactReadRoot candidates v = some chosen) : chosen ∈ candidates ∧ chosen.frontier ≤ v := by
  have held := newest_mem (candidates.filter fun root => decide (root.frontier ≤ v)) selected
  simp only [List.mem_filter, decide_eq_true_eq] at held
  exact held

/-- One event of the version line: written at `version` by `shard` at `place`. -/
structure Event (Writer Key Value : Type) where
  version : Version
  shard : Writer
  place : Key
  row : Value

/-- A shard root's image: the tables it tracks, their last writes and what is flushed, and the version it covers. -/
structure RootImage (Tab : Type) where
  frontier : Version
  tables : List Tab
  lastWrite : Tab → Version
  flushed : Tab → Version

variable [DecidableEq Shard]

/-- One shard's part of an exact read at `v` (`plan_exact`, `fold_exact`): the events its root holds (its stream's,
at or below its frontier and flushed) and its stream's frames in `(frontier, v]`. -/
def part (history : List (Event Shard Place Row)) (tableOf : Row → Table) (shard : Shard) (root : RootImage Table)
    (v : Version) : List (Event Shard Place Row) :=
  history.filter (fun event => decide (event.shard = shard ∧ event.version ≤ root.frontier ∧
      event.version ≤ root.flushed (tableOf event.row))) ++
    history.filter (fun event => decide (event.shard = shard ∧ ¬ event.version ≤ root.frontier ∧ event.version ≤ v))

/-- The exact read at `v`: the union of every shard's part. -/
def exactRead (history : List (Event Shard Place Row)) (tableOf : Row → Table) (shards : List Shard)
    (roots : Shard → RootImage Table) (v : Version) : List (Event Shard Place Row) :=
  shards.flatMap fun shard => part history tableOf shard (roots shard) v

/-- What `image_complete` judges a shard's root against: its frontier, and every event of its stream at or below the
frontier is of a table it tracks, at or below that table's last write (`TableTries`' bookkeeping). -/
def Tracked (history : List (Event Shard Place Row)) (tableOf : Row → Table) (shard : Shard) (root : RootImage Table) :
    Prop :=
  ∀ event ∈ history, event.shard = shard → event.version ≤ root.frontier →
    tableOf event.row ∈ root.tables ∧ event.version ≤ root.lastWrite (tableOf event.row)

theorem part_shard {history : List (Event Shard Place Row)} {tableOf : Row → Table} {shard : Shard}
    {root : RootImage Table} {v : Version} {event : Event Shard Place Row}
    (inPart : event ∈ part history tableOf shard root v) : event.shard = shard := by
  simp only [part, List.mem_append, List.mem_filter, decide_eq_true_eq] at inPart
  rcases inPart with ⟨_, owned, _⟩ | ⟨_, owned, _⟩
  · exact owned
  · exact owned

/-- A shard's part, from a complete root that serves the read, is exactly its stream's events at or below `v`. -/
theorem a_part_is_its_stream_through_the_read {history : List (Event Shard Place Row)} {tableOf : Row → Table}
    {shard : Shard} {root : RootImage Table} {v : Version} (event : Event Shard Place Row)
    (serves : root.frontier ≤ v)
    (complete : imageComplete root.tables root.lastWrite root.flushed root.frontier)
    (tracked : Tracked history tableOf shard root) :
    event ∈ part history tableOf shard root v ↔ event ∈ history ∧ event.shard = shard ∧ event.version ≤ v := by
  simp only [part, List.mem_append, List.mem_filter, decide_eq_true_eq]
  constructor
  · intro found
    rcases found with ⟨held, owned, covered, _⟩ | ⟨held, owned, _, atRead⟩
    · exact ⟨held, owned, Version.le_trans covered serves⟩
    · exact ⟨held, owned, atRead⟩
  · intro found
    obtain ⟨held, owned, atRead⟩ := found
    by_cases covered : event.version ≤ root.frontier
    · have bound := tracked event held owned covered
      exact Or.inl ⟨held, owned, covered, Version.le_trans bound.2 (complete _ bound.1).1⟩
    · exact Or.inr ⟨held, owned, covered, atRead⟩

/-- F6: an exact read at `v`, built from every listed shard's root that serves `v` and is complete against its own
frontier, plus that shard's stream in `(frontier, v]`, sees exactly the events at or below `v`, each from the one shard
that wrote it, which is the shard owning its place at its version (V3). -/
theorem an_exact_read_sees_every_version_at_or_below_it {history : List (Event Shard Place Row)}
    {tableOf : Row → Table} {shards : List Shard} {roots : Shard → RootImage Table} {v : Version}
    (serves : ∀ shard ∈ shards, (roots shard).frontier ≤ v)
    (complete : ∀ shard ∈ shards,
      imageComplete (roots shard).tables (roots shard).lastWrite (roots shard).flushed (roots shard).frontier)
    (tracked : ∀ shard ∈ shards, Tracked history tableOf shard (roots shard))
    (listed : ∀ event ∈ history, event.shard ∈ shards) (event : Event Shard Place Row) :
    event ∈ exactRead history tableOf shards roots v ↔ event ∈ history ∧ event.version ≤ v := by
  simp only [exactRead, List.mem_flatMap]
  constructor
  · intro found
    obtain ⟨shard, inShards, inPart⟩ := found
    have read := (a_part_is_its_stream_through_the_read event (serves shard inShards) (complete shard inShards)
      (tracked shard inShards)).mp inPart
    exact ⟨read.1, read.2.2⟩
  · intro found
    obtain ⟨held, atRead⟩ := found
    have inShards := listed event held
    exact ⟨event.shard, inShards, (a_part_is_its_stream_through_the_read event (serves _ inShards)
      (complete _ inShards) (tracked _ inShards)).mpr ⟨held, rfl, atRead⟩⟩

/-- Each event an exact read sees comes from the part of the shard owning its place at its version. -/
theorem each_version_is_read_from_its_owner {history : List (Event Shard Place Row)} {tableOf : Row → Table}
    {roots : Shard → RootImage Table} {v : Version} (owner : Place → Version → Shard)
    (owned : ∀ event ∈ history, event.shard = owner event.place event.version)
    {shard : Shard} {event : Event Shard Place Row} (inPart : event ∈ part history tableOf shard (roots shard) v) :
    shard = owner event.place event.version := by
  have shardOf := part_shard inPart
  have held : event ∈ history := by
    simp only [part, List.mem_append, List.mem_filter] at inPart
    rcases inPart with ⟨held, _⟩ | ⟨held, _⟩
    · exact held
    · exact held
  rw [← shardOf]
  exact owned event held

/-- Control: a shard root whose frontier is above `v` reads, at `v`, an event above `v` that it covers. -/
theorem a_root_above_the_read_reads_above_it {history : List (Event Shard Place Row)} {tableOf : Row → Table}
    {shard : Shard} {root : RootImage Table} {v : Version} {event : Event Shard Place Row}
    (complete : imageComplete root.tables root.lastWrite root.flushed root.frontier)
    (tracked : Tracked history tableOf shard root) (held : event ∈ history) (owned : event.shard = shard)
    (covered : event.version ≤ root.frontier) (above : ¬ event.version ≤ v) :
    event ∈ part history tableOf shard root v ∧ ¬ event.version ≤ v := by
  refine ⟨?_, above⟩
  have bound := tracked event held owned covered
  simp only [part, List.mem_append, List.mem_filter, decide_eq_true_eq]
  exact Or.inl ⟨held, owned, covered, Version.le_trans bound.2 (complete _ bound.1).1⟩

/-- Control: a read that drops a listed shard misses every event of that shard's stream. -/
theorem a_dropped_shard_s_versions_are_missed {history : List (Event Shard Place Row)} {tableOf : Row → Table}
    {shards : List Shard} {roots : Shard → RootImage Table} {v : Version} {event : Event Shard Place Row}
    (dropped : event.shard ∉ shards) : event ∉ exactRead history tableOf shards roots v := by
  intro found
  simp only [exactRead, List.mem_flatMap] at found
  obtain ⟨shard, inShards, inPart⟩ := found
  rw [← part_shard inPart] at inShards
  exact dropped inShards

/-- Control: judging a shard's completeness against its log position under a nonzero offset fails where the
judgement against its frontier holds (F1's counterexample). -/
theorem judging_a_shard_against_its_position_fails :
    let frontier := alignedVersion 1 4
    let atFrontier : Nat → Version := fun _ => frontier
    imageComplete [7] atFrontier atFrontier frontier ∧ ¬ imageComplete [7] atFrontier atFrontier ⟨4⟩ :=
  a_frontier_above_its_position_is_the_bound

/-- With one shard (no entries, frontier = position), the exact read at the root's own frontier is F1's: every event
at or below the position, from the one root, which records no frontier. -/
theorem with_one_shard_it_is_the_image_theorem {history : List (Event Shard Place Row)} {tableOf : Row → Table}
    {home : Shard} {roots : Shard → RootImage Table} {through : Pos}
    (atPosition : (roots home).frontier = ⟨through⟩)
    (complete : imageComplete (roots home).tables (roots home).lastWrite (roots home).flushed (roots home).frontier)
    (tracked : Tracked history tableOf home (roots home))
    (alone : ∀ event ∈ history, event.shard = home) (event : Event Shard Place Row) :
    recordFrontier (roots home).frontier through = none ∧
      (event ∈ exactRead history tableOf [home] roots ⟨through⟩ ↔ event ∈ history ∧ event.version ≤ ⟨through⟩) := by
  refine ⟨by simp [atPosition, recordFrontier], ?_⟩
  apply an_exact_read_sees_every_version_at_or_below_it
  · intro shard inShards
    obtain rfl := List.mem_singleton.mp inShards
    exact Version.le_def.mpr (Nat.le_of_eq (congrArg Version.val atPosition))
  · intro shard inShards
    obtain rfl := List.mem_singleton.mp inShards
    exact complete
  · intro shard inShards
    obtain rfl := List.mem_singleton.mp inShards
    exact tracked
  · intro event held
    exact List.mem_singleton.mpr (alone event held)

end RTDB.Repr.ShardImage
