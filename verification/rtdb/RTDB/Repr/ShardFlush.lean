import RTDB.Repr.ShardImage

/-!
SHARD-v1 F6: a shard's flush publishes its root only when its image is complete (SHARD-v1 §0, §8, §11 F6; FL-3(a)).

`flush_shard` builds the catalog it would publish, records `with_frontier(frontier, through)`, and judges
`catalog.image_complete(frontier)` against that same frontier, never against `Version(through.0)`. A complete image is
written (`write_root`), returned as the shard's `ShardRoot`, and the writer rebased on it; an incomplete one fails
`rtdb/shard-image-incomplete` (Busy) before any root is written, leaving the writer's head unchanged
(`a_published_shard_root_is_complete`, `an_incomplete_image_writes_no_root_and_keeps_the_head`). So every shard root
an exact read across shard roots lists is complete against its own frontier, which discharges the `complete` premise of
`RTDB.Repr.ShardImage.an_exact_read_sees_every_version_at_or_below_it` for the roots `flush_shard` published
(`an_exact_read_across_published_roots_sees_every_version_at_or_below_it`).

Home's root, which the same read lists, is published by `flush_home`, which does not judge `image_complete`; the
theorem takes it as published by a flush that judged it (see the question under F6 in PROOF-TASKS.md).

Production correspondence (`shells/shard-image.json`):
- `rust/crates/writer/src/multi/shard/catalog_flush.rs`: `CatalogFlush::flush_shard` (the check, its frontier, and its
  place before `write_root` and `writer.rebase`).
- `rust/crates/fold-persisted/src/catalog/pages/tables.rs`: `image_complete` is `RTDB.Repr.Flush.imageComplete`.
-/

namespace RTDB.Repr.ShardFlush

open RTDB.Repr.Flush RTDB.Repr.ShardImage

variable {Shard Place Row Table H : Type}

/-- What `flush_shard` leaves: the root it returns (`none` for the Busy refusal), whether it wrote a root, and the
writer's head. -/
structure Flushed (Tab Head : Type) where
  published : Option (RootImage Tab)
  written : Bool
  head : Head

/-- `catalog.image_complete(frontier)` decides `imageComplete` against the frontier the root records. -/
def Judges (judged : Bool) (root : RootImage Table) : Prop :=
  judged = true ↔ imageComplete root.tables root.lastWrite root.flushed root.frontier

/-- `flush_shard` from the check on: `judged` is `catalog.image_complete(frontier)`; `rebased` is the head the writer
is rebased on once the root is written. -/
def flushShard (judged : Bool) (root : RootImage Table) (head rebased : H) : Flushed Table H :=
  if judged then ⟨some root, true, rebased⟩ else ⟨none, false, head⟩

/-- A root `flush_shard` returns is complete against its own frontier. -/
theorem a_published_shard_root_is_complete {judged : Bool} {root published : RootImage Table} {head rebased : H}
    (judges : Judges judged root) (returned : (flushShard judged root head rebased).published = some published) :
    imageComplete published.tables published.lastWrite published.flushed published.frontier := by
  cases hj : judged
  · rw [hj] at returned
    simp [flushShard] at returned
  · rw [hj] at returned
    have same : root = published := by simpa [flushShard] using returned
    rw [← same]
    exact Iff.mp judges hj

/-- An incomplete image fails before any root is written, and the writer's head is unchanged. -/
theorem an_incomplete_image_writes_no_root_and_keeps_the_head (root : RootImage Table) (head rebased : H) :
    flushShard false root head rebased = ⟨none, false, head⟩ := rfl

/-- `flush_shard` returns no root exactly when it writes none, and then leaves the head as it was. -/
theorem a_flush_that_returns_no_root_wrote_none {judged : Bool} {root : RootImage Table} {head rebased : H}
    (refused : (flushShard judged root head rebased).published = none) :
    (flushShard judged root head rebased).written = false ∧ (flushShard judged root head rebased).head = head := by
  cases judged
  · exact ⟨rfl, rfl⟩
  · simp [flushShard] at refused

variable [DecidableEq Shard]

/-- F6 closed: an exact read at `v` across shard roots, each serving `v` and published by a flush that judged its image
complete against its own frontier, plus each shard's stream in `(frontier, v]`, sees exactly the events at or below
`v`. -/
theorem an_exact_read_across_published_roots_sees_every_version_at_or_below_it
    {history : List (Event Shard Place Row)} {tableOf : Row → Table} {shards : List Shard}
    {roots : Shard → RootImage Table} {v : Version}
    (serves : ∀ shard ∈ shards, (roots shard).frontier ≤ v)
    (published : ∀ shard ∈ shards, ∃ (judged : Bool) (head rebased : H),
      Judges judged (roots shard) ∧ (flushShard judged (roots shard) head rebased).published = some (roots shard))
    (tracked : ∀ shard ∈ shards, Tracked history tableOf shard (roots shard))
    (listed : ∀ event ∈ history, event.shard ∈ shards) (event : Event Shard Place Row) :
    event ∈ exactRead history tableOf shards roots v ↔ event ∈ history ∧ event.version ≤ v := by
  apply an_exact_read_sees_every_version_at_or_below_it serves _ tracked listed
  intro shard inShards
  obtain ⟨judged, head, rebased, judges, returned⟩ := published shard inShards
  exact a_published_shard_root_is_complete judges returned

/-! ## Controls -/

namespace Controls

/-- One table whose last write, at 5, is flushed at 5, under a root whose frontier is 4: flushed past the frontier. -/
def pastTheFrontier : RootImage Nat := ⟨⟨4⟩, [0], fun _ => ⟨5⟩, fun _ => ⟨5⟩⟩

/-- Mutation: the check dropped: an incomplete root is published. -/
def flushShardUnchecked (root : RootImage Table) (head rebased : H) : Flushed Table H := ⟨some root, true, rebased⟩

theorem dropping_the_check_publishes_an_incomplete_root :
    (flushShardUnchecked pastTheFrontier () ()).published = some pastTheFrontier ∧
      ¬ imageComplete pastTheFrontier.tables pastTheFrontier.lastWrite pastTheFrontier.flushed
        pastTheFrontier.frontier := by
  refine ⟨rfl, ?_⟩
  intro complete
  have bound := (complete 0 (List.mem_singleton.mpr rfl)).2
  exact absurd (Version.le_def.mp bound) (by decide)

/-- Mutation: the image judged against `Version(through.0)` rather than the frontier: under an offset the root at
position 4 with frontier 5 is complete against its frontier and judged incomplete against its position, so a complete
root is refused, and the converse lets an incomplete one through. -/
theorem judging_against_the_position_misjudges :
    imageComplete [0] (fun _ : Nat => (⟨5⟩ : Version)) (fun _ => ⟨5⟩) ⟨5⟩ ∧
      ¬ imageComplete [0] (fun _ : Nat => (⟨5⟩ : Version)) (fun _ => ⟨5⟩) ⟨4⟩ := by
  refine ⟨?_, ?_⟩
  · intro table _
    exact ⟨Version.le_def.mpr (Nat.le_refl 5), Version.le_def.mpr (Nat.le_refl 5)⟩
  · intro complete
    have bound := (complete 0 (List.mem_singleton.mpr rfl)).2
    exact absurd (Version.le_def.mp bound) (by decide)

end Controls

end RTDB.Repr.ShardFlush
