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

Home's root, which the same read lists, is published by `flush_home` (through `publish_roots`). Since 2de839ddcb it
judges `catalog.image_complete(beacon)` inside its exclusive group, against the beacon its root records as frontier,
before `write_root`; an incomplete image fails `rtdb/shard-image-incomplete` (Busy) out of the group's closure, so the
group's versions are holes, nothing of it is appended and the writer is not rebased (`flushHome`,
`a_published_home_root_is_complete`, `an_incomplete_home_image_appends_nothing_and_keeps_the_head`). So the union
theorem discharges the completeness of every listed root, home's included: each was published by `flush_shard` or by
`flush_home`. The entry `flush_home` returns names `Version(bound.through.0 - 1)` as its frontier, the beacon's version,
the `RootPublish` taking the group's next slot; this is read off the code, not modelled.

Production correspondence (`shells/shard-image.json`):
- `rust/crates/shard/src/catalog_flush.rs`: `CatalogFlush::flush_shard` (the check, its frontier, and its
  place before `write_root` and `writer.rebase`); `CatalogFlush::flush_home` (the check against `beacon`, Busy, before
  `write_root`, inside `append_exclusive`'s closure).
- `rust/crates/fold-persisted/src/catalog/pages/tables.rs`: `image_complete` is `RTDB.Repr.Flush.imageComplete`.
-/

namespace RTDB.Repr.ShardFlush

open RTDB.Repr.Flush RTDB.Repr.ShardImage

variable {Shard Place Row Table H L : Type}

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

/-- `flush_home` from the check on, inside its exclusive group: `judged` is `catalog.image_complete(beacon)`, against the
beacon its root records as frontier; `appended` is home's log with the group (its `Publish` records, the drop, the
`Beacon` and the `RootPublish`) appended, and `rebased` the head the writer is rebased on. Refused, the closure fails
before `write_root`: the group's versions are holes, `log` is unchanged and the writer keeps `head`. -/
def flushHome (judged : Bool) (root : RootImage Table) (head rebased : H) (log appended : L) : Flushed Table H × L :=
  if judged then (⟨some root, true, rebased⟩, appended) else (⟨none, false, head⟩, log)

/-- A root `flush_home` returns is complete against its own frontier, the beacon. -/
theorem a_published_home_root_is_complete {judged : Bool} {root published : RootImage Table} {head rebased : H}
    {log appended : L} (judges : Judges judged root)
    (returned : (flushHome judged root head rebased log appended).1.published = some published) :
    imageComplete published.tables published.lastWrite published.flushed published.frontier := by
  cases hj : judged
  · rw [hj] at returned
    simp [flushHome] at returned
  · rw [hj] at returned
    have same : root = published := by simpa [flushHome] using returned
    rw [← same]
    exact Iff.mp judges hj

/-- An incomplete home image writes no root, appends nothing to home's log, and leaves the writer's head unchanged. -/
theorem an_incomplete_home_image_appends_nothing_and_keeps_the_head (root : RootImage Table) (head rebased : H)
    (log appended : L) : flushHome false root head rebased log appended = (⟨none, false, head⟩, log) := rfl

/-- A root published by a flush that judged its image against the frontier it records: a shard's by `flush_shard`,
home's by `flush_home`. -/
def PublishedJudged (Head Log : Type) (root : RootImage Table) : Prop :=
  ∃ judged : Bool, Judges judged root ∧
    ((∃ head rebased : Head, (flushShard judged root head rebased).published = some root) ∨
      ∃ (head rebased : Head) (log appended : Log), (flushHome judged root head rebased log appended).1.published = some root)

/-- Every root a flush published, a shard's or home's, is complete against its own frontier. -/
theorem a_published_root_is_complete {root : RootImage Table} (published : PublishedJudged H L root) :
    imageComplete root.tables root.lastWrite root.flushed root.frontier := by
  obtain ⟨judged, judges, byShard | byHome⟩ := published
  · obtain ⟨head, rebased, returned⟩ := byShard
    exact a_published_shard_root_is_complete judges returned
  · obtain ⟨head, rebased, log, appended, returned⟩ := byHome
    exact a_published_home_root_is_complete judges returned

variable [DecidableEq Shard]

/-- F6 closed: an exact read at `v` across shard roots, each serving `v` and published by a flush that judged its image
complete against its own frontier (`flush_shard` for a shard, `flush_home` for home), plus each shard's stream in
`(frontier, v]`, sees exactly the events at or below `v`. -/
theorem an_exact_read_across_published_roots_sees_every_version_at_or_below_it
    {history : List (ShardImage.Event Shard Place Row)} {tableOf : Row → Table} {shards : List Shard}
    {roots : Shard → RootImage Table} {v : Version}
    (serves : ∀ shard ∈ shards, (roots shard).frontier ≤ v)
    (published : ∀ shard ∈ shards, PublishedJudged H L (roots shard))
    (tracked : ∀ shard ∈ shards, Tracked history tableOf shard (roots shard))
    (listed : ∀ event ∈ history, event.shard ∈ shards) (event : ShardImage.Event Shard Place Row) :
    event ∈ exactRead history tableOf shards roots v ↔ event ∈ history ∧ event.version ≤ v := by
  apply an_exact_read_sees_every_version_at_or_below_it serves _ tracked listed
  intro shard inShards
  exact a_published_root_is_complete (published shard inShards)

/-! ## Controls -/

namespace Controls

/-- One table whose last write, at 5, is flushed at 5, under a root whose frontier is 4: flushed past the frontier. -/
def pastTheFrontier : RootImage Nat := ⟨⟨4⟩, [0], fun _ => ⟨5⟩, fun _ => ⟨5⟩⟩

/-- Mutation: the check dropped: an incomplete root is published. -/
def flushShardUnchecked (root : RootImage Table) (_head rebased : H) : Flushed Table H := ⟨some root, true, rebased⟩

theorem dropping_the_check_publishes_an_incomplete_root :
    (flushShardUnchecked pastTheFrontier () ()).published = some pastTheFrontier ∧
      ¬ imageComplete pastTheFrontier.tables pastTheFrontier.lastWrite pastTheFrontier.flushed
        pastTheFrontier.frontier := by
  refine ⟨rfl, ?_⟩
  intro complete
  have late := (complete 0 (List.mem_singleton.mpr rfl)).2
  exact absurd (Version.le_def.mp late) (by decide)

/-- Mutation: home's check dropped (the root of roots before 2de839ddcb): home's incomplete root is published and its
group appended. -/
def flushHomeUnchecked (root : RootImage Table) (_head rebased : H) (_log appended : L) : Flushed Table H × L :=
  (⟨some root, true, rebased⟩, appended)

theorem dropping_home_s_check_publishes_an_incomplete_root_of_roots :
    (flushHomeUnchecked pastTheFrontier () () 0 1).1.published = some pastTheFrontier ∧
      (flushHomeUnchecked pastTheFrontier () () 0 1).2 = 1 ∧
      ¬ imageComplete pastTheFrontier.tables pastTheFrontier.lastWrite pastTheFrontier.flushed
        pastTheFrontier.frontier := by
  refine ⟨rfl, rfl, ?_⟩
  intro complete
  have late := (complete 0 (List.mem_singleton.mpr rfl)).2
  exact absurd (Version.le_def.mp late) (by decide)

/-- Mutation: the image judged against `Version(through.0)` (for home, against the beacon's log position rather than
the beacon) rather than the frontier: under an offset the root at
position 4 with frontier 5 is complete against its frontier and judged incomplete against its position, so a complete
root is refused, and the converse lets an incomplete one through. -/
theorem judging_against_the_position_misjudges :
    imageComplete [0] (fun _ : Nat => (⟨5⟩ : Version)) (fun _ => ⟨5⟩) ⟨5⟩ ∧
      ¬ imageComplete [0] (fun _ : Nat => (⟨5⟩ : Version)) (fun _ => ⟨5⟩) ⟨4⟩ := by
  refine ⟨?_, ?_⟩
  · intro table _
    exact ⟨Version.le_def.mpr (Nat.le_refl 5), Version.le_def.mpr (Nat.le_refl 5)⟩
  · intro complete
    have late := (complete 0 (List.mem_singleton.mpr rfl)).2
    exact absurd (Version.le_def.mp late) (by decide)

end Controls

end RTDB.Repr.ShardFlush
