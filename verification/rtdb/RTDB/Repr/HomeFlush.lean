import RTDB.Repr.Flush

/-! A retained Home catalog has a physical identity and an authenticated
logical frontier. Image completeness is judged at that frontier.

The product binding is `Catalog::image_complete` in
`rust/crates/fold-persisted/src/catalog/pages/tables.rs`, used by
`FlushWriter::park_as` and `FlushWriter::publish_catalog` when checking the candidate root.
-/

namespace RTDB.Repr.HomeFlush

open RTDB.Repr.Flush

variable {Table H L : Type}

structure RootImage (Tab : Type) where
  frontier : Version
  tables : List Tab
  lastWrite : Tab → Version
  flushed : Tab → Version

structure Flushed (Tab Head : Type) where
  published : Option (RootImage Tab)
  written : Bool
  head : Head

/-- `catalog.image_complete(frontier)` decides `imageComplete` against the frontier the root records. -/
def Judges (judged : Bool) (root : RootImage Table) : Prop :=
  judged = true ↔ imageComplete root.tables root.lastWrite root.flushed root.frontier

/-- The checked Home publication selects the rebased head and appended log only after judging the image. -/
def flushHome (judged : Bool) (root : RootImage Table) (head rebased : H) (log appended : L) : Flushed Table H × L :=
  if judged then (⟨some root, true, rebased⟩, appended) else (⟨none, false, head⟩, log)

/-- A published candidate is complete against its recorded frontier. -/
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

/-! ## Controls -/

namespace Controls

/-- An image through physical position 4 may be complete at authenticated frontier 5. -/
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

end RTDB.Repr.HomeFlush
