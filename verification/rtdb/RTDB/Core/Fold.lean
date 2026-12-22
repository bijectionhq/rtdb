import RTDB.Core.History
import Logkeeper.Fold

namespace RTDB.Core

structure Machine (S B : Type) where
  init : S
  apply : S → B → S

def Machine.product (left : Machine S E) (right : Machine T E) : Machine (S × T) E :=
  ⟨(left.init, right.init), fun (s, t) e => (left.apply s e, right.apply t e)⟩

def Machine.run (m : Machine S E) (h : List E) : S := h.foldl m.apply m.init

def applyEntry (m : Machine S (Batch V)) (s : S) : Entry V → S
  | .batch b => m.apply s b
  | _ => s

/-- The replay of a database log: `Logkeeper.Fold.machine (applyEntry m)` run from `m.init`.
    Its checkpoint law is `Logkeeper.Fold.machine_checkpoint`. -/
def fold (m : Machine S (Batch V)) (h : List (Entry V)) : S := h.foldl (applyEntry m) m.init

theorem fold_congr (m n : Machine S (Batch V)) (h : List (Entry V))
    (init : m.init = n.init) (step : ∀ s b, m.apply s b = n.apply s b) :
    fold m h = fold n h := by
  have sameApply : applyEntry m = applyEntry n := by
    funext s e
    cases e <;> simp [applyEntry, step]
  simp [fold, init, sameApply]

theorem control_invariance (m : Machine S (Batch V)) (h : List (Entry V)) :
    fold m h = fold m (h.filter Entry.isBatch) := by
  unfold fold
  generalize m.init = s
  induction h generalizing s with
  | nil => rfl
  | cons e h ih =>
    cases e <;> simp only [List.filter_cons, Entry.isBatch, Bool.false_eq_true,
      ite_true, ite_false, List.foldl_cons, applyEntry, ih]

/-- Each component of the product machine is a view maintained by that
    component's machine (`Logkeeper.Fold.Morphism.machine_view`, one entry
    for one entry). -/
theorem product_fold (left : Machine S E) (right : Machine T E) (h : List E) :
    (left.product right).run h = (left.run h, right.run h) :=
  Prod.ext
    ((Logkeeper.Fold.Morphism.machine_view (left.product right).apply left.apply (fun e => [e]) Prod.fst
      (fun s e => by cases s; rfl) (left.product right).init h).trans
      (by rw [List.flatMap_singleton']; rfl))
    ((Logkeeper.Fold.Morphism.machine_view (left.product right).apply right.apply (fun e => [e]) Prod.snd
      (fun s e => by cases s; rfl) (left.product right).init h).trans
      (by rw [List.flatMap_singleton']; rfl))

theorem replay_from_exact (codec : ChainCodec) (d : Incarnation) (h : List (StoredEntry V))
    (first last : Pos) (frame : Framed V) (member : frame ∈ seg codec d h first last) :
    frame.header.replayFrom = newestAnnounce (h.take (frame.pos - 1)) := by
  obtain ⟨⟨stored, i⟩, _, chosen⟩ := List.mem_filterMap.mp member
  dsimp only at chosen
  split at chosen
  · cases chosen
    simp
  · cases chosen

namespace Intake

/-- A model only. Production carries no intake number. What applies a request once is its receipt
(`RTDB.System.OneDecision.one_decision_per_slot`). -/
abbrev Watermarks := Src → Option Coord

def empty : Watermarks := fun _ => none

instance (a b : Coord) : Decidable (a < b) :=
  inferInstanceAs (Decidable (a.t < b.t ∨ (a.t = b.t ∧ a.ord < b.ord)))

def admissible (hw : Watermarks) (i : Intake) : Bool :=
  match hw i.src with
  | none => true
  | some prev => decide (prev < i.coord)

def advance (hw : Watermarks) (i : Intake) : Watermarks :=
  if admissible hw i then fun s => if s = i.src then some i.coord else hw s else hw

def machine (logical : Machine S (Batch V)) : Machine (S × Watermarks) (Batch V) :=
  ⟨(logical.init, empty), fun state batch =>
    match batch.intake with
    | none => (logical.apply state.1 batch, state.2)
    | some i =>
      if admissible state.2 i then (logical.apply state.1 batch, advance state.2 i) else state⟩

theorem stale_batch_skipped (logical : Machine S (Batch V)) (state : S × Watermarks)
    (batch : Batch V) (intake : batch.intake = some i) (stale : admissible state.2 i = false) :
    (machine logical).apply state batch = state := by
  simp [machine, intake, stale]

def accepts (hw : Watermarks) : List (Intake × Pos) → List (Intake × Pos)
  | [] => []
  | (i, p) :: rest =>
    if admissible hw i then (i, p) :: accepts (advance hw i) rest else accepts hw rest

def submissions (h : List (Option (Entry V))) : List (Intake × Pos) :=
  h.zipIdx.filterMap fun (entry, i) => match entry with
    | some (.batch b) => b.intake.map (·, i + 1)
    | _ => none

def applied (h : List (Option (Entry V))) : List (Intake × Pos) := accepts empty (submissions h)

def watermarks (logical : Machine S (Batch V)) (h : List (Entry V)) : Watermarks :=
  (fold (machine logical) h).2

def resumePoint (hw : Watermarks) : Option Coord :=
  (hw .source).map fun c => ⟨c.t, c.ord + 1⟩

theorem coord_lt_trans {a b c : Coord} (ab : a < b) (bc : b < c) : a < c := by
  change Coord.Lt a b at ab
  change Coord.Lt b c at bc
  change Coord.Lt a c
  unfold Coord.Lt at *
  rcases ab with ab | ⟨ab, ordAB⟩
  · rcases bc with bc | ⟨bc, _⟩
    · exact Or.inl (Int.lt_trans ab bc)
    · exact Or.inl (bc ▸ ab)
  · rcases bc with bc | ⟨bc, ordBC⟩
    · exact Or.inl (ab.symm ▸ bc)
    · exact Or.inr ⟨ab.trans bc, Nat.lt_trans ordAB ordBC⟩

theorem coord_lt_irrefl (a : Coord) : ¬ a < a := by
  change ¬ Coord.Lt a a
  simp [Coord.Lt]

def Extends (before after : Watermarks) : Prop :=
  ∀ s c, before s = some c → ∃ next, after s = some next ∧ (c = next ∨ c < next)

theorem extends_refl (hw : Watermarks) : Extends hw hw := by
  intro s c known
  exact ⟨c, known, Or.inl rfl⟩

theorem extends_trans (ab : Extends a b) (bc : Extends b c) : Extends a c := by
  intro s old known
  obtain ⟨mid, happened, next⟩ := ab s old known
  obtain ⟨last, reaches, later⟩ := bc s mid happened
  refine ⟨last, reaches, ?_⟩
  rcases next with rfl | earlier
  · exact later
  rcases later with rfl | later
  · exact Or.inr earlier
  · exact Or.inr (coord_lt_trans earlier later)

theorem advance_extends (hw : Watermarks) (i : Intake) : Extends hw (advance hw i) := by
  intro s old known
  by_cases accepted : admissible hw i = true
  · by_cases same : s = i.src
    · subst s
      exact ⟨i.coord, by simp [advance, accepted], Or.inr (by simpa [admissible, known] using accepted)⟩
    · refine ⟨old, ?_, Or.inl rfl⟩
      unfold advance
      rw [ite_eq_left accepted]
      exact (ite_eq_right same).trans known
  · exact ⟨old, by simp [advance, accepted, known], Or.inl rfl⟩

theorem step_extends (logical : Machine S (Batch V)) (state : S × Watermarks) (entry : Entry V) :
    Extends state.2 (applyEntry (machine logical) state entry).2 := by
  cases entry with
  | batch b =>
    cases intake : b.intake with
    | none => simpa [applyEntry, machine, intake] using extends_refl state.2
    | some i =>
      by_cases good : admissible state.2 i = true
      · simpa [applyEntry, machine, intake, good] using advance_extends state.2 i
      · simpa [applyEntry, machine, intake, good] using extends_refl state.2
  | _ => exact extends_refl state.2

theorem foldl_extends (logical : Machine S (Batch V)) (state : S × Watermarks) (h : List (Entry V)) :
    Extends state.2 (h.foldl (applyEntry (machine logical)) state).2 := by
  induction h generalizing state with
  | nil => exact extends_refl state.2
  | cons entry rest ih => exact extends_trans (step_extends logical state entry) (ih _)

theorem intake_monotone (logical : Machine S (Batch V)) (p q : List (Entry V)) :
    Extends (watermarks logical p) (watermarks logical (p ++ q)) := by
  rw [watermarks, watermarks, fold, fold, Logkeeper.Fold.machine_checkpoint]
  exact foldl_extends logical _ q

theorem accepts_above (hw : Watermarks) (entries : List (Intake × Pos)) (i : Intake) (p : Pos)
    (member : (i, p) ∈ accepts hw entries) (old : hw i.src = some prev) : prev < i.coord := by
  induction entries generalizing hw prev with
  | nil => simp [accepts] at member
  | cons next rest ih =>
    obtain ⟨j, q⟩ := next
    by_cases accept : admissible hw j = true
    · simp [accepts, accept] at member
      rcases member with ⟨rfl, rfl⟩ | member
      · simpa [admissible, old] using accept
      · obtain ⟨mid, known, grew⟩ := advance_extends hw j i.src prev old
        have newer := ih _ member known
        rcases grew with rfl | grew
        · exact newer
        · exact coord_lt_trans grew newer
    · exact ih hw (by simpa [accepts, accept] using member) old

theorem accepts_nodup (hw : Watermarks) (entries : List (Intake × Pos)) :
    ((accepts hw entries).map Prod.fst).Nodup := by
  induction entries generalizing hw with
  | nil => simp [accepts]
  | cons next rest ih =>
    obtain ⟨i, p⟩ := next
    by_cases accept : admissible hw i = true
    · simp only [accepts, accept, ite_true, List.map_cons, List.nodup_cons]
      refine ⟨?_, ih _⟩
      intro duplicate
      obtain ⟨⟨j, q⟩, member, same⟩ := List.mem_map.mp duplicate
      change j = i at same
      subst j
      exact coord_lt_irrefl i.coord (accepts_above _ _ _ _ member (by simp [advance, accept]))
    · simpa [accepts, accept] using ih hw

theorem source_resolved_at_most_once (h : List (Option (Entry V))) :
    ((applied h).map Prod.fst).Nodup := accepts_nodup _ _

abbrev ResumesExactly (resume : Watermarks → Option Coord) (logical : Machine S (Batch V))
    (h : List (Entry V)) (installed : Watermarks) : Prop :=
  resume installed = resume (watermarks logical h) ∧
    ∀ c, installed .source = some c → resume installed = some ⟨c.t, c.ord + 1⟩

theorem resume_exact (logical : Machine S (Batch V)) (h : List (Entry V)) (installed : Watermarks)
    (exactInstall : installed = watermarks logical h) :
    ResumesExactly resumePoint logical h installed := by
  exact ⟨congrArg resumePoint exactInstall, fun c known => by simp [resumePoint, known]⟩


theorem resume_is_first_after_watermark (hw : Watermarks) (c next : Coord)
    (known : hw .source = some c) (resuming : resumePoint hw = some resume) :
    c < next ↔ resume = next ∨ resume < next := by
  have position : (⟨c.t, c.ord + 1⟩ : Coord) = resume := by simpa [resumePoint, known] using resuming
  subst resume
  change Coord.Lt c next ↔ { t := c.t, ord := c.ord + 1 } = next ∨
    Coord.Lt { t := c.t, ord := c.ord + 1 } next
  cases c with
  | mk time ord =>
    cases next with
    | mk nextTime nextOrd =>
      simp only [Coord.Lt, Coord.mk.injEq]
      constructor
      · rintro (earlier | ⟨same, ordinal⟩)
        · exact Or.inr (Or.inl earlier)
        · by_cases nearest : ord + 1 = nextOrd
          · exact Or.inl ⟨same, nearest⟩
          · exact Or.inr (Or.inr ⟨same, by omega⟩)
      · rintro (⟨same, ordinal⟩ | (earlier | ⟨same, ordinal⟩))
        · exact Or.inr ⟨same, by omega⟩
        · exact Or.inl earlier
        · exact Or.inr ⟨same, by omega⟩

end Intake
end RTDB.Core
