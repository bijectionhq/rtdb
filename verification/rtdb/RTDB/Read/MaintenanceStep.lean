import RTDB.Read.Removal

set_option autoImplicit false

/-!
# RTDB.Read.MaintenanceStep

What maintenance may change of a history that is still read: nothing.

A merge, a roll-up, a tier move or a rebuild works from a root it read some time ago and takes its place in one append.
While it was built a reader may have pinned an old cut, a hold may have been placed, the history may have been restored.
So the append is judged again by the bounds that hold there (`admits`, linked to
`fold-persisted/src/catalog_image/pages/publication_step.rs` `bounds_hold` by the area `compaction_step`).

* A step that drops old versions keeps every answer from its horizon on. That is the law of one merge
  (`Removal.only_what_was_meant_to_go`, and Verus `a_merge_loses_only_what_an_erase_hides`), and it is the premise
  `Step.Keeps` here. An admitted step has its horizon at or below the first time anything may still read, so the cut of
  every reader and hold is above it (`an_admitted_run_changes_no_readable_answer`). A crash leaves the steps appended before
  it, which are such a run too.
* The same step keeps every version from its horizon on that no erase takes, also one that a later write replaced at once
  (Verus `a_version_from_the_floor_on_stays`, here `Step.KeepsFrom`). So a history read after any run of admitted steps has
  every version from the floor on (`an_admitted_run_keeps_every_version_from_the_floor`). The change feed needs this. The
  answers at a cut do not.
* A step that rewrites files after a restore reads them under the restore's cap, and its output is read whole
  (`an_admitted_rewrite_keeps_every_row`). One planned before the restore brings the undone rows back
  (`a_rewrite_from_before_a_restore_revives_an_undone_row`).

By reading: the writer takes `kept` as the lowest of the history floor, the scoped holds, the stored pins and the pins of its
running reads, on the task that also places them, so none appears between the check and the append.
-/

namespace RTDB.Read.MaintenanceStep

open RTDB.Read.VisibleWindow

/-- Every receipt left out must be covered by the retry floor of this head. -/
def receiptsCovered (required witnessed : Option Int) : Prop :=
  ∀ floor, required = some floor → ∃ time, witnessed = some time ∧ floor ≤ time

def dropCovered (claim dead : Option Nat) : Prop :=
  ∀ below, claim = some below → ∃ stop, dead = some stop ∧ below ≤ stop

theorem reclaimed_before_witness (floor retry : Int) (witnessed : Option Int)
    (covered : receiptsCovered (some floor) witnessed) (reclaimed : retry < floor) :
    ∃ time, witnessed = some time ∧ retry < time := by
  obtain ⟨time, seen, bound⟩ := covered floor rfl
  exact ⟨time, seen, Int.lt_of_lt_of_le reclaimed bound⟩

theorem omitted_before_drop (below position : Nat) (dead : Option Nat)
    (covered : dropCovered (some below) dead) (omitted : position < below) :
    ∃ stop, dead = some stop ∧ position < stop := by
  obtain ⟨stop, seen, bound⟩ := covered below rfl
  exact ⟨stop, seen, Nat.lt_of_lt_of_le omitted bound⟩

theorem no_witness_iff_no_claim (required : Option Int) (claim : Option Nat) :
    (receiptsCovered required none ∧ dropCovered claim none) ↔ required = none ∧ claim = none := by
  cases required <;> cases claim <;> simp [receiptsCovered, dropCovered]

#print axioms no_witness_iff_no_claim
#print axioms reclaimed_before_witness
#print axioms omitted_before_drop

/-- Whether a publication may take its place: it drops nothing a read may still ask for, and it rewrites no file that a
later restore capped. -/
def admits (horizon : Option Int) (kept : Int) (rewrites : Bool) (base : Nat) (restore : Option Nat) : Bool :=
  (match horizon with | some first => decide (first ≤ kept) | none => true) &&
    (!rewrites || match restore with | some at_ => decide (at_ ≤ base) | none => true)

variable {V : Type}

/-! Dropped versions. -/

/-- What a read at `cut` shows of one key at `t`. -/
def answer (history : List (Version V)) (cut : Nat) (t : Int) : Option (Version V) :=
  show_ (history.filter (fun v => decide (v.at_ ≤ cut))) t

/-- One publication: the bounds at its append, and the key's history before and after it. -/
structure Step (V : Type) where
  horizon : Option Int
  kept : Int
  rewrites : Bool
  base : Nat
  restore : Option Nat
  before : List (Version V)
  after : List (Version V)

/-- The law of one merge: the answers at every cut from the horizon on are the same. `time` is the time of a cut. -/
def Step.Keeps (time : Nat → Int) (s : Step V) : Prop :=
  ∀ cut t, (∀ first, s.horizon = some first → first ≤ time cut) → answer s.after cut t = answer s.before cut t

def Step.Admitted (s : Step V) : Prop := admits s.horizon s.kept s.rewrites s.base s.restore = true

/-- Steps in the order of their appends, each from the history the one before it left. -/
inductive Run : List (Version V) → List (Step V) → List (Version V) → Prop
  | nil (history : List (Version V)) : Run history [] history
  | cons (s : Step V) (rest : List (Step V)) (last : List (Version V)) (later : Run s.after rest last) :
      Run s.before (s :: rest) last

/-- A cut that something could still read at each append of a run reads the same after the whole run. -/
theorem an_admitted_run_changes_no_readable_answer (time : Nat → Int) {first last : List (Version V)}
    {steps : List (Step V)} (run : Run first steps last) (cut : Nat) (t : Int)
    (keeps : ∀ s, s ∈ steps → s.Keeps time) (admitted : ∀ s, s ∈ steps → s.Admitted)
    (readable : ∀ s, s ∈ steps → s.kept ≤ time cut) :
    answer last cut t = answer first cut t := by
  induction run with
  | nil _ => rfl
  | cons s rest last later ih =>
    have here : answer s.after cut t = answer s.before cut t := by
      apply keeps s List.mem_cons_self cut t
      intro horizon given
      have bounds := admitted s List.mem_cons_self
      have low := readable s List.mem_cons_self
      unfold Step.Admitted admits at bounds
      rw [given] at bounds
      simp only [Bool.and_eq_true, decide_eq_true_eq] at bounds
      omega
    have tail := ih (fun r held => keeps r (List.mem_cons_of_mem s held))
      (fun r held => admitted r (List.mem_cons_of_mem s held)) (fun r held => readable r (List.mem_cons_of_mem s held))
    exact tail.trans here

/-! Whole histories. -/

/-- The law of one merge about versions, not answers: one from the horizon on stays, unless an erase takes it. -/
def Step.KeepsFrom (time : Nat → Int) (erased : Version V → Prop) (s : Step V) : Prop :=
  ∀ v, v ∈ s.before → ¬ erased v → (∀ first, s.horizon = some first → first ≤ time v.at_) → v ∈ s.after

/-- A version from the floor on is in the history after any run of admitted steps. `floor` holds of a history floor that
never falls: each step kept what was readable at its append, and the floor of the reader is that one or a later one. -/
theorem an_admitted_run_keeps_every_version_from_the_floor (time : Nat → Int) (erased : Version V → Prop)
    {first last : List (Version V)} {steps : List (Step V)} (run : Run first steps last) (v : Version V)
    (written : v ∈ first) (stands : ¬ erased v) (keeps : ∀ s, s ∈ steps → s.KeepsFrom time erased)
    (admitted : ∀ s, s ∈ steps → s.Admitted) (floor : ∀ s, s ∈ steps → s.kept ≤ time v.at_) : v ∈ last := by
  induction run with
  | nil _ => exact written
  | cons s rest last later ih =>
    have here : v ∈ s.after := by
      apply keeps s List.mem_cons_self v written stands
      intro horizon given
      have bounds := admitted s List.mem_cons_self
      have low := floor s List.mem_cons_self
      unfold Step.Admitted admits at bounds
      rw [given] at bounds
      simp only [Bool.and_eq_true, decide_eq_true_eq] at bounds
      omega
    exact ih here (fun r held => keeps r (List.mem_cons_of_mem s held))
      (fun r held => admitted r (List.mem_cons_of_mem s held)) (fun r held => floor r (List.mem_cons_of_mem s held))

def lateVersion : Version Nat := ⟨0, 10, false, 5, 1⟩
def lateStep : Step Nat := ⟨some 6, 5, false, 0, none, [lateVersion], []⟩

/-- Control: a horizon above the floor takes a version that the feed still owes, and only the bound refuses the step. -/
theorem a_horizon_above_the_floor_loses_a_version :
    lateStep.KeepsFrom Int.ofNat (fun _ => False) ∧ lateStep.kept ≤ Int.ofNat lateVersion.at_ ∧
      lateVersion ∈ lateStep.before ∧ lateVersion ∉ lateStep.after ∧ ¬ lateStep.Admitted := by
  refine ⟨?_, by show (5 : Int) ≤ Int.ofNat 5; decide, List.mem_singleton.mpr rfl, ?_, ?_⟩
  · intro v member _ low
    have same : v = lateVersion := List.mem_singleton.mp member
    have bound : (6 : Int) ≤ Int.ofNat v.at_ := low 6 rfl
    rw [same] at bound
    exact absurd bound (by show ¬ (6 : Int) ≤ Int.ofNat 5; decide)
  · intro held
    have none_ : lateVersion ∈ ([] : List (Version Nat)) := held
    cases none_
  · show ¬ (admits (some 6) 5 false 0 none = true)
    decide

/-! Restored files. -/

/-- A file of a catalog: the position its publication took, and its rows. -/
structure File (V : Type) where
  admitted : Nat
  rows : List (Version V)

/-- The last restore: the position it took, and the cut it went back to. -/
structure Restore where
  at_ : Nat
  target : Nat

/-- What a read finds in a file: a file from before the restore only up to the restored cut. -/
def File.read (restore : Option Restore) (f : File V) : List (Version V) :=
  match restore with
  | none => f.rows
  | some r => if f.admitted < r.at_ then f.rows.filter (fun v => decide (v.at_ ≤ r.target)) else f.rows

def held (restore : Option Restore) (files : List (File V)) : List (Version V) := files.flatMap (File.read restore)

/-- The restore a job planned at `base` knows. -/
def known (restore : Option Restore) (base : Nat) : Option Restore := restore.filter (fun r => decide (r.at_ ≤ base))

/-- The output of a rewrite planned at `base`, admitted at `at_`. -/
def rewritten (restore : Option Restore) (base at_ : Nat) (inputs : List (File V)) : File V :=
  ⟨at_, held (known restore base) inputs⟩

theorem an_admitted_rewrite_keeps_every_row (horizon : Option Int) (kept : Int) (restore : Option Restore)
    (base at_ : Nat) (inputs rest : List (File V)) (order : base < at_)
    (admitted : admits horizon kept true base (restore.map Restore.at_) = true) :
    held restore (rewritten restore base at_ inputs :: rest) = held restore (inputs ++ rest) := by
  have same : (rewritten restore base at_ inputs).read restore = held restore inputs := by
    cases restore with
    | none => rfl
    | some r =>
      have planned : r.at_ ≤ base := by
        unfold admits at admitted
        simp only [Option.map_some, Bool.and_eq_true, Bool.not_true, Bool.false_or, decide_eq_true_eq] at admitted
        exact admitted.2
      have after : ¬ at_ < r.at_ := by omega
      simp [rewritten, File.read, known, Option.filter, planned, after]
  simp only [held, List.flatMap_cons, List.flatMap_append] at same ⊢
  rw [same]

/-- Control: version 5 was undone by a restore at position 7 to cut 3. A rewrite planned at 6 and appended at 8 holds it, and
is read whole. -/
theorem a_rewrite_from_before_a_restore_revives_an_undone_row :
    let restore : Option Restore := some ⟨7, 3⟩
    let file : File Nat := ⟨5, [⟨0, 10, false, 5, 1⟩]⟩
    ((held restore [file]).map Version.value = []) ∧
      ((held restore [rewritten restore 6 8 [file]]).map Version.value = [1]) ∧
      admits none 0 true 6 (some 7) = false := by decide

/-- Control: a horizon above a pinned time takes the version the pinned read shows. -/
theorem a_horizon_above_a_pin_changes_its_answer :
    let old : Version Nat := ⟨0, 10, false, 1, 7⟩
    let new : Version Nat := ⟨0, 10, false, 5, 8⟩
    ((answer [new, old] 3 4).map Version.value = some 7) ∧ ((answer [new] 3 4).map Version.value = none) ∧
      admits (some 5) 3 false 0 none = false := by decide

#print axioms an_admitted_run_changes_no_readable_answer
#print axioms an_admitted_run_keeps_every_version_from_the_floor
#print axioms an_admitted_rewrite_keeps_every_row

end RTDB.Read.MaintenanceStep
