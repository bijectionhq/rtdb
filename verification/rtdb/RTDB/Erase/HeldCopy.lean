import Std

set_option autoImplicit false

/-!
# RTDB.Erase.HeldCopy

A copy under a legal hold is readable until its release, through every step of the history of its database.

An erase under a hold masks its sources and writes a copy of each to `sys.held` in the same decision. An in-place restore
undoes every row above its cut by a cap on the files the catalog holds, and it undoes no erase. If the cap also covered the
copies, a source would stay erased with no copy of it left. So the files of the tables that survive a restore
(`rtdb_value::id::survives_restore`) take the caps of births alone (`ForkCap::of_file`; Verus `decided_once` `inherited`),
in every read and in every rewrite.

`survives` is that choice. With it, `a_kept_copy_stays` holds for each step and `an_erased_source_keeps_its_copy` for a whole
history. `a_released_copy_does_not_return` holds with it or without it. Without it, `a_capped_copy_is_lost` and
`a_rewrite_makes_the_loss_final` are the fault.

A step here writes and flushes at once, since a restore refuses a head with rows in no file. The births' caps are fixed: a
fork is the start of another database, which holds what its parent held at the cut.
-/

namespace RTDB.Erase.HeldCopy

/-- A cap over each file the catalog admitted at or before `through`: it hides what was written after `position`. -/
structure Cap where
  through : Nat
  position : Nat
deriving DecidableEq

/-- One copy: its source, its hold, the version that wrote it and the version that admitted the file it lies in. -/
structure Copy where
  source : Nat
  hold : Nat
  written : Nat
  file : Nat
deriving DecidableEq

def Cap.hides (cap : Cap) (copy : Copy) : Bool :=
  decide (copy.file ≤ cap.through) && decide (cap.position < copy.written)

/-- The same copy, in whatever file it lies. -/
def Same (x y : Copy) : Prop := x.source = y.source ∧ x.hold = y.hold ∧ x.written = y.written

theorem Same.refl (x : Copy) : Same x x := ⟨rfl, rfl, rfl⟩

theorem Same.trans {x y z : Copy} (first : Same x y) (second : Same y z) : Same x z :=
  ⟨first.1.trans second.1, first.2.1.trans second.2.1, first.2.2.trans second.2.2⟩

structure State where
  head : Nat
  /-- The caps of the restores done here. -/
  restores : List Cap
  /-- The caps of the births this database comes from. -/
  births : List Cap
  copies : List Copy
  /-- The sources an erase under a hold masked, each with its hold. No restore takes one out. -/
  erased : List (Nat × Nat)
  /-- The holds whose unit an erase closed. No restore takes one out. -/
  released : List Nat

/-- The caps over a file of the held copies. -/
def State.caps (survives : Bool) (s : State) : List Cap :=
  if survives then s.births else s.restores ++ s.births

def State.hidden (survives : Bool) (s : State) (copy : Copy) : Bool :=
  (s.caps survives).any (fun cap => cap.hides copy)

def Readable (survives : Bool) (s : State) (copy : Copy) : Prop :=
  copy ∈ s.copies ∧ s.hidden survives copy = false ∧ copy.hold ∉ s.released

/-- What a rewrite of the files that hold the copies `taken` does with one copy: it drops a hidden one and writes any other to
a file the head admits. -/
def moved (survives : Bool) (s : State) (taken : Copy → Bool) (copy : Copy) : Option Copy :=
  if taken copy then
    if s.hidden survives copy then none else some { copy with file := s.head + 1 }
  else some copy

inductive Step (survives : Bool) (s : State) : State → Prop
  /-- A decision that writes no copy. -/
  | commit : Step survives s { s with head := s.head + 1 }
  /-- An erase of `sources` under `hold`. A hold whose unit is closed takes no copy. -/
  | hold (hold : Nat) (sources : List Nat) (standing : hold ∉ s.released) :
      Step survives s { s with
        head := s.head + 1
        copies := s.copies ++ sources.map (fun source => ⟨source, hold, s.head + 1, s.head + 1⟩)
        erased := s.erased ++ sources.map (fun source => (source, hold)) }
  /-- An erase of the hold's unit. -/
  | release (hold : Nat) : Step survives s { s with head := s.head + 1, released := hold :: s.released }
  /-- A restore in place to `position`. -/
  | restore (position : Nat) :
      Step survives s { s with head := s.head + 1, restores := ⟨s.head + 1, position⟩ :: s.restores }
  | rewrite (taken : Copy → Bool) :
      Step survives s { s with head := s.head + 1, copies := s.copies.filterMap (moved survives s taken) }
  /-- The caps through `through` are dropped, once no file lies under one. -/
  | settle (through : Nat) (free : ∀ copy ∈ s.copies, through < copy.file) :
      Step survives s { s with
        head := s.head + 1
        restores := s.restores.filter (fun cap => decide (through < cap.through))
        births := s.births.filter (fun cap => decide (through < cap.through)) }

/-- A cap of a birth covers no file admitted after the birth. -/
def Born (s : State) : Prop := ∀ cap ∈ s.births, cap.through ≤ s.head

theorem Step.born {survives : Bool} {s t : State} (step : Step survives s t) (born : Born s) : Born t := by
  cases step with
  | settle through free =>
    intro cap member
    exact Nat.le_succ_of_le (born cap (List.mem_filter.mp member).1)
  | _ => exact fun cap member => Nat.le_succ_of_le (born cap member)

theorem hidden_births (s : State) (copy : Copy) : s.hidden true copy = s.births.any (fun cap => cap.hides copy) := by
  simp [State.hidden, State.caps]

/-- What a file of the held copies shows depends on the births alone. -/
theorem hidden_of_births {s t : State} (same : t.births = s.births) (copy : Copy) :
    t.hidden true copy = s.hidden true copy := by
  rw [hidden_births, hidden_births, same]

theorem new_file_is_free {s : State} {copy : Copy} (born : Born s) (file : copy.file = s.head + 1) :
    s.hidden true copy = false := by
  rw [hidden_births, List.any_eq_false]
  intro cap member hides
  have within := born cap member
  simp only [Cap.hides, Bool.and_eq_true, decide_eq_true_eq] at hides
  omega

/-- **One step.** A copy that is readable, and whose hold the step does not release, is readable after the step. -/
theorem a_kept_copy_stays {s t : State} {x : Copy} (born : Born s) (step : Step true s t)
    (reads : Readable true s x) (standing : x.hold ∉ t.released) : ∃ y, Same x y ∧ Readable true t y := by
  obtain ⟨member, shown, _⟩ := reads
  cases step with
  | commit => exact ⟨x, Same.refl x, member, (hidden_of_births rfl x).trans shown, standing⟩
  | hold hold sources open_ =>
    exact ⟨x, Same.refl x, List.mem_append_left _ member, (hidden_of_births rfl x).trans shown, standing⟩
  | release hold => exact ⟨x, Same.refl x, member, (hidden_of_births rfl x).trans shown, standing⟩
  | restore position => exact ⟨x, Same.refl x, member, (hidden_of_births rfl x).trans shown, standing⟩
  | rewrite taken =>
    by_cases takes : taken x = true
    · refine ⟨{ x with file := s.head + 1 }, ⟨rfl, rfl, rfl⟩, ?_, ?_, standing⟩
      · refine List.mem_filterMap.mpr ⟨x, member, ?_⟩
        simp [moved, takes, shown]
      · exact (hidden_of_births rfl _).trans (new_file_is_free (s := s) born rfl)
    · refine ⟨x, Same.refl x, ?_, (hidden_of_births rfl x).trans shown, standing⟩
      refine List.mem_filterMap.mpr ⟨x, member, ?_⟩
      simp [moved, takes]
  | settle through free =>
    refine ⟨x, Same.refl x, member, ?_, standing⟩
    rw [hidden_births, List.any_eq_false] at shown ⊢
    exact fun cap kept => shown cap (List.mem_filter.mp kept).1

theorem Step.released {survives : Bool} {s t : State} (step : Step survives s t) {hold : Nat}
    (gone : hold ∈ s.released) : hold ∈ t.released := by
  cases step with
  | release other => exact List.mem_cons_of_mem _ gone
  | _ => exact gone

inductive Run (survives : Bool) (s : State) : State → Prop
  | done : Run survives s s
  | step {t u : State} (run : Run survives s t) (step : Step survives t u) : Run survives s u

theorem Run.born {survives : Bool} {s t : State} (run : Run survives s t) (born : Born s) : Born t := by
  induction run with
  | done => exact born
  | step _ step held => exact step.born held

theorem Run.released {survives : Bool} {s t : State} (run : Run survives s t) {hold : Nat}
    (gone : hold ∈ s.released) : hold ∈ t.released := by
  induction run with
  | done => exact gone
  | step _ step held => exact step.released held

/-- **A whole history.** A copy is readable until its hold is released. -/
theorem a_held_copy_is_readable_until_its_release {s t : State} {x : Copy} (born : Born s) (run : Run true s t)
    (reads : Readable true s x) (standing : x.hold ∉ t.released) : ∃ y, Same x y ∧ Readable true t y := by
  induction run with
  | done => exact ⟨x, Same.refl x, reads⟩
  | step before step held =>
    obtain ⟨y, same, there⟩ := held (fun gone => standing (step.released gone))
    have open_ := standing
    rw [same.2.1] at open_
    obtain ⟨z, next, reads_⟩ := a_kept_copy_stays (before.born born) step there open_
    exact ⟨z, same.trans next, reads_⟩

/-- Each source masked under a standing hold has its copy. -/
def Kept (s : State) : Prop :=
  ∀ source hold, (source, hold) ∈ s.erased → hold ∉ s.released →
    ∃ y, y.source = source ∧ y.hold = hold ∧ Readable true s y

theorem Step.kept {s t : State} (step : Step true s t) (born : Born s) (kept : Kept s) : Kept t := by
  intro source hold masked standing
  have earlier : (source, hold) ∈ s.erased →
      ∃ y, y.source = source ∧ y.hold = hold ∧ Readable true t y := by
    intro before
    obtain ⟨x, fromSource, underHold, reads⟩ := kept source hold before (fun gone => standing (step.released gone))
    obtain ⟨y, same, there⟩ := a_kept_copy_stays born step reads (by rw [underHold]; exact standing)
    exact ⟨y, same.1.symm.trans fromSource, same.2.1.symm.trans underHold, there⟩
  cases step with
  | hold other sources open_ =>
    rcases List.mem_append.mp masked with before | now
    · exact earlier before
    · obtain ⟨found, member, same⟩ := List.mem_map.mp now
      obtain ⟨fromSource, underHold⟩ := Prod.mk.inj same
      refine ⟨⟨found, other, s.head + 1, s.head + 1⟩, fromSource, underHold, ?_, ?_, ?_⟩
      · exact List.mem_append_right _ (List.mem_map.mpr ⟨found, member, rfl⟩)
      · exact (hidden_of_births rfl _).trans (new_file_is_free (s := s) born rfl)
      · show other ∉ s.released
        rw [underHold]
        exact standing
  | commit => exact earlier masked
  | release other => exact earlier masked
  | restore position => exact earlier masked
  | rewrite taken => exact earlier masked
  | settle through free => exact earlier masked

/-- **No source is erased without its copy.** In every history each source that an erase under a hold masked has a readable
copy, unless its hold was released. -/
theorem an_erased_source_keeps_its_copy {s t : State} (born : Born s) (kept : Kept s) (run : Run true s t) : Kept t := by
  induction run with
  | done => exact kept
  | step before step held => exact step.kept (before.born born) held

/-- **A release is final.** No later step, a restore to a cut before the release included, makes a copy of the hold readable. -/
theorem a_released_copy_does_not_return {survives : Bool} {s t : State} (run : Run survives s t) {hold : Nat}
    (gone : hold ∈ s.released) (y : Copy) (under : y.hold = hold) : ¬ Readable survives t y := by
  intro reads
  exact reads.2.2 (by rw [under]; exact run.released gone)

/-! The fault: a source written at 5, erased under hold 7 at 40, and a restore to 10. -/

def erasedAt40 : State := ⟨40, [], [], [⟨5, 7, 40, 40⟩], [(5, 7)], []⟩

def restoredTo10 : State := ⟨41, [⟨41, 10⟩], [], [⟨5, 7, 40, 40⟩], [(5, 7)], []⟩

theorem the_restore_is_a_step (survives : Bool) : Step survives erasedAt40 restoredTo10 := Step.restore 10

/-- With the cap of the restore over the copies, the copy is hidden and its source stays masked. -/
theorem a_capped_copy_is_lost :
    Readable false erasedAt40 ⟨5, 7, 40, 40⟩ ∧ (5, 7) ∈ restoredTo10.erased ∧ 7 ∉ restoredTo10.released ∧
      ∀ y ∈ restoredTo10.copies, ¬ Readable false restoredTo10 y := by
  refine ⟨⟨by decide, by decide, by decide⟩, by decide, by decide, ?_⟩
  intro y member reads
  have only : y = ⟨5, 7, 40, 40⟩ := by simpa [restoredTo10] using member
  subst only
  exact absurd reads.2.1 (by decide)

/-- The next rewrite of its file then drops the copy, and no change of the caps brings it back. -/
theorem a_rewrite_makes_the_loss_final :
    restoredTo10.copies.filterMap (moved false restoredTo10 (fun _ => true)) = [] ∧
      restoredTo10.copies.filterMap (moved true restoredTo10 (fun _ => true)) = [⟨5, 7, 40, 42⟩] := by
  decide

#print axioms a_held_copy_is_readable_until_its_release
#print axioms an_erased_source_keeps_its_copy
#print axioms a_released_copy_does_not_return
#print axioms a_capped_copy_is_lost
#print axioms a_rewrite_makes_the_loss_final

end RTDB.Erase.HeldCopy
