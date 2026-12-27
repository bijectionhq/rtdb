import Std

set_option autoImplicit false

/-!
# RTDB.Erase.HeldCopy

A copy under a legal hold is readable until its release or until an erase that wins over holds, through every step of the
history of its database.

Such an erase names the held unit of a person beside the person's own unit (`rtdb_value::key_id::held_unit`), and a copy
carries the held unit of every person of its source. It removes the copies that stand and lets no later erase make one, so
`an_erase_that_wins_leaves_no_copy` in either order. An erase that names a person's own unit alone is a `commit` here: it
leaves each copy to its hold.

An erase under a hold masks its sources and writes a copy to `rtdb.held` in the same decision, of each source that carries a
unit the hold is on and of no other (`mem_under`, `a_new_copy_is_of_a_held_source`). A source that no hold is on goes without one,
as for an erase without a hold. An in-place restore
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

/-- A record marker or an entire hold digest is visible on the public row. -/
def shown (source : Bool) (suffix : Option Nat) : Prop :=
  source = true ∨ suffix = some 32

def ordinary (held preparation visible generation : Bool) : Prop :=
  held = false ∧ preparation = false ∧ visible = false ∧ generation = false

def header (width limit subjects : Nat) : Prop :=
  0 < width ∧ width ≤ limit ∧ 0 < subjects

def record (width limit : Nat) (copies bindings : Bool) : Prop :=
  0 < width ∧ width ≤ limit ∧ copies = false ∧ bindings = false

/-- Every held digest carries a companion check, including when its companion is absent. -/
def erasable (preparation source keeping : Bool) (paired : Option Bool) : Prop :=
  preparation = false ∧ source = false ∧
    ∀ named, paired = some named → named = true ∧ keeping = false

theorem named_record_requires_subjects (holdWidth rowWidth limit subjects : Nat) (copies bindings : Bool)
    (h : header holdWidth limit subjects) (r : record rowWidth limit copies bindings) :
    0 < subjects ∧ copies = false ∧ bindings = false ∧ holdWidth + rowWidth ≤ limit + limit :=
  ⟨h.2.2, r.2.2.1, r.2.2.2, Nat.add_le_add h.2.1 r.2.1⟩

theorem ordinary_excludes_copy (held preparation visible generation source : Bool) (suffix : Option Nat)
    (seen : visible = true ↔ shown source suffix)
    (admitted : ordinary held preparation visible generation) : ¬ shown source suffix := by
  rw [← seen, admitted.2.2.1]
  simp

theorem companion_without_hold (preparation source keeping named : Bool)
    (admitted : erasable preparation source keeping (some named)) : named = true ∧ keeping = false :=
  admitted.2.2 named rfl

def keyWidth (width limit : Nat) : Prop := 0 < width ∧ width ≤ limit

def identifies (holdWidth : Nat) (sameSource : Bool) : Prop := 0 < holdWidth ∧ sameSource = true

def carries (generation closing : Bool) : Prop :=
  generation = false ∨ closing = false

theorem omitted_exactly_when_closed (generation closing : Bool) :
    ¬ carries generation closing ↔ generation = true ∧ closing = true := by
  cases generation <;> cases closing <;> simp [carries]

def attached (onlyExpected omittedGenerationsOnly : Bool) : Prop :=
  onlyExpected = true ∧ omittedGenerationsOnly = true

theorem copy_names_both_keys (holdWidth sourceWidth limit : Nat) (sameSource : Bool)
    (source : keyWidth sourceWidth limit) (copy : identifies holdWidth sameSource) :
    0 < holdWidth ∧ 0 < sourceWidth ∧ sourceWidth ≤ limit ∧ sameSource = true :=
  ⟨copy.1, source.1, source.2, copy.2⟩

/-- The two set comparisons give equality on ordinary units and inclusion on generations. -/
theorem exact_ordinary_attachments {α : Type} (stored expected generation : α → Bool)
    (onlyExpected omittedGenerationsOnly : Bool)
    (subset : onlyExpected = true ↔ ∀ u, stored u = true → expected u = true)
    (difference : omittedGenerationsOnly = true ↔
      ∀ u, expected u = true → stored u = false → generation u = true)
    (accepted : attached onlyExpected omittedGenerationsOnly) (unit : α) :
    (stored unit = true → expected unit = true) ∧
      (generation unit = false → stored unit = expected unit) := by
  have included := subset.mp accepted.1 unit
  refine ⟨included, ?_⟩
  intro ordinaryUnit
  cases present : stored unit with
  | true => exact (included present).symm
  | false =>
    cases required : expected unit with
    | false => rfl
    | true =>
      have isGeneration := difference.mp accepted.2 unit required present
      rw [ordinaryUnit] at isGeneration
      contradiction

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
  /-- The people of its source, whose held units it carries. -/
  people : List Nat
deriving DecidableEq

def Cap.hides (cap : Cap) (copy : Copy) : Bool :=
  decide (copy.file ≤ cap.through) && decide (cap.position < copy.written)

/-- The same copy, in whatever file it lies. -/
def Same (x y : Copy) : Prop := x.source = y.source ∧ x.hold = y.hold ∧ x.written = y.written ∧ x.people = y.people

theorem Same.refl (x : Copy) : Same x x := ⟨rfl, rfl, rfl, rfl⟩

theorem Same.trans {x y z : Copy} (first : Same x y) (second : Same y z) : Same x z :=
  ⟨first.1.trans second.1, first.2.1.trans second.2.1, first.2.2.1.trans second.2.2.1, first.2.2.2.trans second.2.2.2⟩

structure State where
  head : Nat
  /-- The caps of the restores done here. -/
  restores : List Cap
  /-- The caps of the births this database comes from. -/
  births : List Cap
  copies : List Copy
  /-- The sources an erase masked under a hold that is on them, each with its hold and its people. No restore takes one out. -/
  erased : List (Nat × Nat × List Nat)
  /-- The holds whose unit an erase closed. No restore takes one out. -/
  released : List Nat
  /-- The people whose held unit an erase closed. No restore takes one out. -/
  won : List Nat

/-- The caps over a file of the held copies. -/
def State.caps (survives : Bool) (s : State) : List Cap :=
  if survives then s.births else s.restores ++ s.births

def State.hidden (survives : Bool) (s : State) (copy : Copy) : Bool :=
  (s.caps survives).any (fun cap => cap.hides copy)

/-- No erase closed the hold's unit or the held unit of any of `people`. -/
abbrev Open (s : State) (hold : Nat) (people : List Nat) : Prop := hold ∉ s.released ∧ ∀ person ∈ people, person ∉ s.won

/-- Whether an erase under a hold copies a source, given with its people. -/
def State.unwon (s : State) (source : Nat × List Nat) : Bool := source.2.all (fun person => decide (person ∉ s.won))

/-- The sources that carry one of the units `on`: `rtdb_typed_model::erase::hold_cover::covered` by `Hold::covers`. A person stands for
a unit here, the own unit of a held row included. So does a record that the hold names by its table and id (`Hold::rows`): its
versions alone carry that unit. -/
def under (on : List Nat) (sources : List (Nat × List Nat)) : List (Nat × List Nat) :=
  sources.filter (fun source => source.2.any (fun unit => decide (unit ∈ on)))

/-- The copies that an erase of `sources` writes under a hold that is on the units `on`. -/
abbrev State.made (s : State) (hold : Nat) (on : List Nat) (sources : List (Nat × List Nat)) : List Copy :=
  ((under on sources).filter s.unwon).map (fun source => ⟨source.1, hold, s.head + 1, s.head + 1, source.2⟩)

def Readable (survives : Bool) (s : State) (copy : Copy) : Prop :=
  copy ∈ s.copies ∧ s.hidden survives copy = false ∧ Open s copy.hold copy.people

/-- What a rewrite of the files that hold the copies `taken` does with one copy: it drops a hidden one and writes any other to
a file the head admits. -/
def moved (survives : Bool) (s : State) (taken : Copy → Bool) (copy : Copy) : Option Copy :=
  if taken copy then
    if s.hidden survives copy then none else some { copy with file := s.head + 1 }
  else some copy

inductive Step (survives : Bool) (s : State) : State → Prop
  /-- A decision that writes no copy. -/
  | commit : Step survives s { s with head := s.head + 1 }
  /-- An erase of `sources` under `hold`, which is on the units `on`. A hold whose unit is closed takes no copy, and a source of
  a person whose held unit is closed gets none. -/
  | hold (hold : Nat) (on : List Nat) (sources : List (Nat × List Nat)) (standing : hold ∉ s.released) :
      Step survives s { s with
        head := s.head + 1
        copies := s.copies ++ s.made hold on sources
        erased := s.erased ++ (under on sources).map (fun source => (source.1, hold, source.2)) }
  /-- An erase of the hold's unit. -/
  | release (hold : Nat) : Step survives s { s with head := s.head + 1, released := hold :: s.released }
  /-- An erase that names the held unit of `person`. -/
  | win (person : Nat) : Step survives s { s with head := s.head + 1, won := person :: s.won }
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

/-- **One step.** A copy that is readable, and that the step neither releases nor removes, is readable after the step. -/
theorem a_kept_copy_stays {s t : State} {x : Copy} (born : Born s) (step : Step true s t)
    (reads : Readable true s x) (standing : Open t x.hold x.people) : ∃ y, Same x y ∧ Readable true t y := by
  obtain ⟨member, shown, _⟩ := reads
  cases step with
  | commit => exact ⟨x, Same.refl x, member, (hidden_of_births rfl x).trans shown, standing⟩
  | hold hold on sources open_ =>
    exact ⟨x, Same.refl x, List.mem_append_left _ member, (hidden_of_births rfl x).trans shown, standing⟩
  | release hold => exact ⟨x, Same.refl x, member, (hidden_of_births rfl x).trans shown, standing⟩
  | win person => exact ⟨x, Same.refl x, member, (hidden_of_births rfl x).trans shown, standing⟩
  | restore position => exact ⟨x, Same.refl x, member, (hidden_of_births rfl x).trans shown, standing⟩
  | rewrite taken =>
    by_cases takes : taken x = true
    · refine ⟨{ x with file := s.head + 1 }, ⟨rfl, rfl, rfl, rfl⟩, ?_, ?_, standing⟩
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

theorem Step.won {survives : Bool} {s t : State} (step : Step survives s t) {person : Nat}
    (gone : person ∈ s.won) : person ∈ t.won := by
  cases step with
  | win other => exact List.mem_cons_of_mem _ gone
  | _ => exact gone

theorem Step.opened {survives : Bool} {s t : State} (step : Step survives s t) {hold : Nat} {people : List Nat}
    (later : Open t hold people) : Open s hold people :=
  ⟨fun gone => later.1 (step.released gone), fun person member gone => later.2 person member (step.won gone)⟩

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

theorem Run.won {survives : Bool} {s t : State} (run : Run survives s t) {person : Nat}
    (gone : person ∈ s.won) : person ∈ t.won := by
  induction run with
  | done => exact gone
  | step _ step held => exact step.won held

/-- **A whole history.** A copy is readable until its hold is released or an erase wins over it. -/
theorem a_held_copy_is_readable_until_its_release {s t : State} {x : Copy} (born : Born s) (run : Run true s t)
    (reads : Readable true s x) (standing : Open t x.hold x.people) : ∃ y, Same x y ∧ Readable true t y := by
  induction run with
  | done => exact ⟨x, Same.refl x, reads⟩
  | step before step held =>
    obtain ⟨y, same, there⟩ := held (step.opened standing)
    have open_ := standing
    rw [same.2.1, same.2.2.2] at open_
    obtain ⟨z, next, reads_⟩ := a_kept_copy_stays (before.born born) step there open_
    exact ⟨z, same.trans next, reads_⟩

theorem mem_under {on : List Nat} {sources : List (Nat × List Nat)} {source : Nat × List Nat} :
    source ∈ under on sources ↔ source ∈ sources ∧ ∃ unit ∈ source.2, unit ∈ on := by
  simp [under, List.mem_filter, List.any_eq_true]

/-- **No copy too many.** A copy that an erase writes under a hold is of a source that the hold is on. -/
theorem a_new_copy_is_of_a_held_source {s : State} {hold : Nat} {on : List Nat} {sources : List (Nat × List Nat)} {copy : Copy}
    (made : copy ∈ s.made hold on sources) : ∃ unit ∈ copy.people, unit ∈ on := by
  obtain ⟨source, member, same⟩ := List.mem_map.mp made
  subst same
  exact (mem_under.mp (List.mem_filter.mp member).1).2

/-- **No copy too few.** A source that the hold is on and that no erase won over gets its copy. -/
theorem a_held_source_gets_its_copy {s : State} {hold : Nat} {on : List Nat} {sources : List (Nat × List Nat)}
    {source : Nat × List Nat} (member : source ∈ sources) (held : ∃ unit ∈ source.2, unit ∈ on) (free : s.unwon source = true) :
    ⟨source.1, hold, s.head + 1, s.head + 1, source.2⟩ ∈ s.made hold on sources :=
  List.mem_map.mpr ⟨source, List.mem_filter.mpr ⟨mem_under.mpr ⟨member, held⟩, free⟩, rfl⟩

/-- A person's unit 9 stands on two rows and a hold is on the first row's own unit 1. Copying whatever the erase closes would
keep the second row too, which nobody holds. -/
theorem the_erased_unit_does_not_choose_the_copies :
    under [1] [(5, [9, 1]), (6, [9])] = [(5, [9, 1])] ∧ under [9] [(5, [9, 1]), (6, [9])] = [(5, [9, 1]), (6, [9])] := by
  decide

/-- Each source masked under a standing hold that is on it has its copy, unless an erase won over it. -/
def Kept (s : State) : Prop :=
  ∀ source hold people, (source, hold, people) ∈ s.erased → Open s hold people →
    ∃ y, y.source = source ∧ y.hold = hold ∧ y.people = people ∧ Readable true s y

theorem Step.kept {s t : State} (step : Step true s t) (born : Born s) (kept : Kept s) : Kept t := by
  intro source hold people masked standing
  have earlier : (source, hold, people) ∈ s.erased →
      ∃ y, y.source = source ∧ y.hold = hold ∧ y.people = people ∧ Readable true t y := by
    intro before
    obtain ⟨x, fromSource, underHold, ofPeople, reads⟩ := kept source hold people before (step.opened standing)
    obtain ⟨y, same, there⟩ := a_kept_copy_stays born step reads (by rw [underHold, ofPeople]; exact standing)
    exact ⟨y, same.1.symm.trans fromSource, same.2.1.symm.trans underHold, same.2.2.2.symm.trans ofPeople, there⟩
  cases step with
  | hold other on sources open_ =>
    rcases List.mem_append.mp masked with before | now
    · exact earlier before
    · obtain ⟨found, member, same⟩ := List.mem_map.mp now
      obtain ⟨fromSource, rest⟩ := Prod.mk.inj same
      obtain ⟨underHold, ofPeople⟩ := Prod.mk.inj rest
      have copied : s.unwon found = true := by
        unfold State.unwon
        rw [List.all_eq_true]
        intro person among
        rw [ofPeople] at among
        exact decide_eq_true (standing.2 person among)
      refine ⟨⟨found.1, other, s.head + 1, s.head + 1, found.2⟩, fromSource, underHold, ofPeople, ?_, ?_, ?_⟩
      · exact List.mem_append_right _ (List.mem_map.mpr ⟨found, List.mem_filter.mpr ⟨member, copied⟩, rfl⟩)
      · exact (hidden_of_births rfl _).trans (new_file_is_free (s := s) born rfl)
      · show Open s other found.2
        rw [underHold, ofPeople]
        exact standing
  | commit => exact earlier masked
  | release other => exact earlier masked
  | win person => exact earlier masked
  | restore position => exact earlier masked
  | rewrite taken => exact earlier masked
  | settle through free => exact earlier masked

/-- **No held source is erased without its copy.** In every history each source that an erase masked under a hold on it has a readable
copy, unless its hold was released or an erase that names the held unit of one of its people won over it. -/
theorem an_erased_source_keeps_its_copy {s t : State} (born : Born s) (kept : Kept s) (run : Run true s t) : Kept t := by
  induction run with
  | done => exact kept
  | step before step held => exact step.kept (before.born born) held

/-- **A release is final.** No later step, a restore to a cut before the release included, makes a copy of the hold readable. -/
theorem a_released_copy_does_not_return {survives : Bool} {s t : State} (run : Run survives s t) {hold : Nat}
    (gone : hold ∈ s.released) (y : Copy) (under : y.hold = hold) : ¬ Readable survives t y := by
  intro reads
  exact reads.2.2.1 (by rw [under]; exact run.released gone)

/-- **An erase that wins leaves no copy.** Once an erase named a person's held unit, no copy of a source of that person is
readable, one that a later erase under a hold would make included. -/
theorem an_erase_that_wins_leaves_no_copy {survives : Bool} {s t : State} (run : Run survives s t) {person : Nat}
    (gone : person ∈ s.won) (y : Copy) (among : person ∈ y.people) : ¬ Readable survives t y :=
  fun reads => reads.2.2.2 person among (run.won gone)

/-! The fault: a source written at 5, erased under hold 7 at 40, and a restore to 10. -/

def erasedAt40 : State := ⟨40, [], [], [⟨5, 7, 40, 40, []⟩], [(5, 7, [])], [], []⟩

def restoredTo10 : State := ⟨41, [⟨41, 10⟩], [], [⟨5, 7, 40, 40, []⟩], [(5, 7, [])], [], []⟩

theorem the_restore_is_a_step (survives : Bool) : Step survives erasedAt40 restoredTo10 := Step.restore 10

/-- With the cap of the restore over the copies, the copy is hidden and its source stays masked. -/
theorem a_capped_copy_is_lost :
    Readable false erasedAt40 ⟨5, 7, 40, 40, []⟩ ∧ (5, 7, []) ∈ restoredTo10.erased ∧ 7 ∉ restoredTo10.released ∧
      ∀ y ∈ restoredTo10.copies, ¬ Readable false restoredTo10 y := by
  refine ⟨⟨by decide, by decide, by decide⟩, by decide, by decide, ?_⟩
  intro y member reads
  have only : y = ⟨5, 7, 40, 40, []⟩ := by simpa [restoredTo10] using member
  subst only
  exact absurd reads.2.1 (by decide)

/-- The next rewrite of its file then drops the copy, and no change of the caps brings it back. -/
theorem a_rewrite_makes_the_loss_final :
    restoredTo10.copies.filterMap (moved false restoredTo10 (fun _ => true)) = [] ∧
      restoredTo10.copies.filterMap (moved true restoredTo10 (fun _ => true)) = [⟨5, 7, 40, 42, []⟩] := by
  decide

#print axioms a_held_copy_is_readable_until_its_release
#print axioms an_erased_source_keeps_its_copy
#print axioms a_released_copy_does_not_return
#print axioms an_erase_that_wins_leaves_no_copy
#print axioms a_capped_copy_is_lost
#print axioms a_rewrite_makes_the_loss_final
#print axioms a_new_copy_is_of_a_held_source
#print axioms a_held_source_gets_its_copy
#print axioms the_erased_unit_does_not_choose_the_copies

end RTDB.Erase.HeldCopy
