import Std

/-!
# A takeover drops a pending root, and the next writer registers it again

A root is pending in the register from before its append until it is published. A successor that opens the database drops the
pending root of the writer before it, while the files stay named by the log. The successor finishes the same cut and can
register the same position and digest again. `RTDB.Erase.PendingRoot` takes a pass as one step and has no such drop, so it
cannot tell a root that a pass planned over from a root that its audit opened. Here the pass is `plan`, `audit` and `record`,
and a receipt is `look` and then its verdict, and any step of a writer can come between.

Rules, and what they stand for in the code:

* `byAudit`: a root is recorded as judged only if the audit opened it, or if a published root at or above it was there
  (`AuditedRoots::judged`, `joins::audit_judged`). Without it the list that the plan read is recorded.
* `firstReading`: a receipt asks every root whose reach lets a claim pass, so the pending roots of the first reading of the
  register too (`Collector::images_through`). Without it only the second reading is asked.

Premises: the name of a root says which files it names, `names`. A published root holds what is left of the files of the
roots below it (`carried`). A file is written once, so an audit that found no row of the erase in it stays right. A writer
publishes a root only after a passed audit judged it. The root that is only recorded as owed is in `PendingRoot`.
-/

namespace RTDB.Erase.DroppedRoot

structure Rules where
  byAudit : Bool
  firstReading : Bool

structure State where
  /-- The file holds a row of the erase. -/
  dirty : Nat → Prop
  pending : Nat → Prop
  covered : Nat → Prop
  judged : Nat → Prop
  /-- The pending roots that the plan of the running pass read. -/
  planned : Nat → Prop
  /-- The pending roots that its audit opened. -/
  opened : Nat → Prop
  /-- The pending roots that the first reading of a receipt named. -/
  seen : Nat → Prop

def State.register (s : State) (r : Nat) : State := { s with pending := fun q => q = r ∨ s.pending q }

/-- A successor opens the database. The files of `r` stay. -/
def State.drop (s : State) (r : Nat) : State := { s with pending := fun q => s.pending q ∧ q ≠ r }

def State.plan (s : State) : State := { s with planned := s.pending, opened := fun _ => False }

/-- The rewrite and a passed audit over the roots that the register names now. -/
def State.audit (names : Nat → Nat → Prop) (s : State) : State :=
  { s with dirty := fun f => s.dirty f ∧ ¬ ∃ r, s.pending r ∧ names r f, opened := s.pending }

def State.record (s : State) (r : Nat) : State := { s with judged := fun q => q = r ∨ s.judged q }

def State.publish (s : State) (r : Nat) : State :=
  { s with pending := fun q => s.pending q ∧ q ≠ r, covered := fun q => q = r ∨ s.covered q }

def State.look (s : State) : State := { s with seen := s.pending }

/-- Why a pass may record `r` as judged. -/
def Says (rules : Rules) (s : State) (r : Nat) : Prop :=
  (rules.byAudit = true ∧ (s.opened r ∨ ∃ c, r ≤ c ∧ s.covered c)) ∨ (rules.byAudit = false ∧ s.planned r)

inductive Step (rules : Rules) (names : Nat → Nat → Prop) : State → State → Prop where
  | register {s : State} (r : Nat) : Step rules names s (s.register r)
  | drop {s : State} (r : Nat) : Step rules names s (s.drop r)
  | plan {s : State} : Step rules names s s.plan
  | audit {s : State} : Step rules names s (s.audit names)
  | record {s : State} (r : Nat) (why : Says rules s r) : Step rules names s (s.record r)
  | publish {s : State} (r : Nat) (waits : s.pending r) (judged : s.judged r) (later : ∀ c, s.covered c → c < r) :
      Step rules names s (s.publish r)
  | look {s : State} : Step rules names s s.look

def start (dirty : Nat → Prop) : State :=
  ⟨dirty, fun _ => False, fun _ => False, fun _ => False, fun _ => False, fun _ => False, fun _ => False⟩

inductive Reach (rules : Rules) (names : Nat → Nat → Prop) (dirty : Nat → Prop) : State → Prop where
  | start : Reach rules names dirty (start dirty)
  | step {s t : State} (before : Reach rules names dirty s) (next : Step rules names s t) : Reach rules names dirty t

structure Told (names : Nat → Nat → Prop) (s : State) : Prop where
  opened : ∀ r f, s.opened r → names r f → ¬ s.dirty f
  judged : ∀ r, s.judged r → (∀ f, names r f → ¬ s.dirty f) ∨ ∃ c, r ≤ c ∧ s.covered c
  covered : ∀ c f, s.covered c → names c f → ¬ s.dirty f

theorem audit_keeps {names : Nat → Nat → Prop} {s : State} (kept : Told names s) : Told names (s.audit names) where
  opened := by
    intro r f opened named dirty
    have waits : s.pending r := opened
    have left : s.dirty f ∧ ¬ ∃ r, s.pending r ∧ names r f := dirty
    exact left.2 ⟨r, waits, named⟩
  judged := by
    intro r judged
    rcases kept.judged r judged with clean | later
    · refine Or.inl ?_
      intro f named dirty
      have left : s.dirty f ∧ ¬ ∃ r, s.pending r ∧ names r f := dirty
      exact clean f named left.1
    · exact Or.inr later
  covered := by
    intro c f covered named dirty
    have left : s.dirty f ∧ ¬ ∃ r, s.pending r ∧ names r f := dirty
    exact kept.covered c f covered named left.1

theorem record_keeps {rules : Rules} (sound : rules.byAudit = true) {names : Nat → Nat → Prop} {s : State}
    (kept : Told names s) (r : Nat) (why : Says rules s r) : Told names (s.record r) where
  opened := kept.opened
  judged := by
    intro q judged
    have now : q = r ∨ s.judged q := judged
    rcases now with same | before
    · subst same
      rcases why with ⟨_, opened | later⟩ | ⟨off, _⟩
      · exact Or.inl (fun f named => kept.opened q f opened named)
      · exact Or.inr later
      · rw [sound] at off
        exact Bool.noConfusion off
    · exact kept.judged q before
  covered := kept.covered

theorem publish_keeps {names : Nat → Nat → Prop} {s : State} (kept : Told names s) (r : Nat) (judged : s.judged r)
    (later : ∀ c, s.covered c → c < r) : Told names (s.publish r) where
  opened := kept.opened
  judged := by
    intro q was
    rcases kept.judged q was with clean | ⟨c, above, covered⟩
    · exact Or.inl clean
    · exact Or.inr ⟨c, above, Or.inr covered⟩
  covered := by
    intro c f covered named
    have now : c = r ∨ s.covered c := covered
    rcases now with same | before
    · subst same
      rcases kept.judged c judged with clean | ⟨above, le, there⟩
      · exact clean f named
      · exact absurd (later above there) (Nat.not_lt.mpr le)
    · exact kept.covered c f before named

theorem reach_told {rules : Rules} (sound : rules.byAudit = true) {names : Nat → Nat → Prop} {dirty : Nat → Prop} {s : State}
    (reached : Reach rules names dirty s) : Told names s := by
  induction reached with
  | start => exact ⟨fun _ _ none => False.elim none, fun _ none => False.elim none, fun _ _ none => False.elim none⟩
  | step _ next kept =>
    cases next with
    | register r => exact ⟨kept.opened, kept.judged, kept.covered⟩
    | drop r => exact ⟨kept.opened, kept.judged, kept.covered⟩
    | plan => exact ⟨fun _ _ none => False.elim none, kept.judged, kept.covered⟩
    | audit => exact audit_keeps kept
    | record r why => exact record_keeps sound kept r why
    | publish r _ judged later => exact publish_keeps kept r judged later
    | look => exact ⟨kept.opened, kept.judged, kept.covered⟩

/-- **No published root names a row of the erase, wherever a takeover falls in the pass.** -/
theorem a_published_root_is_clean {rules : Rules} (sound : rules.byAudit = true) {names : Nat → Nat → Prop}
    {dirty : Nat → Prop} {s : State} (reached : Reach rules names dirty s) {r f : Nat} (covered : s.covered r)
    (named : names r f) : ¬ s.dirty f :=
  (reach_told sound reached).covered r f covered named

/-- When a receipt may be published. The claim of a file that can hold a row passes only if a root of the first reading or
a published one names the file. -/
def Receipt (rules : Rules) (names : Nat → Nat → Prop) (s : State) : Prop :=
  (∀ r, s.pending r ∨ (rules.firstReading = true ∧ s.seen r) → s.judged r) ∧
    ∀ f, s.dirty f → ∃ r, (s.seen r ∨ s.covered r) ∧ names r f

/-- **Once a receipt may be published, no file holds a row of the erase**, so a root that a later writer registers again
holds none either. -/
theorem a_receipt_is_final {rules : Rules} (audits : rules.byAudit = true) (asks : rules.firstReading = true)
    {names : Nat → Nat → Prop} (carried : ∀ r c f, r ≤ c → names r f → names c f) {dirty : Nat → Prop} {s : State}
    (reached : Reach rules names dirty s) (receipt : Receipt rules names s) (f : Nat) : ¬ s.dirty f := by
  intro row
  have kept := reach_told audits reached
  obtain ⟨r, reads, named⟩ := receipt.2 f row
  rcases reads with seen | covered
  · rcases kept.judged r (receipt.1 r (Or.inr ⟨asks, seen⟩)) with clean | ⟨c, above, covered⟩
    · exact clean f named row
    · exact kept.covered c f covered (carried r c f above named) row
  · exact kept.covered r f covered named row

/-! ## Controls: root 2 and each root above it name file 0, which holds a row. -/

def names : Nat → Nat → Prop := fun r f => 2 ≤ r ∧ f = 0

def row : Nat → Prop := fun f => f = 0

theorem names_carry : ∀ r c f, r ≤ c → names r f → names c f :=
  fun _ _ _ above named => ⟨Nat.le_trans named.1 above, named.2⟩

def missed : State :=
  ((((((start row).register 2).plan.drop 2).audit names).register 2).record 2).publish 2

/-- **The plan's list is recorded.** A successor drops root 2 after the plan, the audit opens the register without it, and
the successor registers it again. The pass records it as judged, and it is published over the row. -/
theorem a_planned_root_recorded_as_judged_leaves_a_row :
    Reach ⟨false, true⟩ names row missed ∧ missed.covered 2 ∧ names 2 0 ∧ missed.dirty 0 := by
  refine ⟨?_, Or.inl rfl, ⟨Nat.le_refl 2, rfl⟩, rfl, ?_⟩
  · exact .step (.step (.step (.step (.step (.step (.step .start (.register 2)) .plan) (.drop 2)) .audit) (.register 2))
      (.record 2 (Or.inr ⟨rfl, Or.inl rfl⟩))) (.publish 2 (Or.inl rfl) (Or.inl rfl) (fun _ none => False.elim none))
  · intro found
    obtain ⟨r, waits, _⟩ := found
    have left : (r = 2 ∨ False) ∧ r ≠ 2 := waits
    rcases left.1 with same | none
    · exact left.2 same
    · exact none

def unasked : State := (((start row).register 2).look).drop 2

/-- **A receipt asks only its second reading.** The claim of the file passed by root 2, which the first reading named, and
the root is gone at the second. The receipt goes out over the row, and the successor can register the root again. -/
theorem a_receipt_that_asks_its_second_reading_alone_leaves_a_row :
    Reach ⟨true, false⟩ names row unasked ∧ Receipt ⟨true, false⟩ names unasked ∧ unasked.dirty 0
      ∧ (unasked.register 2).pending 2 := by
  refine ⟨?_, ⟨?_, ?_⟩, rfl, Or.inl rfl⟩
  · exact .step (.step (.step .start (.register 2)) .look) (.drop 2)
  · intro r asked
    rcases asked with waits | ⟨off, _⟩
    · have left : (r = 2 ∨ False) ∧ r ≠ 2 := waits
      rcases left.1 with same | none
      · exact absurd same left.2
      · exact none.elim
    · exact Bool.noConfusion off
  · intro f holds
    exact ⟨2, Or.inl (Or.inl rfl), Nat.le_refl 2, holds⟩

end RTDB.Erase.DroppedRoot
