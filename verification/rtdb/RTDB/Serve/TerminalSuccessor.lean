import Std

namespace RTDB.Serve.TerminalSuccessor

structure Cut where
  position : Nat
  time : Option Int
  deriving DecidableEq

inductive Birth where
  | fork (parent : Nat) (cut : Cut)
  | declaredLoss (parent : Nat)
  deriving DecidableEq

inductive ChildBirth where
  | forked (cut : Cut)
  | notForked | unrecorded
  deriving DecidableEq

def childBirth (parent : Nat) (listed : Bool) (record : Option Birth) : ChildBirth :=
  if !listed then .notForked else
    match record with
    | none => .unrecorded
    | some (.fork origin cut) => if origin = parent then .forked cut else .notForked
    | some (.declaredLoss _) => .notForked

theorem a_recorded_fork_requires_both_manifests (parent : Nat) (listed : Bool) (record : Option Birth) (cut : Cut) :
    childBirth parent listed record = .forked cut ↔ listed = true ∧ record = some (.fork parent cut) := by
  cases listed with
  | false => simp [childBirth]
  | true => cases record with
    | none => simp [childBirth]
    | some birth =>
      cases birth with
      | fork origin recorded => by_cases own : origin = parent <;> simp [childBirth, own, and_comm]
      | declaredLoss _ => simp [childBirth]

theorem a_listed_child_without_its_manifest_is_unrecorded (parent : Nat) (listed : Bool) (record : Option Birth) :
    childBirth parent listed record = .unrecorded ↔ listed = true ∧ record = none := by
  cases listed with
  | false => simp [childBirth]
  | true => cases record with
    | none => simp [childBirth]
    | some birth =>
      cases birth with
      | fork origin cut => by_cases own : origin = parent <;> simp [childBirth, own]
      | declaredLoss _ => simp [childBirth]

def timeCovers (actual expected : Option Int) : Prop :=
  match actual, expected with
  | some actual, some requested => requested ≤ actual
  | _, _ => True

instance (actual expected : Option Int) : Decidable (timeCovers actual expected) := by
  cases actual <;> cases expected <;> unfold timeCovers <;> infer_instance

inductive Check where
  | atCut
  | notAt (birth : Option Cut)
  | unrecorded
  deriving DecidableEq

def successor (birth : ChildBirth) (expected : Cut) : Check :=
  match birth with
  | .forked cut =>
      if cut.position = expected.position ∧ timeCovers cut.time expected.time then .atCut else .notAt (some cut)
  | .notForked => .notAt none
  | .unrecorded => .unrecorded

theorem a_fork_passes_exactly_at_the_expected_position_and_time_floor (cut expected : Cut) :
    successor (.forked cut) expected = .atCut ↔ cut.position = expected.position ∧ timeCovers cut.time expected.time := by
  by_cases onCut : cut.position = expected.position ∧ timeCovers cut.time expected.time <;> simp [successor, onCut]

theorem a_mismatched_fork_names_its_own_cut (cut expected : Cut)
    (different : ¬ (cut.position = expected.position ∧ timeCovers cut.time expected.time)) :
    successor (.forked cut) expected = .notAt (some cut) := by
  simp [successor, different]

theorem unrecorded_cannot_pass_as_a_fork (expected : Cut) : successor .unrecorded expected = .unrecorded := rfl

def expectedTime (expected recorded : Option Int) : Bool := decide (expected = recorded)

theorem an_expected_time_checks_exactly_the_recorded_option (expected recorded : Option Int) :
    expectedTime expected recorded = true ↔ expected = recorded := by simp [expectedTime]

def lookupTime (cut : Nat) (newestFirst : List (Nat × Int)) : Option Int :=
  if cut = 0 then none else (newestFirst.find? (fun event => decide (event.1 ≤ cut))).map Prod.snd

theorem no_batches_at_or_below_the_cut_returns_no_recorded_time (cut : Nat) (batches : List (Nat × Int))
    (noneBefore : ∀ batch ∈ batches, cut < batch.1) : lookupTime cut batches = none := by
  induction batches with
  | nil => by_cases zero : cut = 0 <;> simp [lookupTime, zero]
  | cons batch rest ih =>
      have after := noneBefore batch (by simp)
      have outside : ¬ batch.1 ≤ cut := by omega
      have smaller := ih (fun other member => noneBefore other (List.mem_cons_of_mem _ member))
      by_cases zero : cut = 0
      · simp [lookupTime, zero]
      · simpa [lookupTime, zero, List.find?_cons, outside] using smaller

end RTDB.Serve.TerminalSuccessor
