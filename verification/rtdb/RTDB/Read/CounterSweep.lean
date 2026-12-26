import Std

namespace RTDB.Read.CounterSweep

def serves (owner home : Nat) : Prop := owner = home

def floor (cut : Int) (witness : Option Int) : Int :=
  match witness with
  | none => cut
  | some lower => if lower ≤ cut then cut else lower

def refresh (version : Nat) (pending : Option Int) : Option Nat :=
  pending.map (fun _ => version)

def counterKey (stop : Int) (width cap : Nat) : Prop :=
  0 < stop ∧ 0 < width ∧ width ≤ cap

def counterAdd (amount : Nat) (stop : Int) (width cap : Nat) (close : Int) : Prop :=
  0 < amount ∧ counterKey stop width cap ∧ stop < close

inductive Outcome where
  | retire
  | retry (delay attempt : Nat)
  | park (width : Nat)

def settlement (epoch : Nat) (key : Bool) (revision : Nat) (terms : Outcome) (cap : Nat) : Prop :=
  0 < epoch ∧ key = true ∧ 0 < revision ∧
    match terms with
    | .retire => True
    | .retry delay attempt => 0 < delay ∧ 0 < attempt
    | .park width => 0 < width ∧ width ≤ cap

def waitAllowed (terms : Outcome) (limit : Nat) : Prop :=
  match terms with
  | .retry delay _ => delay ≤ limit
  | .retire | .park _ => True

theorem a_due_add_is_past_its_window {amount width cap : Nat} {stop close : Int}
    (add : counterAdd amount stop width cap close) {cut : Int} {witness : Option Int}
    (due : close ≤ floor cut witness) :
    0 < stop ∧ stop < floor cut witness :=
  ⟨add.2.1.1, Int.lt_of_lt_of_le add.2.2 due⟩

theorem new_retry_has_bounded_delay {epoch revision delay attempt cap limit : Nat} {key : Bool}
    (valid : settlement epoch key revision (.retry delay attempt) cap)
    (allowed : waitAllowed (.retry delay attempt) limit) :
    0 < delay ∧ delay ≤ limit ∧ 0 < attempt :=
  ⟨valid.2.2.2.1, allowed, valid.2.2.2.2⟩

theorem earlier_retry_remains_replayable (cap limit : Nat) :
    settlement 1 true 1 (.retry (limit + 1) 1) cap ∧ ¬ waitAllowed (.retry (limit + 1) 1) limit := by
  simp [settlement, waitAllowed]

theorem closure_iff (cut close : Int) (witness : Option Int) :
    close ≤ floor cut witness ↔ close ≤ cut ∨ ∃ lower, witness = some lower ∧ close ≤ lower := by
  cases witness with
  | none => simp [floor]
  | some lower => simp [floor] <;> split <;> omega

theorem refresh_iff (version after : Nat) (pending : Option Int) :
    refresh version pending = some after ↔ pending.isSome = true ∧ version = after := by
  cases pending <;> simp [refresh]

end RTDB.Read.CounterSweep
