import Std

set_option autoImplicit false

namespace RTDB.Reclaim.RecoveryCopy

def payload (bytes : Nat) : Prop := bytes ≠ 0

inductive Retirement (Tag : Type) where
  | create
  | complete
  | replace (observed : Tag)

def retire {Tag : Type} : Option (Nat × Tag) → Retirement Tag
  | none => .create
  | some (0, _) => .complete
  | some (_ + 1, tag) => .replace tag

theorem creates_iff_absent {Tag : Type} (object : Option (Nat × Tag)) :
    retire object = .create ↔ object = none := by
  cases object with
  | none => simp [retire]
  | some entry =>
    rcases entry with ⟨n, tag⟩
    cases n <;> simp [retire]

theorem replacement_exact {Tag : Type} (n : Nat) (observed target : Tag) :
    retire (some (n, observed)) = .replace target ↔ payload n ∧ observed = target := by
  cases n <;> simp [retire, payload]

inductive Reply where
  | confirmed
  | lost
  | ambiguous

def retry (prior : Bool) : Reply → Option Bool
  | .confirmed => none
  | .lost => some prior
  | .ambiguous => some true

def unknown (prior latest : Bool) : Prop := prior = true ∨ latest = true

theorem settles_iff_confirmed (prior : Bool) (reply : Reply) :
    retry prior reply = none ↔ reply = .confirmed := by
  cases reply <;> simp [retry]

theorem retry_uncertainty (prior next : Bool) (reply : Reply)
    (continued : retry prior reply = some next) (latest : Bool) :
    unknown next latest ↔ unknown prior latest ∨ reply = .ambiguous := by
  cases reply <;> cases prior <;> cases next <;> simp_all [retry, unknown]

inductive Standing where
  | absent
  | tombstone
  | identical
  | different

def classify : Option (Bool × Bool) → Standing
  | none => .absent
  | some (true, _) => .tombstone
  | some (false, true) => .identical
  | some (false, false) => .different

inductive Failure where
  | erased
  | conflict

def readback : Standing → Except Failure Bool
  | .absent => .ok false
  | .tombstone => .error .erased
  | .identical => .ok true
  | .different => .error .conflict

theorem confirms_exact_copy (object : Option (Bool × Bool)) :
    readback (classify object) = .ok true ↔ object = some (false, true) := by
  cases object with
  | none => simp [classify, readback]
  | some entry =>
    rcases entry with ⟨empty, agrees⟩
    cases empty <;> cases agrees <;> simp [classify, readback]

theorem tombstone_precedes_equality {Tag : Type} (tag : Tag) (agrees : Bool) :
    retire (some (0, tag)) = .complete ∧
      readback (classify (some (true, agrees))) = .error .erased := by
  exact ⟨rfl, rfl⟩

end RTDB.Reclaim.RecoveryCopy
