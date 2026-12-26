import Std

set_option autoImplicit false

namespace RTDB.Writer.ExportCheckpoint

inductive Plan (T : Type) where
  | read (store : T)
  | empty
  | unreadable
  | retired

def select {T : Type} (store : Option T) (slots : Bool) (version floor : Nat) : Plan T :=
  if version < floor then .retired
  else match store, slots with
    | some objects, _ => .read objects
    | none, true => .unreadable
    | none, false => .empty

theorem floor_dominates_storage {T : Type} (store : Option T) (slots : Bool)
    {version floor : Nat} (passed : version < floor) :
    select store slots version floor = .retired := by
  simp [select, passed]

theorem exactly_empty {T : Type} (store : Option T) (slots : Bool) (version floor : Nat) :
    select store slots version floor = .empty ↔ floor ≤ version ∧ store = none ∧ slots = false := by
  by_cases passed : version < floor
  · simp [select, passed, Nat.not_le_of_lt passed]
  · cases store <;> cases slots <;> simp [select, passed, Nat.le_of_not_gt passed]

theorem at_floor_read_or_refuse {T : Type} (store : Option T) (floor : Nat) :
    select store true floor floor =
      match store with
      | some objects => .read objects
      | none => .unreadable := by
  cases store <;> simp [select]

inductive Certification where
  | exactCut
  | gap
  | wrongEpoch

def certification (position : Nat) (time : Int) (epoch : Option Nat)
    (cut : Nat) (requested : Int) (writer : Nat) : Certification :=
  match epoch with
  | none => .gap
  | some seen =>
    if position = cut ∧ time = requested then
      if seen = writer then .exactCut else .wrongEpoch
    else .gap

theorem certified_iff (position : Nat) (time : Int) (epoch : Option Nat)
    (cut : Nat) (requested : Int) (writer : Nat) :
    certification position time epoch cut requested writer = .exactCut ↔
      position = cut ∧ time = requested ∧ epoch = some writer := by
  cases epoch with
  | none => simp [certification]
  | some seen =>
    by_cases p : position = cut <;> by_cases t : time = requested <;> by_cases e : seen = writer <;>
      simp [certification, p, t, e]

theorem incomplete_precedes_tenure (position : Nat) (time : Int) (epoch : Option Nat)
    (cut : Nat) (requested : Int) (writer : Nat) (gap : ¬ (position = cut ∧ time = requested)) :
    certification position time epoch cut requested writer = .gap := by
  cases epoch <;> simp [certification, gap]

def receiptStatus {T E : Type} : Except E (Option T) → Except E Bool
  | .error reason => .error reason
  | .ok record => .ok record.isSome

theorem settled_iff_published {T E : Type} (lookup : Except E (Option T)) :
    receiptStatus lookup = .ok true ↔ ∃ receipt, lookup = .ok (some receipt) := by
  cases lookup with
  | error reason => simp [receiptStatus]
  | ok record => cases record <;> simp [receiptStatus]

theorem receipt_failure_iff {T E : Type} (lookup : Except E (Option T)) (reason : E) :
    receiptStatus lookup = .error reason ↔ lookup = .error reason := by
  cases lookup <;> simp [receiptStatus]

end RTDB.Writer.ExportCheckpoint
