import Std

namespace RTDB.Writer.Tenure

inductive Status where
  | empty | open (epoch : Nat) | released (epoch : Nat) | retired (epoch : Nat)
  deriving Repr, DecidableEq

inductive Kind where
  | batch | release (retire : Bool) | other
  deriving Repr, DecidableEq

def acceptsCommitted (retired released : Bool) (highest epoch : Nat) : Bool :=
  !retired && decide (if released then highest < epoch else highest ≤ epoch)

def admits (s : Status) (epoch : Nat) : Bool :=
  match s with
  | .empty => true
  | .open highest => decide (highest ≤ epoch)
  | .released previous => decide (previous < epoch)
  | .retired _ => false

def admitted (epoch : Nat) (kind : Kind) : Status :=
  match kind with
  | .release false => .released epoch
  | .release true => .retired epoch
  | _ => .open epoch

def tenancyAdmit (s : Status) (epoch : Nat) (kind : Kind) : Option Status :=
  if admits s epoch then some (admitted epoch kind) else none

theorem released_refuses (epoch : Nat) (kind : Kind) :
    tenancyAdmit (.released epoch) epoch kind = none := by
  simp [tenancyAdmit, admits]

theorem retired_refuses (epoch next : Nat) (kind : Kind) :
    tenancyAdmit (.retired epoch) next kind = none := rfl

theorem release_closes {s : Status} {epoch : Nat} {retire : Bool} {next : Status}
    (committed : tenancyAdmit s epoch (.release retire) = some next) :
    (∀ kind, tenancyAdmit next epoch kind = none) ∧
      (retire = true → ∀ later kind, tenancyAdmit next later kind = none) := by
  cases h : admits s epoch <;> simp [tenancyAdmit, h] at committed
  subst next
  cases retire <;> simp [admitted, released_refuses, retired_refuses]

structure Record where
  epoch : Nat
  kind : Kind
  deriving Repr, DecidableEq

inductive Committed : Status → List Record → Prop where
  | nil : Committed status []
  | cons : admits status entry.epoch = true →
    Committed (admitted entry.epoch entry.kind) tail → Committed status (entry :: tail)

def fold (s : Status) : List Record → Option Status
  | [] => some s
  | entry :: tail => (tenancyAdmit s entry.epoch entry.kind).bind (fun next => fold next tail)

theorem committed_all_apply {s : Status} {log : List Record} (contract : Committed s log) :
    (fold s log).isSome = true := by
  induction contract with
  | nil => rfl
  | cons ok _ ih => simpa [fold, tenancyAdmit, ok] using ih

end RTDB.Writer.Tenure
