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

inductive Authorizes : Status → Nat → Prop where
  | first : Authorizes .empty epoch
  | openEpoch : highest ≤ epoch → Authorizes (.open highest) epoch
  | higherAfterRelease : previous < epoch → Authorizes (.released previous) epoch

theorem authorized_admission {s : Status} {epoch : Nat} (authorized : Authorizes s epoch) :
    admits s epoch = true := by
  cases authorized <;> simp_all [admits]

inductive Committed : Status → List Record → Prop where
  | nil : Committed status []
  | cons : Authorizes status entry.epoch →
    Committed (admitted entry.epoch entry.kind) tail → Committed status (entry :: tail)

def fold (s : Status) : List Record → Option Status
  | [] => some s
  | entry :: tail => (tenancyAdmit s entry.epoch entry.kind).bind (fun next => fold next tail)

theorem committed_all_apply {s : Status} {log : List Record} (contract : Committed s log) :
    (fold s log).isSome = true := by
  induction contract with
  | nil => rfl
  | cons ok _ ih => simpa [fold, tenancyAdmit, authorized_admission ok] using ih

private def highest : Status → Nat
  | .empty => 0
  | .open epoch | .released epoch | .retired epoch => epoch

private theorem highest_admitted (epoch : Nat) (kind : Kind) : highest (admitted epoch kind) = epoch := by
  cases kind with
  | release retire => cases retire <;> rfl
  | batch | other => rfl

private theorem authorized_epoch {s : Status} {epoch : Nat} (authorized : Authorizes s epoch) :
    highest s ≤ epoch := by
  cases authorized <;> simp_all [highest] <;> omega

theorem committed_epochs_ge {s : Status} {log : List Record} (contract : Committed s log) :
    ∀ record ∈ log, highest s ≤ record.epoch := by
  induction contract with
  | nil => simp
  | @cons status head tail authorized _ ih =>
    intro record membership
    rcases List.mem_cons.mp membership with rfl | inTail
    · exact authorized_epoch authorized
    · have kept := ih record inTail
      rw [highest_admitted] at kept
      exact Nat.le_trans (authorized_epoch authorized) kept

theorem released_epoch_never_reenters {log : List Record} {epoch : Nat}
    (afterRelease : Committed (.released epoch) log) : ∀ record ∈ log, epoch < record.epoch := by
  cases afterRelease with
  | nil => simp
  | @cons _ tail head authorized suffix =>
    intro record membership
    have e : epoch < head.epoch := by cases authorized; assumption
    rcases List.mem_cons.mp membership with rfl | inTail
    · exact e
    · have kept := committed_epochs_ge suffix record inTail
      rw [highest_admitted] at kept
      exact Nat.lt_of_lt_of_le e kept

theorem retirement_has_no_suffix {epoch : Nat} {log : List Record}
    (afterRetire : Committed (.retired epoch) log) : log = [] := by
  cases afterRetire with
  | nil => rfl
  | cons authorization _ => cases authorization

end RTDB.Writer.Tenure
