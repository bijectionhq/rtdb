import RTDB.Query.WitnessCustody

set_option autoImplicit false

namespace RTDB.Reclaim.AnswerRetirement

open RTDB.Read.WitnessCustody

def authority {T : Type} (same covered : Bool) (judge : T) : Option T :=
  if covered then (if same then some judge else none) else none

inductive Action (T : Type) where
  | retire
  | ask (cut : Nat) (judge : T)
  | keep
  | fragment

def action {T : Type} (cut : Option Nat) (floor : Nat) (purge : Option T) : Action T :=
  match cut, purge with
  | none, none => .fragment
  | none, some _ => .retire
  | some pos, none => if pos < floor then .retire else .keep
  | some pos, some judge => if pos < floor then .retire else .ask pos judge

def expiry (position floor : Nat) : Option Nat :=
  if position < floor then some floor else none

def releasable (position floor before after : Nat) (usable addressed : Bool) : Prop :=
  before = after ∧ floor ≤ position ∧ addressed = true ∧ usable = true

theorem an_authorized_purge_asks_the_same_judge {T : Type} (same covered : Bool)
    (judge returned : T) (cut floor : Nat) :
    action (some cut) floor (authority same covered judge) = .ask cut returned ↔
      same = true ∧ covered = true ∧ floor ≤ cut ∧ judge = returned := by
  by_cases ended : cut < floor
  · cases same <;> cases covered <;> simp [authority, action, ended, Nat.not_le.mpr ended]
  · cases same <;> cases covered <;> simp [authority, action, ended, Nat.le_of_not_gt ended]

theorem collected_iff_expired (cut floor : Nat) :
    action (some cut) floor (none : Option Unit) = .retire ↔ expiry cut floor = some floor := by
  by_cases ended : cut < floor <;> simp [action, expiry, ended]

/-- Completion accounts for an expired occurrence anywhere in the listing. -/
theorem expired_has_receipt (floor : Nat) (cut : Nat → Nat) (visits : List Visit)
    (receipts : List (Nat × Nat)) (complete : sweep floor cut visits = some receipts)
    (v : Visit) (listed : v ∈ visits)
    (retire : action (some (cut v.key)) floor (none : Option Unit) = .retire) :
    ∃ whenRemoved, (v.key, whenRemoved) ∈ receipts := by
  apply swept_address floor cut visits receipts complete v listed
  left
  by_cases ended : cut v.key < floor
  · exact ended
  · simp [action, ended] at retire

/-- Address binding supplies the equality of the loaded body and the expected bytes. -/
theorem redeem_with_lease {Body : Type} [DecidableEq Body] (expected : Body)
    (loaded : Option Body) (cut floor before after : Nat) (usable addressed : Bool)
    (binding : addressed = true ↔ loaded = some expected) :
    releasable cut floor before after usable addressed ↔
      redeem expected before after floor cut loaded = some expected ∧ usable = true := by
  rw [redeem_exact]
  simp [releasable, binding, and_assoc]

theorem no_redemption_after_retirement (cut first last before after : Nat)
    (monotone : first ≤ last) (usable addressed : Bool)
    (retired : action (some cut) first (none : Option Unit) = .retire) :
    ¬ releasable cut last before after usable addressed := by
  intro allowed
  have kept := Nat.le_trans monotone allowed.2.1
  simp [action, Nat.not_lt.mpr kept] at retired

end RTDB.Reclaim.AnswerRetirement
