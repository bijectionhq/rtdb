import RTDB.Writer.Port

namespace RTDB.Writer.Policy

structure Release where
  pos : Nat
  recipient : Option Nat
  deriving Repr, DecidableEq

structure Observation where
  preferred : Option Bool
  active : Bool
  holding : Bool
  tenure : Option TenureKind
  released : Option Release
  retiring : Bool
  me : Nat
  deriving Repr, DecidableEq

def expected (o : Observation) : Option Nat :=
  match o.released with
  | some r => if r.recipient = none ∨ r.recipient = some o.me then some r.pos else none
  | none => none

def plan (o : Observation) (quiet : Nat) : Plan Nat :=
  if !o.active then .stay
  else if o.holding then
    if o.retiring || o.preferred == some false then .release none o.retiring else .stay
  else if o.preferred != some true then .stay
  else match expected o with
    | some p => .claim .none (some p)
    | none => .claim (if o.tenure = some .custody then .none else .quiet quiet) none

def memberReachable (control pgwire : Bool) : Bool := control && pgwire

def handoffObserved (predecessor installed observed : Nat) : Prop :=
  predecessor < installed ∧ installed = observed

def accurateClockSample (requested checked expiry observed low high : Int) : Prop :=
  requested ≤ checked ∧ checked < expiry ∧ low ≤ observed ∧ observed ≤ high

theorem claims_only_when_preferred_and_active (o : Observation) (quiet : Nat)
    (g : Guard) (p : Option Nat) (claim : plan o quiet = .claim g p) :
    o.active = true ∧ o.preferred = some true := by
  unfold plan at claim
  split at claim <;> simp_all
  split at claim
  · split at claim <;> simp_all
  · split at claim <;> simp_all

theorem unguarded_only_with_cause (o : Observation) (quiet : Nat) (p : Option Nat)
    (claim : plan o quiet = .claim .none p) :
    (expected o).isSome = true ∨ o.tenure = some .custody := by
  unfold plan at claim
  split at claim <;> simp_all
  split at claim
  · split at claim <;> simp_all
  · split at claim <;> simp_all
    split at claim <;> simp_all
    all_goals first | (rw [← claim]; exact Or.inl rfl) | (split at claim <;> simp_all)

theorem expect_iff_released (o : Observation) (quiet : Nat) (g : Guard) (p : Option Nat)
    (claim : plan o quiet = .claim g p) : p = expected o := by
  unfold plan at claim
  split at claim <;> simp_all
  split at claim
  · split at claim <;> simp_all
  · split at claim <;> simp_all
    split at claim <;> simp_all

theorem release_when_displaced (o : Observation) (quiet : Nat)
    (active : o.active = true) (holding : o.holding = true)
    (displaced : o.preferred = some false ∨ o.retiring = true) :
    plan o quiet = .release none o.retiring := by
  rcases displaced with h | h <;> simp [plan, active, holding, h]

theorem no_periodic_action (o : Observation) (quiet : Nat)
    (active : o.active = true) (holding : o.holding = true)
    (preferred : o.preferred = some true) (notRetiring : o.retiring = false) :
    plan o quiet = .stay := by
  simp [plan, active, holding, preferred, notRetiring]

theorem custody_retake_immediate (o : Observation) (quiet : Nat)
    (active : o.active = true) (eligible : o.preferred = some true)
    (follower : o.holding = false) (custody : o.tenure = some .custody) :
    plan o quiet = .claim .none (expected o) := by
  cases h : expected o <;> simp [plan, active, eligible, follower, custody, h]

end RTDB.Writer.Policy
