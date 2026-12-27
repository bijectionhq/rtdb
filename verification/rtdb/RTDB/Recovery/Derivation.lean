import Std

/-!
The durable derivation registry owns the destination fence. Model a single
registration by birth, independent of routing. Names, stamps and digests
stand for exact identifiers. The source and destination guards authenticate
the observations, exclude concurrent sends and check the machine counter
has room for the successor. This is a specification of transitions after
those checks, not a proof of keeper IO or of a digest implementation.
-/
set_option autoImplicit false

namespace RTDB.Recovery.Derivation

structure Origin where
  database : Nat
  writer : Nat
  birth : Option (Nat × Nat)
  deriving DecidableEq

structure Tip where
  owner : Origin
  position : Nat
  ancestry : Nat
  dependencies : List Nat

def admit (tip : Tip) (owner : Origin) (floor head : Nat) (frame : Option Nat) : Prop :=
  tip.owner = owner ∧ tip.position ≤ head ∧ floor ≤ head ∧
    match frame with
    | some ancestry => tip.ancestry = ancestry
    | none => tip.position < floor ∧ tip.owner.birth ≠ none

theorem collected_continuity (tip : Tip) (owner : Origin) (floor head : Nat) :
    admit tip owner floor head none ↔
      tip.owner = owner ∧ tip.position ≤ head ∧ floor ≤ head ∧
      tip.position < floor ∧ tip.owner.birth ≠ none := by
  rfl

theorem missing_retained_refuses (tip : Tip) (owner : Origin) (floor head : Nat)
    (retained : floor ≤ tip.position) : ¬ admit tip owner floor head none :=
  fun h => (Nat.not_lt_of_ge retained) h.2.2.2.1

theorem replacement_refuses (tip : Tip) (owner : Origin) (floor head : Nat) (frame : Option Nat)
    (changed : tip.owner ≠ owner) : ¬ admit tip owner floor head frame :=
  fun h => changed h.1

structure Head where
  birth : Nat
  generation : Nat
  digest : Nat
  deriving DecidableEq

structure Destination where
  head : Head
  populated : Bool
  deriving DecidableEq

structure Attempt where
  owner : Origin
  prior : Destination
  successor : Nat
  deriving DecidableEq

def Attempt.next (op : Attempt) : Destination :=
  ⟨{ op.prior.head with generation := op.prior.head.generation + 1, digest := op.successor }, true⟩

theorem distinct_heads (op : Attempt) : op.next.head ≠ op.prior.head := by
  intro same
  exact Nat.succ_ne_self op.prior.head.generation (congrArg Head.generation same)

structure Coverage where
  position : Nat
  ledger : Nat
  deriving DecidableEq

inductive Phase where
  | bound (head : Head)
  | prepared (op : Attempt)
  | published (head : Head) (ack : Option Coverage)
  | retired (head : Head) (receipt : Nat)
  deriving DecidableEq

def pending : Phase → Bool
  | .prepared _ | .published _ none => true
  | _ => false

def prepare (state : Phase) (op : Attempt) : Option Phase :=
  match state with
  | .bound h => if op.prior = ⟨h, false⟩ then some (.prepared op) else none
  | .published h _ => if op.prior = ⟨h, true⟩ then some (.prepared op) else none
  | .prepared old => if old = op then some (.prepared op) else none
  | .retired _ _ => none

theorem prepare_retry (op : Attempt) :
    prepare (.prepared op) op = some (.prepared op) := by
  simp [prepare]

theorem competing_write_refused (op other : Attempt) (different : op ≠ other) :
    prepare (.prepared op) other = none := by
  simp [prepare, different]

def settle (seen : Destination) : Phase :=
  if seen.populated then .published seen.head none else .bound seen.head

/-- Only the authoritative, exclusively reopened destination supplies a
positive observation. Refusal leaves the durable obligation unchanged. -/
def recover (owner : Origin) (seen : Option Destination) (state : Phase) : Phase :=
  match state, seen with
  | .prepared op, some d =>
    if owner = op.owner ∧ (d = op.prior ∨ d = op.next) then settle d else .prepared op
  | _, _ => state

theorem unknown_pending (owner : Origin) (op : Attempt) :
    recover owner none (.prepared op) = .prepared op ∧
    pending (recover owner none (.prepared op)) = true := by
  exact ⟨rfl, rfl⟩

theorem recovery_exact (owner : Origin) (op : Attempt) (d : Destination)
    (resolved : recover owner (some d) (.prepared op) ≠ .prepared op) :
    owner = op.owner ∧ (d = op.prior ∨ d = op.next) := by
  by_cases ok : owner = op.owner ∧ (d = op.prior ∨ d = op.next)
  · exact ok
  · exact False.elim (resolved (by simp only [recover, if_neg ok]))

theorem recovery_birth (owner : Origin) (op : Attempt) (d : Destination)
    (resolved : recover owner (some d) (.prepared op) ≠ .prepared op) :
    d.head.birth = op.prior.head.birth := by
  rcases (recovery_exact owner op d resolved).2 with rfl | rfl <;> rfl

theorem interrupted_before_write (op : Attempt) :
    recover op.owner (some op.prior) (.prepared op) = settle op.prior := by
  simp [recover]

theorem interrupted_after_write (op : Attempt) :
    recover op.owner (some op.next) (.prepared op) = .published op.next.head none := by
  simp [recover, settle, Attempt.next]

/-- Every further recovery, even after a second interruption, agrees
with the first settled outcome. -/
theorem recovery_stable (owner : Origin) (seen : Option Destination) (state : Phase) :
    recover owner seen (recover owner seen state) = recover owner seen state := by
  cases state with
  | prepared op =>
    cases seen with
    | none => rfl
    | some d =>
      by_cases admitted : owner = op.owner ∧ (d = op.prior ∨ d = op.next)
      · have resolved : recover owner (some d) (.prepared op) = settle d := by
          simp only [recover, if_pos admitted]
        rw [resolved]
        unfold settle
        split <;> rfl
      · simp only [recover, if_neg admitted]
  | _ => cases seen <;> rfl

/-- A durable prepare precedes any write. If publication loses its reply,
the pending registration survives a restart and an authoritative successor
readback recovers exactly the same unacknowledged head. -/
theorem lost_reply (op : Attempt) :
    (prepare (settle op.prior) op).map (recover op.owner none) =
      some (.prepared op) ∧
    recover op.owner (some op.next) (recover op.owner none (.prepared op)) =
      .published op.next.head none := by
  constructor
  · cases op with
    | mk owner prior successor =>
      cases prior with
      | mk h populated =>
        cases populated <;> simp [settle, prepare, recover]
  · exact interrupted_after_write op

/-- A changed coverage digest invalidates the live acknowledgement
before the next visit, independently of the destination generation. -/
def refresh (now : Coverage) : Phase → Phase
  | .published h (some ack) =>
    .published h (if ack = now then some ack else none)
  | other => other

theorem closure_renews_debt (head : Head) (position old next : Nat) (changed : old ≠ next) :
    pending (refresh ⟨position, next⟩ (.published head (some ⟨position, old⟩))) = true := by
  simp [refresh, changed, pending]

/-- A visit may issue a terminal receipt only on a matching populated
head. Resolve any prepared attempt before taking this step. -/
def retire (seen : Destination) (receipt : Nat) : Phase → Option Phase
  | .published h _ =>
    if seen = ⟨h, true⟩ then some (.retired h receipt) else none
  | _ => none

def mayRelease (state : Phase) (birth receipt : Nat) : Prop :=
  ∃ h, state = .retired h receipt ∧ birth = h.birth

theorem live_still_owed (h : Head) (ack : Option Coverage) (birth receipt : Nat) :
    ¬ mayRelease (.published h ack) birth receipt := by
  simp [mayRelease]

theorem release_exact (h : Head) (recorded birth receipt : Nat) :
    mayRelease (.retired h recorded) birth receipt ↔ birth = h.birth ∧ recorded = receipt := by
  constructor
  · rintro ⟨observed, eq, hb⟩
    cases eq
    exact ⟨hb, rfl⟩
  · rintro ⟨hb, rfl⟩
    exact ⟨h, rfl, hb⟩

theorem resolved_retirement (op : Attempt) (receipt : Nat) :
    retire op.next receipt (recover op.owner (some op.next) (.prepared op)) =
      some (.retired op.next.head receipt) := by
  rw [interrupted_after_write]
  simp [retire, Attempt.next]

theorem retirement_terminal (h : Head) (receipt : Nat) (op : Attempt) (now : Coverage) :
    prepare (refresh now (.retired h receipt)) op = none ∧
    pending (refresh now (.retired h receipt)) = false :=
  ⟨rfl, rfl⟩

/-- Read the sorted, still eligible IDs starting just after the persisted
cursor. Even a failed or deferred visit moves the cursor. Assume each
cursor write commits and eligibility is stable through this round. -/
def visits : Nat → List Nat → List Nat
  | 0, _ => []
  | _ + 1, [] => []
  | n + 1, i :: rest => i :: visits n (rest ++ [i])

theorem visits_prefix (xs ys : List Nat) : visits xs.length (xs ++ ys) = xs := by
  induction xs generalizing ys with
  | nil => rfl
  | cons i xs ih =>
    simp only [List.length_cons, List.cons_append, visits, List.append_assoc]
    rw [ih]

theorem rotation_complete (ids : List Nat) : visits ids.length ids = ids := by
  simpa using visits_prefix ids []

/-- A signed capture is usable only under a current hold on the same
source, coverage and grant. The authority supplies none on refusal. -/
structure Basis where
  owner : Origin
  coverage : Coverage
  grant : Nat
  deriving DecidableEq

def publish {α : Type} (captured : Basis) (hold : Option Basis) (answer : Option α) : Option α :=
  if hold = some captured then answer else none

theorem held_publish {α : Type} (basis : Basis) (answer : Option α) :
    publish basis (some basis) answer = answer := by
  simp [publish]

theorem stale_refuses {α : Type} (basis now : Basis) (answer : Option α)
    (changed : now.coverage ≠ basis.coverage) :
    publish basis (some now) answer = none := by
  have mismatch : now ≠ basis := fun eq => changed (congrArg Basis.coverage eq)
  simp [publish, mismatch]

end RTDB.Recovery.Derivation
