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

/-- For a single atomic journal replacement, a durable prepare precedes the write. If publication loses its reply,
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

/-- A provider may persist bytes before its head can be selected. Refine
the atomic protocol above by recording exactly the previously absent objects
under an exclusive provider lock. The attempt identity includes the journal
generation. Names include temporary files owned by the corresponding digest.
The model assumes faithful, durable evidence of absence from that provider. -/
structure Batch where
  attempt : Attempt
  serial : Nat
  objects : List Nat

inductive BatchPhase where
  | reserved
  | staging
  | prepared
  | abandoned
  | selected
  deriving DecidableEq

/-- Each constructor adds one persistence boundary to a reachable trace.
An interrupted write leaves a subset of the intended objects. A selected
head continues to owe the ordinary published-copy obligation. -/
inductive Reachable (b : Batch) : BatchPhase → List Nat → Prop where
  | reserve : Reachable b .reserved []
  | stage : Reachable b .reserved [] → Reachable b .staging []
  | put {xs : List Nat} {id : Nat} : Reachable b .staging xs →
      id ∈ b.objects → Reachable b .staging (id :: xs)
  | prepareAll {xs : List Nat} : Reachable b .staging xs →
      (∀ id ∈ b.objects, id ∈ xs) → Reachable b .prepared xs
  | select {xs : List Nat} : Reachable b .prepared xs →
      Reachable b .selected xs
  | stop {xs : List Nat} {p : BatchPhase} : Reachable b p xs →
      (p = .staging ∨ p = .prepared) → Reachable b .abandoned xs
  | delete {xs ys : List Nat} : Reachable b .abandoned xs →
      (∀ id ∈ ys, id ∈ xs) → Reachable b .abandoned ys
  | cleaned : Reachable b .abandoned [] → Reachable b .reserved []
  | crash {p : BatchPhase} {xs : List Nat} : Reachable b p xs → Reachable b p xs

/-- Every retained byte belongs to the operation, and its custodian
cannot return to an idle reservation until the last byte is accounted for. -/
theorem copy_conservation (b : Batch) (p : BatchPhase) (xs : List Nat)
    (trace : Reachable b p xs) :
    ∀ id ∈ xs, id ∈ b.objects ∧ p ≠ .reserved := by
  induction trace with
  | reserve | stage | cleaned => simp
  | put _ named ih =>
    intro id present
    rcases List.mem_cons.mp present with same | tail
    · subst id
      exact ⟨named, by decide⟩
    · exact ⟨(ih id tail).1, by decide⟩
  | prepareAll _ _ ih => exact fun id h => ⟨(ih id h).1, by decide⟩
  | select _ ih => exact fun id h => ⟨(ih id h).1, by decide⟩
  | stop _ _ ih => exact fun id h => ⟨(ih id h).1, by decide⟩
  | delete _ subset ih => exact fun id h => ⟨(ih id (subset id h)).1, by decide⟩
  | crash _ ih => exact ih

theorem cancellation_empty (b : Batch) (xs : List Nat) (trace : Reachable b .reserved xs) :
    xs = [] := by
  cases xs with
  | nil => rfl
  | cons id rest => exact False.elim ((copy_conservation b _ _ trace id (by simp)).2 rfl)

/-- Stop sends before moving into cleanup. Observing the prior head
alone cannot authorize cleanup of a different operation. -/
def mayClean (b : Batch) (p : BatchPhase) (serial : Nat) (seen : Option Destination) : Prop :=
  p = .abandoned ∧ b.serial = serial ∧ seen = some b.attempt.prior

theorem selected_never_cleaned (b : Batch) (p : BatchPhase) (serial : Nat) :
    ¬ mayClean b p serial (some b.attempt.next) := by
  intro allowed
  exact distinct_heads b.attempt (congrArg Destination.head (Option.some.inj allowed.2.2))

theorem stale_cleanup_refused (b : Batch) (p : BatchPhase) (serial : Nat)
    (seen : Option Destination) (different : b.serial ≠ serial) :
    ¬ mayClean b p serial seen := fun h => different h.2.1


/-- A physical name contains the operation ordinal as well as the content
identity. The provider must supply complete, durable absence observations
and an injective namespace within this inventory. -/
structure Fleet where
  batch : Nat → Batch
  phase : Nat → BatchPhase
  copies : Nat → List Nat
  unique : ∀ i, (batch i).serial = i
  trace : ∀ i, Reachable (batch i) (phase i) (copies i)

theorem fleet_conservation (f : Fleet) (serial digest : Nat)
    (present : digest ∈ f.copies serial) :
    (f.batch serial).serial = serial ∧ digest ∈ (f.batch serial).objects ∧
      f.phase serial ≠ .reserved :=
  ⟨f.unique serial, copy_conservation _ _ _ (f.trace serial) digest present⟩

/-- An unlink can remove an abandoned name only. Even two copies with
identical content have different owners in the physical namespace. -/
def unlink (serial digest : Nat) (names : List (Nat × Nat)) :=
  names.filter (fun key => decide (key ≠ (serial, digest)))

theorem unlink_preserves_selected (f : Fleet) (i j digest : Nat)
    (seen : Option Destination) (allow : mayClean (f.batch i) (f.phase i) i seen)
    (live : f.phase j = .selected) (names : List (Nat × Nat)) :
    (j, digest) ∈ unlink i digest names ↔ (j, digest) ∈ names := by
  have different : j ≠ i := by
    intro same
    subst j
    rw [allow.1] at live
    cases live
  simp [unlink, different]

/-- A failed attempt can consume a turn with no decrease. For a fixed
coverage and predecessor, count only productive provider transitions.
These are bounds on remaining units of work, not wall-clock deadlines. -/
structure Debt where
  live : Nat
  cleanup : Nat

def service (d : Debt) (liveTurn productive : Bool) : Debt :=
  if productive then
    if liveTurn then ⟨d.live - 1, d.cleanup⟩ else ⟨d.live, d.cleanup - 1⟩
  else d

def runDebt (d : Debt) : List (Bool × Bool) → Debt
  | [] => d
  | (turn, ok) :: rest => runDebt (service d turn ok) rest

def credits (side : Bool) : List (Bool × Bool) → Nat
  | [] => 0
  | (turn, ok) :: rest => (if turn = side ∧ ok = true then 1 else 0) + credits side rest

theorem debt_accounting (d : Debt) (trace : List (Bool × Bool)) :
    (runDebt d trace).live = d.live - credits true trace ∧
    (runDebt d trace).cleanup = d.cleanup - credits false trace := by
  induction trace generalizing d with
  | nil => simp [runDebt, credits]
  | cons pair rest ih =>
    obtain ⟨turn, ok⟩ := pair
    have h := ih (service d turn ok)
    simp only [runDebt, h.1, h.2]
    cases turn <;> cases ok <;> simp [credits, service, Nat.sub_sub]

theorem finite_debt_clears (d : Debt) (trace : List (Bool × Bool))
    (live : d.live ≤ credits true trace) (cleanup : d.cleanup ≤ credits false trace) :
    (runDebt d trace).live = 0 ∧ (runDebt d trace).cleanup = 0 := by
  rw [(debt_accounting d trace).1, (debt_accounting d trace).2]
  exact ⟨Nat.sub_eq_zero_of_le live, Nat.sub_eq_zero_of_le cleanup⟩

/-- Opaque commitments stand for exact identities. A provider must
authenticate the receipt and fence, compare the exact register tag and
never reuse it, even on a transition back to identical idle bytes. -/
structure Ticket where
  birth : Nat
  epoch : Nat
  attempt : Nat
  authority : Nat
  request : Nat
  operation : Nat
  deriving DecidableEq

structure CapturePlan where
  owner : Origin
  prior : Destination
  expected : Option Nat
  deriving DecidableEq

def CapturePlan.exact (op : Attempt) : CapturePlan :=
  ⟨op.owner, op.prior, some op.successor⟩

structure Proposal where
  op : Attempt
  custodyOperation : Option Nat
  deriving DecidableEq

/-- A handoff can use an unchanged destination or a selected checkpoint.
In both cases the independent transport answers for this exact ticket. -/
inductive ReleaseOf where
  | unchanged (plan : CapturePlan)
  | checkpoint (proposal : Proposal)
  deriving DecidableEq

inductive Activity where
  | mutation
  | capture (plan : CapturePlan)
  | delivery (plan : CapturePlan) (observed : Basis)
  | prepared (proposal : Proposal) (observed : Basis)
  | rejected (proposal : Proposal) (observed : Basis)
  | selected (proposal : Proposal) (observed : Basis)
  | sending (output : ReleaseOf) (observed : Basis)
  | acknowledged (output : ReleaseOf) (observed : Basis)
  deriving DecidableEq

inductive RegisterState where
  | idle (birth epoch : Nat)
  | held (ticket : Ticket) (activity : Activity)
  deriving DecidableEq

/-- Only capture and mutation can acquire an idle register. A release
must first persist the exact observation under the original ticket. -/
def acquireClaim (t : Ticket) (target : Option CapturePlan) (state : RegisterState) : Option RegisterState :=
  if state = .idle t.birth t.epoch then
    some (.held t (match target with | none => .mutation | some plan => .capture plan))
  else none

def recordObservation (t : Ticket) (plan : CapturePlan) (basis : Basis)
    (state : RegisterState) : Option RegisterState :=
  if state = .held t (.capture plan) ∧ basis.grant = t.epoch ∧ basis.owner = plan.owner then
    some (.held t (.delivery plan basis))
  else none

def recordProposal (t : Ticket) (plan : CapturePlan) (basis : Basis) (p : Proposal)
    (state : RegisterState) : Option RegisterState :=
  if state = .held t (.delivery plan basis) ∧ p.op.owner = plan.owner ∧
     p.op.prior = plan.prior ∧ (plan.expected = none ∨ plan.expected = some p.op.successor) then
    some (.held t (.prepared p basis))
  else none

/-- The selected destination and disclosure are separate effects.
After a lost reply leave the last durable activity unchanged. -/
def recordSelection (p : Proposal) (taken : Bool) : Activity → Option Activity
  | .prepared proposed basis =>
    if proposed = p then some (if taken then .selected p basis else .rejected p basis)
    else none
  | _ => none

def beginDisclosure : Activity → Option Activity
  | .delivery plan basis => some (.sending (.unchanged plan) basis)
  | .selected p basis => some (.sending (.checkpoint p) basis)
  | _ => none

def acknowledge : Activity → Option Activity
  | .sending out basis => some (.acknowledged out basis)
  | _ => none

def mayComplete : Activity → Bool
  | .prepared _ _ | .sending _ _ => false
  | _ => true

inductive Resolution where
  | excluded
  | applied
  | disclosed
  | selected (proposal : Proposal)
  | combined (proposal : Proposal) (disclosed : Bool)
  deriving DecidableEq

def consistent : Activity → Resolution → Bool
  | .mutation, .excluded | .capture _, .excluded | .delivery _ _, .excluded
  | .prepared _ _, .excluded | .rejected _ _, .excluded => true
  | .mutation, .applied => true
  | .prepared p _, .selected seen | .selected p _, .selected seen => decide (p = seen)
  | .sending (.unchanged _) _, .excluded | .sending (.unchanged _) _, .disclosed
  | .acknowledged (.unchanged _) _, .disclosed => true
  | .sending (.checkpoint p) _, .combined seen _ => decide (p = seen)
  | .acknowledged (.checkpoint p) _, .combined seen true => decide (p = seen)
  | _, _ => false

theorem prepared_excludes_disclosure (p : Proposal) (b : Basis) :
    beginDisclosure (.prepared p b) = none ∧ mayComplete (.prepared p b) = false := by
  exact ⟨rfl, rfl⟩

theorem disclosure_is_single_use (out : ReleaseOf) (b : Basis) :
    beginDisclosure (.sending out b) = none ∧ mayComplete (.sending out b) = false ∧
    beginDisclosure (.acknowledged out b) = none := by
  exact ⟨rfl, rfl, rfl⟩

theorem selection_precedes_send (p : Proposal) (b : Basis) :
    (recordSelection p true (.prepared p b)).bind beginDisclosure =
      some (.sending (.checkpoint p) b) ∧
    (recordSelection p false (.prepared p b)).bind beginDisclosure = none := by
  simp [recordSelection, beginDisclosure]

theorem selected_send_needs_both_receipts (p : Proposal) (b : Basis) (r : Resolution) :
    consistent (.sending (.checkpoint p) b) r = true ↔
      ∃ sent, r = .combined p sent := by
  cases r <;> simp [consistent, eq_comm]

theorem acknowledged_send_cannot_be_excluded (p : Proposal) (b : Basis) :
    acknowledge (.sending (.checkpoint p) b) = some (.acknowledged (.checkpoint p) b) ∧
    consistent (.acknowledged (.checkpoint p) b) (.combined p false) = false ∧
    consistent (.acknowledged (.checkpoint p) b) .excluded = false := by
  exact ⟨rfl, rfl, rfl⟩

/-- The verifier authenticates an independent fence and receipt for the
entire ticket, activity and result. A clock tick grants no authority. -/
def settleClaim (verify : Ticket → Activity → Resolution → Bool)
    (t : Ticket) (activity : Activity) (result : Resolution)
    (state : RegisterState) : Option RegisterState :=
  if state = .held t activity ∧ consistent activity result = true ∧ verify t activity result = true then
    some (.idle t.birth (t.epoch + 1))
  else none

theorem held_excludes_writer (t other : Ticket) (activity : Activity) (target : Option CapturePlan) :
    acquireClaim other target (.held t activity) = none := by simp [acquireClaim]

theorem stale_settlement_refused (verify : Ticket → Activity → Resolution → Bool)
    (t other : Ticket) (activity held : Activity) (result : Resolution) (different : other ≠ t) :
    settleClaim verify other activity result (.held t held) = none := by
  simp [settleClaim, Ne.symm different]

theorem capture_cannot_settle_selected (verify : Ticket → Activity → Resolution → Bool)
    (t : Ticket) (plan : CapturePlan) (seen : Proposal) (state : RegisterState) :
    settleClaim verify t (.capture plan) (.selected seen) state = none := by
  simp [settleClaim, consistent]

theorem observed_is_not_prepared (verify : Ticket → Activity → Resolution → Bool)
    (t : Ticket) (plan : CapturePlan) (seen : Proposal) (basis : Basis) (state : RegisterState) :
    settleClaim verify t (.delivery plan basis) (.selected seen) state = none := by
  simp [settleClaim, consistent]

theorem prepared_cannot_change (t : Ticket) (plan : CapturePlan) (basis : Basis) (p q : Proposal) :
    recordProposal t plan basis q (.held t (.prepared p basis)) = none := by
  simp [recordProposal]

theorem selected_requires_exact_attempt (verify : Ticket → Activity → Resolution → Bool)
    (t : Ticket) (p seen : Proposal) (basis : Basis) (state : RegisterState) (different : p ≠ seen) :
    settleClaim verify t (.prepared p basis) (.selected seen) state = none := by
  simp [settleClaim, consistent, different]

theorem fencing_invalidates_grant (verify : Ticket → Activity → Resolution → Bool)
    (t next : Ticket) (activity : Activity) (result : Resolution) (state : RegisterState)
    (target : Option CapturePlan) (old : next.epoch = t.epoch) :
    (settleClaim verify t activity result state).bind (acquireClaim next target) = none := by
  unfold settleClaim
  split <;> simp [acquireClaim, old]

/-- A register projects to its writer groups and to the destination and
operation reservations. The owner admits a transition only when every
slot it will touch is available under the same CAS version. -/
inductive Slot where
  | group (id : Nat)
  | destination (birth : Nat)
  | operation (id : Nat)
  deriving DecidableEq

abbrev Slots := Slot → RegisterState
abbrev Footprint := Slot → Bool

def captures (group : Nat) (t : Ticket) (plan : CapturePlan) : Footprint
  | .group id => decide (id = group)
  | .destination birth => decide (birth = plan.prior.head.birth)
  | .operation id => decide (id = t.operation)

def allGroups : Footprint
  | .group _ => true
  | _ => false

def independent (a b : Footprint) : Prop :=
  ∀ s, a s = true → b s = false

def replaceSlots (a : Footprint) (next : Slots) (before : Slots) : Slots :=
  fun s => if a s then next s else before s

theorem erase_excludes_capture (id : Nat) (t : Ticket) (plan : CapturePlan) :
    ¬ independent allGroups (captures id t plan) := by
  intro disjoint
  have excluded := disjoint (.group id) rfl
  simp [captures] at excluded

theorem same_destination_excludes_capture (i j : Nat) (t u : Ticket) (p q : CapturePlan)
    (same : p.prior.head.birth = q.prior.head.birth) :
    ¬ independent (captures i t p) (captures j u q) := by
  intro disjoint
  have excluded := disjoint (.destination p.prior.head.birth) (by simp [captures])
  simp [captures, same] at excluded

theorem independent_replacement_preserves (a b : Footprint) (apart : independent a b)
    (s : Slot) (held : a s = true) (next before : Slots) :
    replaceSlots b next before s = before s := by
  simp [replaceSlots, apart s held]

theorem independent_replacements_commute (a b : Footprint) (apart : independent a b)
    (left right before : Slots) :
    replaceSlots a left (replaceSlots b right before) =
    replaceSlots b right (replaceSlots a left before) := by
  funext s
  cases h : a s with
  | false => simp [replaceSlots, h]
  | true => simp [replaceSlots, h, apart s h]

/-- Reserved slots are independent of provider format. Serializing an
additional fixed-width digest consumes exactly its own reservation. -/
theorem staging_capacity (used : Nat) (fits : used ≤ 16) :
    used * 32 + (16 - used) * 32 = 512 := by
  rw [← Nat.add_mul, Nat.add_sub_of_le fits]

end RTDB.Recovery.Derivation
