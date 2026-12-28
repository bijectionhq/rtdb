set_option autoImplicit false

/-!
# What a refused write is told

An answer says `NOT_APPLIED` or `MAY_HAVE_APPLIED`. `value/src/ending.rs` takes the word from how far the write came, and
`adapter-services/src/protocol/status/effect.rs` joins what the error knows of earlier sends with what the reason says of this
one. Link area `write_told` binds these definitions to the contracts of both. `System.NotTaken` says what the word is worth in
the log. Lean was not run on this file.
-/

namespace RTDB.Core.WriteTold

/-- Every header must decode and a present detail must contribute a reply. -/
def completeStatus (count : Nat) (metadata detail reply : Bool) : Prop :=
  count = (if metadata then 1 else 0) ∧ detail = reply

/-- An unverifiable metadata error owns the position, including an explicit absence. -/
def receiptPosition (metadata : Option (Option Nat)) (body : Option Nat) : Option Nat :=
  metadata.getD body

theorem authoritative_position {count : Nat} {detail reply : Bool}
    (complete : completeStatus count true detail reply) (position body : Option Nat) :
    count = 1 ∧ detail = reply ∧ receiptPosition (some position) body = position :=
  ⟨complete.1, complete.2, rfl⟩

#print axioms authoritative_position

/-- The retry information in a decoded error header. -/
inductive RetryKeyState where
  | unspecified
  | expired
  | unverifiable
  | otherAnchor
  | occupied
  deriving DecidableEq

/-- Only expiration and a different anchor end retry authority. -/
def keyClosed (key : RetryKeyState) : Prop :=
  key = .expired ∨ key = .otherAnchor

/-- Which attempt a refusal can speak for, before checking the effect and receipt. -/
inductive RefusalScope where
  | retryKey
  | creation
  | other
  deriving DecidableEq

def keyRelative (scope : RefusalScope) : Prop := scope = .retryKey

def creationDenied (scope : RefusalScope) : Prop := scope = .creation

/-- An exchange can settle its own open effect only with evidence specific to this send. -/
def projectExchange (covered relative recorded openEffect : Bool) : Prop :=
  covered = true ∧ relative = false ∧ recorded = false ∧ openEffect = true

theorem creation_projection_iff (scope : RefusalScope) (covered relative recorded openEffect : Bool)
    (coverage : covered = true ↔ creationDenied scope)
    (key : relative = true ↔ keyRelative scope) :
    projectExchange covered relative recorded openEffect ↔
      creationDenied scope ∧ recorded = false ∧ openEffect = true := by
  cases scope <;> cases covered <;> cases relative <;>
    simp_all [creationDenied, keyRelative, projectExchange]

theorem unverifiable_retry_stays_open (covered recorded openEffect : Bool) :
    ¬ keyClosed .unverifiable ∧ ¬ projectExchange covered true recorded openEffect := by
  simp [keyClosed, projectExchange]

theorem projection_excludes_receipt {covered relative recorded openEffect : Bool}
    (projected : projectExchange covered relative recorded openEffect) :
    recorded = false ∧ openEffect = true :=
  projected.2.2

#print axioms creation_projection_iff
#print axioms unverifiable_retry_stays_open
#print axioms projection_excludes_receipt

/-- How far a write has come, as the server knows it. -/
inductive WriteState where
  | reads
  /-- No writer holds it, and none will. -/
  | notSent
  | maybeHeld
  | committed
  deriving Repr, DecidableEq

/-- The answer says `NOT_APPLIED`. -/
def toldNotApplied : WriteState → Bool
  | .reads | .notSent => true
  | .maybeHeld | .committed => false

/-- The answer has to leave the write open. `prior`: the error carries the mark that an earlier send is not settled.
`current`: the reason leaves this one open. -/
def leftOpen (prior current : Bool) : Bool := prior || current

/-- Whether the client is told `NOT_APPLIED`. -/
def told (prior current : Bool) : Bool := toldNotApplied (if leftOpen prior current then .maybeHeld else .notSent)

/-- `NOT_APPLIED` takes both: no mark, and a definite reason. -/
theorem told_iff (prior current : Bool) : told prior current = true ↔ prior = false ∧ current = false := by
  cases prior <;> cases current <;> decide

/-- An exit that loses the mark of an open send says `NOT_APPLIED`, and with the mark it does not. -/
theorem a_lost_mark_is_a_false_answer : told true false = false ∧ told false false = true := by decide

/-- A bare reason cannot settle a write once the backend has it. -/
def bareReasonOpen (writes handed : Bool) : Bool := writes && handed

/-- An unbound session cannot serve another request.
A bound session can survive an open refusal only when retry is final. -/
def endSession (detached unresolved finalRetry : Bool) : Bool :=
  detached || (unresolved && !finalRetry)

/-- Continuing after a bare refusal with retry still possible implies a definite answer,
even accounting for earlier uses of the same key. -/
theorem continuing_settles (prior writes handed detached : Bool)
    (continues : endSession detached (leftOpen prior (bareReasonOpen writes handed)) false = false) :
    told prior (bareReasonOpen writes handed) = true ∧ (writes = true → handed = false) := by
  revert continues
  cases prior <;> cases writes <;> cases handed <;> cases detached <;> decide

/-- The ingress can rule out an append on this exchange only before forwarding a keyed call. -/
def unappendedHere (keyed sent : Bool) : Bool := keyed && !sent

/-- Even a definite local non-append cannot settle an earlier use of the same key. -/
theorem unappended_preserves_prior (keyed sent prior : Bool)
    (localOnly : unappendedHere keyed sent = true) :
    keyed = true ∧ sent = false ∧ told prior (bareReasonOpen true sent) = (!prior) := by
  revert localOnly
  cases keyed <;> cases sent <;> cases prior <;> decide

/-- Evidence available when an order is refused. -/
inductive OrderKnowledge where
  | nothing
  | thisOne
  | settled
  deriving DecidableEq

/-- A durable decision that the order did nothing settles every attempt.
Otherwise, evidence about all attempts must also exclude a used key. -/
def orderSettled (known : OrderKnowledge) (decided used : Bool) : Bool :=
  match known with
  | .nothing | .thisOne => decided
  | .settled => decided || !used

/-- A definite answer to a nonterminal refusal excludes prior use as well as an unknown outcome. -/
theorem order_answer_excludes_prior_use (known : OrderKnowledge) (used unknown : Bool)
    (definite : told (!(orderSettled known false used)) unknown = true) :
    known = .settled ∧ used = false ∧ unknown = false := by
  revert definite
  cases known <;> cases used <;> cases unknown <;> decide

/-- The two effect fields must agree. A present witness must also explain the public class. -/
def refusalConsistent (sameEffect : Bool) (witness : Option Bool) : Prop :=
  sameEffect = true ∧ ∀ agrees, witness = some agrees → agrees = true

theorem inconsistent_refusal_rejected (sameEffect : Bool) (witness : Option Bool) :
    ¬ refusalConsistent false witness ∧ ¬ refusalConsistent sameEffect (some false) := by
  simp [refusalConsistent]

#print axioms inconsistent_refusal_rejected

/-- A durable refusal settles the key even when an earlier send had an unknown outcome. -/
def refusalOpen (recorded uncertain : Bool) : Bool :=
  if recorded then false else uncertain

/-- Only a checked decision reaches the caller's final proof requirement. -/
def proofSuffices (required quorum : Bool) : Bool :=
  if required then quorum else true

/-- A replay exception or a writer attestation may pass the initial check.
Neither can release a strict request without keeper votes. -/
theorem strict_release (replayed writer quorum : Bool) :
    ((replayed || writer || quorum) && proofSuffices true quorum) = quorum := by
  cases quorum <;> simp [proofSuffices]

/-- The unsigned verifier accepts only a stated reason without a recorded cut. -/
def unsignedRefusal (recorded reason : Bool) : Bool :=
  if recorded then false else reason

/-- On the unsigned path the writer cannot clear either source of uncertainty. -/
theorem unsigned_settlement (recorded reason prior current : Bool)
    (unsigned : unsignedRefusal recorded reason = true) :
    reason = true ∧
      (refusalOpen recorded (leftOpen prior current) = false ↔ told prior current = true) := by
  revert unsigned
  cases recorded <;> cases reason <;> cases prior <;> cases current <;> decide

theorem recorded_settlement (reason uncertain : Bool) :
    refusalOpen true uncertain = false ∧ unsignedRefusal true reason = false := by
  exact ⟨rfl, rfl⟩

#print axioms strict_release
#print axioms unsigned_settlement
#print axioms recorded_settlement
#print axioms order_answer_excludes_prior_use
#print axioms unappended_preserves_prior
#print axioms continuing_settles
#print axioms told_iff

def pinUntaken (unavailable mayHaveApplied : Bool) : Prop :=
  unavailable = true ∧ mayHaveApplied = true

theorem settled_pin_keeps_reason (unavailable : Bool) : ¬ pinUntaken unavailable false := by
  simp [pinUntaken]

end RTDB.Core.WriteTold
