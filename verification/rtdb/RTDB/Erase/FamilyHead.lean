/-!
# Family head activation model

The E2 and E4 activation gate: one witness-selected journal for the erasure family head.
It replaces the retired `FamilyHead` TLA+ model with the same obligations.

* One witness compare-and-swap advances the journal at the exact next revision, and a decided revision never changes.
* A shared version attached to two units is judged through every attachment.
* Reads are quorum-confirmed (ReadIndex): an isolated former leader serves no basis.
* A voter that lost its disk rejoins only under a fresh identity after catching up.
* A catalog root and its inventory become visible in one head.
* Prepared material is reclaimed only after its epoch is decided and when no winner committed it.
* The durable retired-through floor bounds admission and never regresses.
* A closed source refuses registration, and source destruction needs no remaining reach.

Each negative control in `verification/cases/lean-FamilyHead.json` comes with a reachability witness here that is independent of the mutated definition, so the controls are not vacuous.
The model is self-contained so the case runner can check it with `lean` alone.

Proof debt (recorded, not checked): the production witness is a managed DynamoDB MRSC table, so the voter, fresh-identity
and lease premises above should become one environment premise (linearizable conditional puts per item, strong reads that
see every acknowledged put, in any two surviving regions). The production state root (`rtdb/recovery/family-state/v1`:
issuer marks, introduced retirements, applied closures) is content-addressed regional material that the owner never
reclaims, so the reclamation obligation holds vacuously for it; the model still abstracts the root as an opaque value.
-/
namespace RTDB.Erase.FamilyHead

/-! ## One witness journal -/

inductive Op
  | close
  | pin
  | release
  | authorize
  | settle
  | freeze
  | certify
  | retire
  | registerSource
  | releaseSource
  | publishRoot
  | releaseRoot
  deriving DecidableEq, Repr

structure Attempt where
  op : Op
  revision : Nat
  digests : List Nat
  deriving DecidableEq, Repr

abbrev Journal := List Attempt

/-- The witness admits an attempt only at the next revision, after every region prepared it. -/
def advance (journal : Journal) (attempt : Attempt) (preparedEverywhere : Bool) : Option Journal :=
  if attempt.revision = journal.length + 1 ∧ preparedEverywhere = true then some (journal ++ [attempt])
  else none

abbrev Won (journal : Journal) (attempt : Attempt) : Prop :=
  0 < attempt.revision ∧ journal[attempt.revision - 1]? = some attempt

/-- A lost or ambiguous reply is decided once the journal holds its revision. -/
abbrev Decided (journal : Journal) (attempt : Attempt) : Prop :=
  0 < attempt.revision ∧ attempt.revision ≤ journal.length

theorem advance_is_exact {journal next : Journal} {attempt : Attempt} {prepared : Bool}
    (advanced : advance journal attempt prepared = some next) :
    next = journal ++ [attempt] ∧ attempt.revision = journal.length + 1 ∧ prepared = true := by
  unfold advance at advanced
  split at advanced
  · rename_i guard
    exact ⟨(Option.some.inj advanced).symm, guard.1, guard.2⟩
  · cases advanced

theorem advanced_attempt_wins {journal next : Journal} {attempt : Attempt} {prepared : Bool}
    (advanced : advance journal attempt prepared = some next) : Won next attempt := by
  obtain ⟨rfl, revision, _⟩ := advance_is_exact advanced
  refine ⟨by omega, ?_⟩
  rw [revision, Nat.add_sub_cancel]
  simp

theorem one_attempt_wins_each_revision {journal : Journal} {first second : Attempt}
    (wonFirst : Won journal first) (wonSecond : Won journal second)
    (same : first.revision = second.revision) : first = second := by
  obtain ⟨_, atFirst⟩ := wonFirst
  obtain ⟨_, atSecond⟩ := wonSecond
  rw [same, atSecond] at atFirst
  exact (Option.some.inj atFirst).symm

theorem decided_outcome_is_final {journal : Journal} (extension : Journal) {attempt : Attempt}
    (decided : Decided journal attempt) : Won (journal ++ extension) attempt ↔ Won journal attempt := by
  have inside : attempt.revision - 1 < journal.length := by
    have positive := decided.1
    have bounded := decided.2
    omega
  simp only [Won, List.getElem?_append_left inside]

/-! ## Shared version (C3) with two units -/

inductive ErasureUnit
  | a
  | b
  deriving DecidableEq, Repr

/-- One shared version carries attachments from both units. -/
def sharedAttachments : List ErasureUnit := [.a, .b]

structure UnitState where
  closedA : Bool
  closedB : Bool
  pinnedA : Bool
  pinnedB : Bool
  deriving DecidableEq, Repr

def UnitState.closed (s : UnitState) : ErasureUnit → Bool
  | .a => s.closedA
  | .b => s.closedB

def UnitState.pinned (s : UnitState) : ErasureUnit → Bool
  | .a => s.pinnedA
  | .b => s.pinnedB

/-- The shared version is affected once any of its attachments' units closes. -/
def versionAffected (s : UnitState) : Bool := sharedAttachments.any s.closed

/-- Every attachment of an affected version is judged, not only the closed unit's own. -/
def judged (s : UnitState) (unit : ErasureUnit) : Bool :=
  versionAffected s && sharedAttachments.contains unit

def destroyAuthorized (s : UnitState) : Bool :=
  versionAffected s && !(sharedAttachments.any fun unit => judged s unit && s.pinned unit)

theorem shared_version_has_two_units : sharedAttachments.length = 2 := by decide

theorem closing_one_unit_affects_the_other_attachment :
    versionAffected ⟨false, true, true, false⟩ = true ∧ sharedAttachments.contains .a = true := by
  decide

theorem pin_on_any_attachment_survives (s : UnitState) (authorized : destroyAuthorized s = true) :
    s.pinnedA = false ∧ s.pinnedB = false := by
  revert authorized
  cases s with
  | mk closedA closedB pinnedA pinnedB =>
    cases closedA <;> cases closedB <;> cases pinnedA <;> cases pinnedB <;> decide

/-! ## Quorum-confirmed reads -/

inductive Endpoint
  | current
  | formerLeader
  deriving DecidableEq, Repr

structure ReadState where
  committed : List Op
  saved : List Op
  formerIsolated : Bool
  deriving DecidableEq, Repr

def initialRead : ReadState := ⟨[], [], false⟩

/-- The former leader keeps its applied basis when partitioned from the other two voters. -/
def isolate (s : ReadState) : ReadState := { s with saved := s.committed, formerIsolated := true }

/-- The remaining two voters form a majority and commit without the former leader. -/
def commitByMajority (s : ReadState) (op : Op) : ReadState := { s with committed := s.committed ++ [op] }

/-- A basis is served only after a quorum confirms the serving leader's commit index; no lease. -/
def readBasis (s : ReadState) : Endpoint → Option (List Op)
  | .current => some s.committed
  | .formerLeader => if s.formerIsolated then none else some s.committed

/-- The majority commits a closure after the former leader was isolated. -/
def leaseHazard : ReadState := commitByMajority (isolate initialRead) .close

theorem lease_hazard_is_reachable :
    Op.close ∈ leaseHazard.committed ∧ Op.close ∉ leaseHazard.saved ∧ leaseHazard.formerIsolated = true := by
  decide

theorem read_basis_keeps_every_committed_close (s : ReadState) (endpoint : Endpoint) {basis : List Op}
    (served : readBasis s endpoint = some basis) (closed : Op.close ∈ s.committed) : Op.close ∈ basis := by
  cases endpoint with
  | current =>
    simp only [readBasis, Option.some.injEq] at served
    subst served
    exact closed
  | formerLeader =>
    by_cases isolated : s.formerIsolated = true
    · simp [readBasis, isolated] at served
    · simp [readBasis, isolated] at served
      subst served
      exact closed

/-! ## Voter identity after disk loss -/

inductive VoterId
  | serving
  | recovery
  | independent
  | servingReplacement
  deriving DecidableEq, Repr

structure Voter where
  id : VoterId
  index : Nat
  deriving DecidableEq, Repr

/-- A member votes for a candidate whose log is at least as long as its own; two votes elect. -/
def elected (members : List Voter) (candidate : Voter) : Bool :=
  members.contains candidate &&
    decide (2 ≤ (members.filter fun voter => decide (voter.index ≤ candidate.index)).length)

def loseDisk (voter : Voter) : Voter := { voter with index := 0 }

def freshIdentity : VoterId → VoterId
  | .serving => .servingReplacement
  | .recovery => .recovery
  | .independent => .independent
  | .servingReplacement => .servingReplacement

/-- A voter that lost its disk rejoins under a fresh identity once it holds the committed log. -/
def rejoin (lost : Voter) (committed : Nat) : Voter := ⟨freshIdentity lost.id, committed⟩

/-- Serving and recovery committed one entry; the independent voter is still behind. -/
def rejoinedMembers : List Voter :=
  [rejoin (loseDisk ⟨.serving, 1⟩) 1, ⟨.recovery, 1⟩, ⟨.independent, 0⟩]

theorem stale_identity_would_win :
    elected [⟨.serving, 0⟩, ⟨.recovery, 1⟩, ⟨.independent, 0⟩] ⟨.serving, 0⟩ = true := by
  decide

theorem fresh_identity_is_not_reused : (rejoin (loseDisk ⟨.serving, 1⟩) 1).id ≠ .serving := by
  decide

theorem elected_leader_holds_every_commit :
    ∀ candidate ∈ rejoinedMembers, elected rejoinedMembers candidate = true → 1 ≤ candidate.index := by
  decide

/-! ## One-CAS catalog publication and inventory -/

structure FamilyRoot where
  catalog : Option Nat
  inventory : List Nat
  deriving DecidableEq, Repr

/-- Heads made visible by the witness when a staged catalog root is published. -/
def publishHeads (head : FamilyRoot) (root : Nat) : List FamilyRoot :=
  [{ catalog := some root, inventory := root :: head.inventory }]

theorem published_catalog_root_is_inventoried (head : FamilyRoot) (root : Nat) :
    ∀ next ∈ publishHeads head root, ∀ exposed, next.catalog = some exposed → exposed ∈ next.inventory := by
  intro next member exposed visible
  simp only [publishHeads, List.mem_singleton] at member
  subst member
  simp only [Option.some.injEq] at visible
  subst visible
  simp

/-! ## Reclamation of prepared material -/

abbrev Committed (journal : Journal) (digest : Nat) : Prop :=
  ∃ attempt ∈ journal, digest ∈ attempt.digests

/-- A prepared digest is reclaimable only once its preparation epoch is decided and no winner committed it. -/
abbrev MayReclaim (journal : Journal) (prepared : List Attempt) (digest : Nat) : Prop :=
  (∀ attempt ∈ prepared, digest ∈ attempt.digests → Decided journal attempt) ∧ ¬ Committed journal digest

def sharedPreparation : Attempt := ⟨.close, 1, [7]⟩

theorem open_epoch_material_can_still_win : Won ([] ++ [sharedPreparation]) sharedPreparation :=
  ⟨by decide, by decide⟩

theorem committed_material_is_live : Committed [sharedPreparation] 7 :=
  ⟨sharedPreparation, by simp, by decide⟩

theorem won_attempt_is_committed {journal : Journal} {attempt : Attempt} {digest : Nat}
    (won : Won journal attempt) (carried : digest ∈ attempt.digests) : Committed journal digest :=
  ⟨attempt, List.mem_iff_getElem?.mpr ⟨_, won.2⟩, carried⟩

theorem reclaimed_material_never_wins {journal : Journal} {prepared : List Attempt} {digest : Nat}
    (reclaimable : MayReclaim journal prepared digest) (extension : Journal) :
    ∀ attempt ∈ prepared, digest ∈ attempt.digests → ¬ Won (journal ++ extension) attempt := by
  intro attempt member carried won
  have decided := reclaimable.1 attempt member carried
  have current := (decided_outcome_is_final extension decided).mp won
  exact reclaimable.2 (won_attempt_is_committed current carried)

/-! ## Retired-through floor -/

structure BindingClock where
  keeperLower : Nat
  retiredThrough : Nat
  deriving DecidableEq, Repr

/-- An expiry at or below the keeper's witnessed lower bound or the durable retired floor has passed. -/
abbrev Expired (clock : BindingClock) (expiry : Nat) : Prop :=
  expiry ≤ clock.keeperLower ∨ expiry ≤ clock.retiredThrough

abbrev AdmitsBinding (clock : BindingClock) (identityExpiry requestExpiry : Nat) : Prop :=
  ¬ Expired clock identityExpiry ∧ ¬ Expired clock requestExpiry

/-- Retirement records the lower bound it acted on in the founder head. -/
def retire (clock : BindingClock) : BindingClock :=
  { clock with
    retiredThrough := if clock.retiredThrough < clock.keeperLower then clock.keeperLower else clock.retiredThrough }

/-- A keeper witness read after retirement may lag the floor that retirement recorded. -/
def laggingWitness : BindingClock := ⟨2, 4⟩

theorem lagging_witness_is_reachable :
    laggingWitness.keeperLower < laggingWitness.retiredThrough ∧ ¬ (3 ≤ laggingWitness.keeperLower) := by
  decide

theorem admitted_binding_outlives_retired_floor {clock : BindingClock} {identityExpiry requestExpiry : Nat}
    (admitted : AdmitsBinding clock identityExpiry requestExpiry) :
    clock.retiredThrough < identityExpiry ∧ clock.retiredThrough < requestExpiry := by
  simp only [AdmitsBinding, Expired] at admitted
  omega

theorem admitted_binding_outlives_keeper_bound {clock : BindingClock} {identityExpiry requestExpiry : Nat}
    (admitted : AdmitsBinding clock identityExpiry requestExpiry) :
    clock.keeperLower < identityExpiry ∧ clock.keeperLower < requestExpiry := by
  simp only [AdmitsBinding, Expired] at admitted
  omega

theorem retired_through_never_regresses (clock : BindingClock) :
    clock.retiredThrough ≤ (retire clock).retiredThrough ∧ clock.keeperLower ≤ (retire clock).retiredThrough := by
  by_cases lower : clock.retiredThrough < clock.keeperLower <;> simp [retire, lower] <;> omega

/-! ## Source closure -/

structure SourceState where
  targetClosed : Bool
  sourceClosed : Bool
  holderRegistered : Bool
  holderReleased : Bool
  replacementHolds : Bool
  deriving DecidableEq, Repr

/-- A holder reaches the source while its registration is live or a fork or loss replacement still holds it. -/
def reaches (s : SourceState) : Bool := (s.holderRegistered && !s.holderReleased) || s.replacementHolds

/-- Registration refuses once either the target scope or the source it would bind is closed. -/
def registrationAdmitted (s : SourceState) : Bool := !(s.targetClosed || s.sourceClosed)

/-- Source material is destroyed only for a closed source that no holder reaches. -/
def sourceDestroyAuthorized (s : SourceState) : Bool := s.sourceClosed && !(reaches s)

theorem open_target_with_closed_source_is_reachable :
    reaches ⟨false, true, true, false, false⟩ = true := by
  decide

theorem closed_source_refuses_registration (s : SourceState) (admitted : registrationAdmitted s = true) :
    s.sourceClosed = false ∧ s.targetClosed = false := by
  revert admitted
  cases s with
  | mk targetClosed sourceClosed holderRegistered holderReleased replacementHolds =>
    cases targetClosed <;> cases sourceClosed <;> cases holderRegistered <;> cases holderReleased <;>
      cases replacementHolds <;> decide

theorem destroyed_source_has_no_reach (s : SourceState) (authorized : sourceDestroyAuthorized s = true) :
    reaches s = false := by
  revert authorized
  cases s with
  | mk targetClosed sourceClosed holderRegistered holderReleased replacementHolds =>
    cases targetClosed <;> cases sourceClosed <;> cases holderRegistered <;> cases holderReleased <;>
      cases replacementHolds <;> decide

end RTDB.Erase.FamilyHead
