/-!
# Family head activation model

The E2 and E4 activation gate: one witness-selected journal for the erasure family head.
It replaces the retired `FamilyHead` TLA+ model with the same obligations.

* One witness compare-and-swap advances the journal at the exact next revision, and a decided revision never changes.
* A shared version attached to two units is judged through every attachment.
* A strong absent successor probe closes a read, while an unavailable probe gives no basis.
* A delayed restore cannot overwrite a newer exposure or another identity at its revision.
* A catalog root and its inventory become visible in one head.
* Prepared material is reclaimed only after its epoch is decided and when no winner committed it.
* The durable retired-through floor bounds admission and never regresses.
* A closed source refuses registration, and source destruction needs no remaining reach.

Each negative control in `verification/cases/lean-FamilyHead.json` comes with a reachability witness here that is independent of the mutated definition, so the controls are not vacuous.
The model is self-contained so the case runner can check it with `lean` alone.

The managed witness premise is linearizable conditional writes and strong reads of each item in the surviving regions.
RTDB controls neither voter identity nor membership.
The production state root (`rtdb/recovery/family-state/v2`:
issuer marks, introduced retirements, applied closures) is content-addressed regional material that the owner never
reclaims, so the reclamation obligation holds vacuously for it; the model still abstracts the root as an opaque value.

The link area `witness_record` binds `advance` and `registerExposure` to the steps that `RecoveryWitness` takes.
The link area `retired_floor` binds `Expired` and `retire` to the retirement floor that an erase seal checks.
-/
namespace RTDB.Erase.FamilyHead

/-- At the issuer mark itself the winning revision already owns the position. -/
def eraseReached (mark position : Nat) : Prop := position ≤ mark

inductive SealUse where
  | closed
  | original
  | freshTarget
  deriving DecidableEq

def appliedErase : Bool → Bool → SealUse
  | true, true => .original
  | true, false => .freshTarget
  | false, _ => .closed

def noSuccessorWork (sources : Nat) (owed : Bool) : Prop :=
  sources = 0 ∧ owed = false

theorem seal_replay_requires_both_identities (effect group : Bool) :
    appliedErase effect group = .original ↔ effect = true ∧ group = true := by
  cases effect <;> cases group <;> simp [appliedErase]

theorem rebuilt_sources_still_need_registration (sources : Nat) (present : 0 < sources) :
    appliedErase true false = .freshTarget ∧ ¬ noSuccessorWork sources false :=
  ⟨rfl, fun noWork => (Nat.ne_of_gt present) noWork.1⟩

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

/-! ## RecoveryWitness.read_index and register_exposure_record -/

/-- The hint or last successful probe fixes a prefix of the create-only journal.
    Only a successful missing successor ends the scan. A present item requires another
    probe, and transport failure cannot supply a negative observation. -/
def readBasis (scanned : Journal) (response : Option (Option Attempt)) : Option Journal :=
  match response with
  | some none => some scanned
  | some (some _) => none
  | none => none

/-- At the final strong read the journal is the immutable prefix and any suffix
    committed since its last observation. The hint need not have been current. -/
theorem read_basis_keeps_every_committed_close (scanned suffix : Journal) {basis : Journal}
    (served : readBasis scanned (some suffix.head?) = some basis) :
    basis = scanned ++ suffix := by
  cases suffix with
  | nil => simpa [readBasis] using served.symm
  | cons a rest => simp [readBasis] at served

theorem unavailable_probe_withholds_basis (scanned : Journal) :
    readBasis scanned none = none := rfl

def identicalName (held asked : List UInt8) : Prop := held = asked

theorem a_strict_prefix_is_a_different_placement (name : List UInt8) (extra : UInt8) (rest : List UInt8) :
    ¬ identicalName name (name ++ extra :: rest) := by
  intro same
  have lengths := congrArg List.length (show name = name ++ extra :: rest from same)
  simp at lengths <;> omega

def confirmsPut (next : Nat) (read : Option (Nat × Bool)) : Prop :=
  read = some (next, true)

theorem a_later_version_cannot_confirm_the_put (next version : Nat) (bytes : Bool)
    (later : next < version) : ¬ confirmsPut next (some (version, bytes)) := by
  simp [confirmsPut, Nat.ne_of_gt later]

def sameExposure (cut region fence : Bool) : Prop :=
  cut = true ∧ region = true ∧ fence = true

/-- For one fixed loss, source, replacement and certified cut, the conditional
    exposure write compares the family identity against the actual held record. -/
def registerExposure (held observed : Attempt) : Option Attempt :=
  if held = observed ∨ held.revision < observed.revision then some observed else none

theorem exposure_cannot_regress (held observed : Attempt)
    (settled : registerExposure held observed = some observed)
    (delayed : observed.revision ≤ held.revision) : held = observed := by
  unfold registerExposure at settled
  split at settled
  · rename_i h
    exact h.resolve_right (Nat.not_lt.mpr delayed)
  · cases settled

theorem an_exposure_retry_keeps_its_cut_region_and_fence (held observed : Attempt) (cut region fence : Bool)
    (bound : sameExposure cut region fence) (settled : registerExposure held observed = some observed)
    (delayed : observed.revision ≤ held.revision) :
    cut = true ∧ region = true ∧ fence = true ∧ held = observed :=
  ⟨bound.1, bound.2.1, bound.2.2, exposure_cannot_regress held observed settled delayed⟩

theorem interrupted_tip_update :
    let close : Attempt := ⟨.close, 2, [7]⟩
    let first : Attempt := ⟨.pin, 1, [5]⟩
    advance [first] close true = some [first, close] ∧
    readBasis [first] (some (some close)) = none ∧
    readBasis [first, close] (some none) = some [first, close] ∧
    registerExposure first close = some close ∧
    close ≠ { close with digests := [8] } := by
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

inductive TimingEvidence where
  | undeclared
  | unwitnessed
  | ready (bound : Nat) (lower : Int)

def retirementEvidence (bound : Option Nat) (witness : Option Int) : TimingEvidence :=
  match bound, witness with
  | none, _ => .undeclared
  | some _, none => .unwitnessed
  | some limit, some time =>
    if -9223372036854775808 < time ∧ time < 9223372036854775807 then .ready limit time else .unwitnessed

theorem retirement_uses_the_declared_bound_and_a_finite_witness
    (bound : Option Nat) (witness : Option Int) (limit : Nat) (lower : Int) :
    retirementEvidence bound witness = .ready limit lower ↔
      bound = some limit ∧ witness = some lower ∧ -9223372036854775808 < lower ∧ lower < 9223372036854775807 := by
  cases bound <;> cases witness <;> simp [retirementEvidence]
  split <;> simp_all <;> grind

abbrev AdmitsTarget (clock : BindingClock) (expiry : Nat) (opened : Bool) : Prop :=
  opened = true ∧ ¬ Expired clock expiry

theorem target_outlives_both_bounds {clock : BindingClock} {expiry : Nat} {opened : Bool}
    (admitted : AdmitsTarget clock expiry opened) :
    opened = true ∧ clock.keeperLower < expiry ∧ clock.retiredThrough < expiry := by
  refine ⟨admitted.1, ?_⟩
  have live := admitted.2
  unfold Expired at live
  omega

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

inductive ShipmentStep
  | insert | keep | repeated | conflict
  deriving DecidableEq

/-- Compare registrations at the same physical locator before filtering to one family. -/
def shipmentStep (fresh : Bool) (prior : Option Bool) : ShipmentStep :=
  if fresh then
    match prior with
    | none => .insert
    | some true => .keep
    | some false => .conflict
  else .repeated

def belongsToFamily (domain founder : Bool) : Prop := domain = true ∧ founder = true

theorem a_retained_registration_is_unique_consistent_and_in_the_requested_family
    (fresh domain founder : Bool) (prior : Option Bool) :
    ((shipmentStep fresh prior = .insert ∨ shipmentStep fresh prior = .keep) ∧ belongsToFamily domain founder) ↔
      fresh = true ∧ prior ≠ some false ∧ domain = true ∧ founder = true := by
  cases fresh <;> rcases prior with _ | (_ | _) <;> simp [shipmentStep, belongsToFamily]

end RTDB.Erase.FamilyHead
