import Logkeeper.MutationSettlement
import RTDB.Reclaim.Kernel

universe u v

namespace RTDB.Reclaim.Provider

variable {Key : Type u} {Version : Type v}

abbrev Inventory (Key : Type u) (Version : Type v) := Key → Version → Prop

def erase (inventory : Inventory Key Version) (key : Key) (version : Version) :
    Inventory Key Version :=
  fun listedKey listedVersion =>
    inventory listedKey listedVersion ∧ ¬ (listedKey = key ∧ listedVersion = version)

def CompleteFor (listed actual : Inventory Key Version) (key : Key) (version : Version) : Prop :=
  actual key version → listed key version

theorem an_exact_removal_excludes_its_target (actual : Inventory Key Version) (key : Key)
    (version : Version) : ¬ erase actual key version key version := by
  simp [erase]

theorem an_exact_removal_preserves_other_versions (actual : Inventory Key Version)
    (key otherKey : Key) (version otherVersion : Version)
    (different : otherKey ≠ key ∨ otherVersion ≠ version) :
    erase actual key version otherKey otherVersion ↔ actual otherKey otherVersion := by
  have distinct : ¬ (otherKey = key ∧ otherVersion = version) := by
    intro same
    exact different.elim (fun h => h same.1) (fun h => h same.2)
  simp [erase, distinct]

theorem a_repeated_exact_removal_is_idempotent (actual : Inventory Key Version)
    (key otherKey : Key) (version otherVersion : Version) :
    erase (erase actual key version) key version otherKey otherVersion ↔
      erase actual key version otherKey otherVersion := by
  constructor
  · intro removed
    exact removed.1
  · intro removed
    exact ⟨removed, removed.2⟩

theorem a_complete_negative_observation_establishes_absence (listed actual : Inventory Key Version)
    (key : Key) (version : Version) (complete : CompleteFor listed actual key version)
    (unlisted : ¬ listed key version) : ¬ actual key version := by
  intro present
  exact unlisted (complete present)

#print axioms an_exact_removal_excludes_its_target
#print axioms an_exact_removal_preserves_other_versions
#print axioms a_repeated_exact_removal_is_idempotent
#print axioms a_complete_negative_observation_establishes_absence

namespace Upload

open Logkeeper.MutationSettlement (ImmutableSettlement TaggedSettlement settleImmutable settleTaggedMutation)

/-! Provider evidence in `rtdb_blob::upload` and the physical obligation in `rtdb_store::fork_upload::cancellation`. -/

/-! ## Operation- and content-bound staged upload settlement (`settle_staged_upload`) -/

inductive StagedUploadSettlement
  | owned
  | otherOperation
  | conflict
  | unsettled
deriving DecidableEq

def settleStagedUpload (observedPresent contentMatches operationMatches : Bool) :
    StagedUploadSettlement :=
  if observedPresent = false then
    .unsettled
  else if contentMatches = false then
    .conflict
  else if operationMatches = true then
    .owned
  else
    .otherOperation

def stagedUploadContent : StagedUploadSettlement → ImmutableSettlement
  | .owned => .won
  | .otherOperation => .won
  | .conflict => .conflict
  | .unsettled => .unsettled

def stagedUploadOperation : StagedUploadSettlement → TaggedSettlement
  | .owned => .landed
  | .otherOperation => .lost
  | .conflict => .lost
  | .unsettled => .resend

theorem stagedUpload_owned_iff {observedPresent contentMatches operationMatches : Bool} :
    settleStagedUpload observedPresent contentMatches operationMatches = .owned ↔
      observedPresent = true ∧ contentMatches = true ∧ operationMatches = true := by
  cases observedPresent <;> cases contentMatches <;> cases operationMatches <;> decide

theorem stagedUpload_otherOperation_iff {observedPresent contentMatches operationMatches : Bool} :
    settleStagedUpload observedPresent contentMatches operationMatches = .otherOperation ↔
      observedPresent = true ∧ contentMatches = true ∧ operationMatches = false := by
  cases observedPresent <;> cases contentMatches <;> cases operationMatches <;> decide

theorem stagedUpload_conflict_iff {observedPresent contentMatches operationMatches : Bool} :
    settleStagedUpload observedPresent contentMatches operationMatches = .conflict ↔
      observedPresent = true ∧ contentMatches = false := by
  cases observedPresent <;> cases contentMatches <;> cases operationMatches <;> decide

theorem stagedUpload_unsettled_iff {observedPresent contentMatches operationMatches : Bool} :
    settleStagedUpload observedPresent contentMatches operationMatches = .unsettled ↔
      observedPresent = false := by
  cases observedPresent <;> cases contentMatches <;> cases operationMatches <;> decide

/-- Content projection commutes with `settleImmutable` for all `(p, c, o) : Bool³`. -/
theorem stagedUploadContent_commutes (observedPresent contentMatches operationMatches : Bool) :
    stagedUploadContent (settleStagedUpload observedPresent contentMatches operationMatches) =
      settleImmutable observedPresent contentMatches := by
  cases observedPresent <;> cases contentMatches <;> cases operationMatches <;> decide

/-- Single-key immutable create-only register carrying both operation identity `Op` and
content `C`: once published at `(op, c)`, the key permanently holds `(op, c)`. -/
structure OpImmutableRegister (Op C : Type) where
  state : Nat → Option (Op × C)
  immutable : ∀ t1 t2 op c, t1 ≤ t2 → state t1 = some (op, c) → state t2 = some (op, c)

def OpImmutableRegister.PublishedBy {Op C : Type} (reg : OpImmutableRegister Op C)
    (now : Nat) (op : Op) (c : C) : Prop :=
  reg.state now = some (op, c)

def OpImmutableRegister.PublishedContent {Op C : Type} (reg : OpImmutableRegister Op C)
    (now : Nat) (c : C) : Prop :=
  ∃ op, reg.state now = some (op, c)

theorem staged_owned_sound {Op C : Type} {reg : OpImmutableRegister Op C}
    {t now : Nat} {op op' : Op} {c c' : C}
    {contentMatches operationMatches : Bool}
    (hle : t ≤ now) (hobs : reg.state t = some (op', c'))
    (hcontent : contentMatches = true ↔ c' = c)
    (hop : operationMatches = true ↔ op' = op)
    (h : settleStagedUpload true contentMatches operationMatches = .owned) :
    reg.PublishedBy now op c := by
  obtain ⟨_, hcBool, hoBool⟩ := stagedUpload_owned_iff.mp h
  have hc : c' = c := hcontent.mp hcBool
  have ho : op' = op := hop.mp hoBool
  rw [← hc, ← ho]
  exact reg.immutable t now op' c' hle hobs

theorem staged_otherOperation_sound {Op C : Type} {reg : OpImmutableRegister Op C}
    {t now : Nat} {op op' : Op} {c c' : C}
    {contentMatches operationMatches : Bool}
    (hle : t ≤ now) (hobs : reg.state t = some (op', c'))
    (hcontent : contentMatches = true ↔ c' = c)
    (hop : operationMatches = true ↔ op' = op)
    (h : settleStagedUpload true contentMatches operationMatches = .otherOperation) :
    reg.PublishedContent now c ∧ ∀ u c0, ¬ reg.PublishedBy u op c0 := by
  obtain ⟨_, hcBool, hoBool⟩ := stagedUpload_otherOperation_iff.mp h
  have hc : c' = c := hcontent.mp hcBool
  have hneq : op' ≠ op := fun heq => by
    have ht := hop.mpr heq
    rw [hoBool] at ht
    cases ht
  refine ⟨?_, ?_⟩
  · rw [← hc]
    exact ⟨op', reg.immutable t now op' c' hle hobs⟩
  · intro u c0 hpub
    rcases Nat.le_total u t with hle' | hle'
    · have heq := (reg.immutable u t op c0 hle' hpub).symm.trans hobs
      exact hneq (Prod.mk.inj (Option.some.inj heq)).1.symm
    · have heq := (reg.immutable t u op' c' hle' hobs).symm.trans hpub
      exact hneq (Prod.mk.inj (Option.some.inj heq)).1

theorem staged_conflict_never_published {Op C : Type} {reg : OpImmutableRegister Op C}
    {t : Nat} {op' : Op} {c c' : C}
    {contentMatches operationMatches : Bool}
    (hobs : reg.state t = some (op', c'))
    (hcontent : contentMatches = true ↔ c' = c)
    (h : settleStagedUpload true contentMatches operationMatches = .conflict) :
    ∀ u, ¬ reg.PublishedContent u c := by
  obtain ⟨_, hcBool⟩ := stagedUpload_conflict_iff.mp h
  have hneq : c' ≠ c := fun heq => by
    have ht := hcontent.mpr heq
    rw [hcBool] at ht
    cases ht
  intro u hpub
  obtain ⟨op0, hst⟩ := hpub
  rcases Nat.le_total u t with hle | hle
  · have heq := (reg.immutable u t op0 c hle hst).symm.trans hobs
    exact hneq (Prod.mk.inj (Option.some.inj heq)).2.symm
  · have heq := (reg.immutable t u op' c' hle hobs).symm.trans hst
    exact hneq (Prod.mk.inj (Option.some.inj heq)).2

/-! ## Cancelled upload settlement & logical-vs-physical obligations (`settle_cancelled_upload`) -/

inductive ForkCancellation
  | unconfirmed | allocationReleased | fenced
deriving DecidableEq

def ForkCancellation.releasesAllocation (c : ForkCancellation) := decide (c ≠ .unconfirmed)
def ForkCancellation.fencesTransfer (c : ForkCancellation) := decide (c = .fenced)

inductive CancelSettlement
  | committed
  | convergedOther
  | conflict
  | abandoned
  | pending
deriving DecidableEq

def settleCancelledUpload (providerFenced observedPresent contentMatches operationMatches : Bool) :
    CancelSettlement :=
  match settleStagedUpload observedPresent contentMatches operationMatches with
  | .owned => .committed
  | .otherOperation => if providerFenced = true then .convergedOther else .pending
  | .conflict => if providerFenced = true then .conflict else .pending
  | .unsettled => if providerFenced = true then .abandoned else .pending

def cancelPhysicallySettled : CancelSettlement → Bool
  | .pending => false
  | .committed | .convergedOther | .conflict | .abandoned => true

/-- `openAttempt` corresponds to `CancelObligation::Open`. -/
inductive CancelObligation
  | openAttempt
  | logicallyClosedPhysicalOwed
  | physicallyDischarged (settlement : CancelSettlement)
deriving DecidableEq

inductive CancelAuthority
  | openAttempt | draining | logicallyClosed
deriving DecidableEq

def settleCancelObligation (authorityFenced : CancelAuthority) (settlement : CancelSettlement) :
    CancelObligation :=
  match settlement with
  | .pending => if authorityFenced ≠ .openAttempt then .logicallyClosedPhysicalOwed else .openAttempt
  | settled => .physicallyDischarged settled

theorem draining_preserves_debt (s : CancelSettlement) :
    settleCancelObligation .draining s = settleCancelObligation .logicallyClosed s := by
  cases s <;> rfl

theorem cancel_committed_iff {providerFenced observedPresent contentMatches operationMatches : Bool} :
    settleCancelledUpload providerFenced observedPresent contentMatches operationMatches = .committed ↔
      observedPresent = true ∧ contentMatches = true ∧ operationMatches = true := by
  cases providerFenced <;> cases observedPresent <;> cases contentMatches <;> cases operationMatches <;> decide

theorem cancel_convergedOther_iff {providerFenced observedPresent contentMatches operationMatches : Bool} :
    settleCancelledUpload providerFenced observedPresent contentMatches operationMatches = .convergedOther ↔
      providerFenced = true ∧ observedPresent = true ∧ contentMatches = true ∧ operationMatches = false := by
  cases providerFenced <;> cases observedPresent <;> cases contentMatches <;> cases operationMatches <;> decide

theorem cancel_conflict_iff {providerFenced observedPresent contentMatches operationMatches : Bool} :
    settleCancelledUpload providerFenced observedPresent contentMatches operationMatches = .conflict ↔
      providerFenced = true ∧ observedPresent = true ∧ contentMatches = false := by
  cases providerFenced <;> cases observedPresent <;> cases contentMatches <;> cases operationMatches <;> decide

theorem cancel_abandoned_iff {providerFenced observedPresent contentMatches operationMatches : Bool} :
    settleCancelledUpload providerFenced observedPresent contentMatches operationMatches = .abandoned ↔
      providerFenced = true ∧ observedPresent = false := by
  cases providerFenced <;> cases observedPresent <;> cases contentMatches <;> cases operationMatches <;> decide

theorem cancel_pending_iff {providerFenced observedPresent contentMatches operationMatches : Bool} :
    settleCancelledUpload providerFenced observedPresent contentMatches operationMatches = .pending ↔
      providerFenced = false ∧ ¬ (observedPresent = true ∧ contentMatches = true ∧ operationMatches = true) := by
  cases providerFenced <;> cases observedPresent <;> cases contentMatches <;> cases operationMatches <;> decide

theorem cancel_physicallySettled_iff {providerFenced observedPresent contentMatches operationMatches : Bool} :
    cancelPhysicallySettled
      (settleCancelledUpload providerFenced observedPresent contentMatches operationMatches) = true ↔
      (observedPresent = true ∧ contentMatches = true ∧ operationMatches = true) ∨ providerFenced = true := by
  cases providerFenced <;> cases observedPresent <;> cases contentMatches <;> cases operationMatches <;> decide

theorem authorized_discharge (c : ForkCancellation) (present content operation : Bool) :
    cancelPhysicallySettled (settleCancelledUpload c.fencesTransfer present content operation) = true ↔
      c = .fenced ∨ (present = true ∧ content = true ∧ operation = true) := by
  rw [cancel_physicallySettled_iff, or_comm]
  simp [ForkCancellation.fencesTransfer]

theorem allocation_only_release (c : ForkCancellation) :
    (c.releasesAllocation = true ∧
      settleCancelledUpload c.fencesTransfer true true false = .pending) ↔
      c = .allocationReleased := by
  cases c <;> decide

theorem cancel_fenced_never_pending {observedPresent contentMatches operationMatches : Bool} :
    settleCancelledUpload true observedPresent contentMatches operationMatches ≠ .pending := by
  cases observedPresent <;> cases contentMatches <;> cases operationMatches <;> decide

theorem cancel_unfenced_non_owned_pending {observedPresent contentMatches operationMatches : Bool}
    (hnotOwned : ¬ (observedPresent = true ∧ contentMatches = true ∧ operationMatches = true)) :
    settleCancelledUpload false observedPresent contentMatches operationMatches = .pending := by
  exact cancel_pending_iff.mpr ⟨rfl, hnotOwned⟩

/-- A durable authority fence never discharges a `Pending` physical reclamation obligation on its own. -/
theorem cancel_obligation_never_discharges_pending (authorityFenced : CancelAuthority) (s : CancelSettlement) :
    settleCancelObligation authorityFenced .pending ≠ .physicallyDischarged s := by
  cases authorityFenced <;> cases s <;> decide

theorem cancel_obligation_logical_closure_keeps_physical_owed
    {observedPresent contentMatches operationMatches : Bool} :
    settleCancelObligation .logicallyClosed
      (settleCancelledUpload false observedPresent contentMatches operationMatches) =
        .logicallyClosedPhysicalOwed ↔
      ¬ (observedPresent = true ∧ contentMatches = true ∧ operationMatches = true) := by
  cases observedPresent <;> cases contentMatches <;> cases operationMatches <;> decide

theorem cancel_obligation_delayed_commit_discharges (authorityFenced : CancelAuthority) (providerFenced : Bool) :
    settleCancelObligation authorityFenced
      (settleCancelledUpload providerFenced true true true) =
        .physicallyDischarged .committed := by
  cases authorityFenced <;> cases providerFenced <;> decide

/-- Single-key erasable register history over unique single-use upload operations `Op` and
content values `C`. Once a single-use operation commits and the key is later erased, that
operation cannot commit a second time (`singleUse`). -/
structure ErasableOpRegister (Op C : Type) where
  state : Nat → Option (Op × C)
  singleUse : ∀ t1 t2 t3 op c1 c3, t1 ≤ t2 → t2 ≤ t3 →
    state t1 = some (op, c1) → state t3 = some (op, c3) →
    ∃ c2, state t2 = some (op, c2)

/-- Provider-fenced cancellation of `myOp` at `tCancel`: `myOp` cannot newly materialize the
key at any time `t ≥ tCancel` unless `myOp` already occupied the key at `tCancel`. -/
def ErasableOpRegister.ProviderFencedAt {Op C : Type} (reg : ErasableOpRegister Op C)
    (tCancel : Nat) (myOp : Op) : Prop :=
  ∀ t c, tCancel ≤ t → reg.state t = some (myOp, c) →
    ∃ c0, reg.state tCancel = some (myOp, c0)

/-- Observing THIS single-use upload committed (`CancelSettlement.committed`) proves that even
after subsequent erasure, this exact operation can never resurrect the key — regardless of
whether `providerFenced` was true or false. -/
theorem cancel_committed_no_late_resurrection {Op C : Type} {reg : ErasableOpRegister Op C}
    {tObs tErase tLater : Nat} {myOp op' : Op} {c' : C}
    {providerFenced contentMatches opMatches : Bool}
    (hle1 : tObs ≤ tErase) (hle2 : tErase ≤ tLater)
    (hobs : reg.state tObs = some (op', c'))
    (herase : reg.state tErase = none)
    (hop : opMatches = true ↔ op' = myOp)
    (h : settleCancelledUpload providerFenced true contentMatches opMatches = .committed) :
    ∀ c2, reg.state tLater ≠ some (myOp, c2) := by
  obtain ⟨_, _, hoBool⟩ := cancel_committed_iff.mp h
  have ho : op' = myOp := hop.mp hoBool
  rw [ho] at hobs
  intro c2 hres
  obtain ⟨_, hmid⟩ := reg.singleUse tObs tErase tLater myOp c' c2 hle1 hle2 hobs hres
  rw [herase] at hmid
  cases hmid

/-- Under provider-fenced cancellation (`providerFenced = true`) and observed absence at `tCancel`,
`CancelSettlement.abandoned` guarantees `myOp` never lands at or after `tCancel`. -/
theorem cancel_abandoned_fenced_never_lands {Op C : Type} {reg : ErasableOpRegister Op C}
    {tCancel : Nat} {myOp : Op}
    {providerFenced contentMatches opMatches : Bool}
    (hfenced : providerFenced = true → reg.ProviderFencedAt tCancel myOp)
    (habs : reg.state tCancel = none)
    (h : settleCancelledUpload providerFenced false contentMatches opMatches = .abandoned) :
    ∀ t c, tCancel ≤ t → reg.state t ≠ some (myOp, c) := by
  obtain ⟨hpf, _⟩ := cancel_abandoned_iff.mp h
  intro t c hle hland
  obtain ⟨_, h0⟩ := (hfenced hpf) t c hle hland
  rw [habs] at h0
  cases h0

/-- Under provider-fenced cancellation (`providerFenced = true`) and another operation holding
expected content at `tCancel`, `CancelSettlement.convergedOther` proves both content agreement
and that `myOp` can never resurrect the key even if the occupying object is later erased. -/
theorem cancel_convergedOther_fenced_safe_after_erasure {Op C : Type} {reg : ErasableOpRegister Op C}
    {tCancel : Nat} {myOp op' : Op} {c c' : C}
    {providerFenced contentMatches opMatches : Bool}
    (hfenced : providerFenced = true → reg.ProviderFencedAt tCancel myOp)
    (hobs : reg.state tCancel = some (op', c'))
    (hcontent : contentMatches = true ↔ c' = c)
    (hop : opMatches = true ↔ op' = myOp)
    (h : settleCancelledUpload providerFenced true contentMatches opMatches = .convergedOther) :
    c' = c ∧ op' ≠ myOp ∧ ∀ t c2, tCancel ≤ t → reg.state t ≠ some (myOp, c2) := by
  obtain ⟨hpf, _, hcBool, hoBool⟩ := cancel_convergedOther_iff.mp h
  have hc : c' = c := hcontent.mp hcBool
  have hneq : op' ≠ myOp := fun heq => by
    have ht := hop.mpr heq
    rw [hoBool] at ht
    cases ht
  refine ⟨hc, hneq, ?_⟩
  intro t c2 hle hland
  obtain ⟨_, h0⟩ := (hfenced hpf) t c2 hle hland
  have heq := hobs.symm.trans h0
  exact hneq (Prod.mk.inj (Option.some.inj heq)).1

/-- Impossibility / separating history (attached unfenced absent upload):
two valid single-use histories are observationally indistinguishable at `tCancel = 0` under
`providerFenced = false` (`state 0 = none`), yet one remains permanently absent while the other
materializes `myOp = 1` at `t = 1`. No sound provider-only classifier can return `.abandoned`
without violating delayed-write safety; logical closure therefore transitions to
`.logicallyClosedPhysicalOwed` while keeping the physical obligation visible. -/
theorem impossibility_unfenced_absent_resurrection :
    ∃ (rAbsent rDelayed : ErasableOpRegister Nat Nat),
      rAbsent.state 0 = none ∧
      rDelayed.state 0 = none ∧
      (∀ t, rAbsent.state t = none) ∧
      rDelayed.state 1 = some (1, 42) ∧
      settleCancelledUpload false false false false = .pending ∧
      settleCancelObligation .logicallyClosed (settleCancelledUpload false false false false) =
        .logicallyClosedPhysicalOwed := by
  let rAbsent : ErasableOpRegister Nat Nat := {
    state := fun _ => none
    singleUse := by
      intro _ _ _ _ _ _ _ _ h1 _
      cases h1
  }
  let rDelayed : ErasableOpRegister Nat Nat := {
    state := fun t => if t = 0 then none else some (1, 42)
    singleUse := by
      intro t1 t2 t3 op c1 c3 h12 _ h1 _
      cases t1 with
      | zero => simp at h1
      | succ n1 =>
        cases t2 with
        | zero => cases h12
        | succ n2 =>
          simp at h1
          exact ⟨42, by simp [← h1.1]⟩
  }
  exact ⟨rAbsent, rDelayed, rfl, rfl, fun _ => rfl, rfl, by decide, by decide⟩

/-- Impossibility / separating history (unfenced other-operation same-content convergence):
two valid single-use histories are observationally indistinguishable at `tCancel = 0` under
`providerFenced = false` (`state 0 = some (2, 42)`, matching payload `42` under `otherOp = 2 ≠ 1`),
yet in the second history the key is erased at `t = 1` and `myOp = 1` resurrects erased bytes at
`t = 2`. Therefore unfenced same-content convergence MUST remain `.pending` /
`.logicallyClosedPhysicalOwed`, never `.convergedOther`. -/
theorem impossibility_unfenced_other_op_post_erasure_resurrection :
    ∃ (rOtherStays rResurrects : ErasableOpRegister Nat Nat),
      rOtherStays.state 0 = some (2, 42) ∧
      rResurrects.state 0 = some (2, 42) ∧
      rResurrects.state 1 = none ∧
      rResurrects.state 2 = some (1, 42) ∧
      settleCancelledUpload false true true false = .pending ∧
      settleCancelledUpload true true true false = .convergedOther ∧
      settleCancelObligation .logicallyClosed (settleCancelledUpload false true true false) =
        .logicallyClosedPhysicalOwed := by
  let rOtherStays : ErasableOpRegister Nat Nat := {
    state := fun _ => some (2, 42)
    singleUse := by
      intro _ _ _ _ _ _ _ _ h1 _
      simp at h1
      exact ⟨42, by simp [← h1.1]⟩
  }
  let rResurrects : ErasableOpRegister Nat Nat := {
    state := fun t =>
      match t with
      | 0 => some (2, 42)
      | 1 => none
      | _ => some (1, 42)
    singleUse := by
      intro t1 t2 t3 op c1 c3 h12 h23 h1 h3
      cases t1 with
      | zero =>
        simp at h1
        cases t3 with
        | zero =>
          have h20 : t2 = 0 := Nat.le_zero.mp h23
          subst h20
          exact ⟨42, by simp [← h1.1]⟩
        | succ n3 =>
          cases n3 with
          | zero => simp at h3
          | succ k3 =>
            simp at h3
            have hne : (2 : Nat) = 1 := h1.1.trans h3.1.symm
            cases hne
      | succ n1 =>
        cases n1 with
        | zero => simp at h1
        | succ k1 =>
          simp at h1
          cases t2 with
          | zero => cases h12
          | succ n2 =>
            cases n2 with
            | zero =>
              have hle0 : k1 + 1 ≤ 0 := Nat.le_of_succ_le_succ h12
              cases hle0
            | succ k2 =>
              exact ⟨42, by simp [← h1.1]⟩
  }
  exact ⟨rOtherStays, rResurrects, rfl, rfl, rfl, rfl, by decide, by decide, by decide⟩

theorem stagedUploadOperation_commutes (observedPresent contentMatches operationMatches : Bool) :
    stagedUploadOperation (settleStagedUpload observedPresent contentMatches operationMatches) =
      settleTaggedMutation true false false observedPresent (contentMatches && operationMatches) false := by
  cases observedPresent <;> cases contentMatches <;> cases operationMatches <;> decide

end Upload

namespace Fork

open Logkeeper.MutationSettlement
open RTDB.Reclaim.Provider.Upload

structure Handle where
  providerNamespace : Nat
  qualifiedKey : Nat
  domain : Nat
  child : Nat
  attempt : Nat
  operation : Nat
  generation : Nat -- opaque native allocation in the namespace, independent of row and timer revisions
  key : Nat
  digest : Nat
  size : Nat
deriving DecidableEq

inductive Phase
  | writing (deadline : Nat)
  | draining
  | closed
  | finished
deriving DecidableEq

def expire (lower : Nat) : Phase → Phase
  | .writing deadline => if deadline < lower then .draining else .writing deadline
  | phase => phase

def authority : Phase → Option CancelAuthority
  | .writing _ | .finished => none
  | .draining => some .draining
  | .closed => some .logicallyClosed

theorem strict_expiry (deadline lower : Nat) :
    authority (expire lower (.writing deadline)) = some .draining ↔ deadline < lower := by
  by_cases past : deadline < lower <;> simp [expire, past, authority]

-- The cursor reservation retains every attached handle before starting I/O.
def reserve (phase : Phase) (owed : List Handle) : Option Phase :=
  match authority phase with
  | none => none
  | some a =>
    match settleCancelObligation a .pending with
    | .logicallyClosedPhysicalOwed => some (if owed.isEmpty then .finished else .closed)
    | _ => none

theorem reserve_requires_fence (phase next : Phase) (owed : List Handle)
    (won : reserve phase owed = some next) :
    (phase = .draining ∨ phase = .closed) ∧ next = (if owed.isEmpty then .finished else .closed) := by
  cases phase with
  | writing _ | finished => simp [reserve, authority] at won
  | draining => exact ⟨Or.inl rfl, (Option.some.inj won).symm⟩
  | closed => exact ⟨Or.inr rfl, (Option.some.inj won).symm⟩

def pay (owed : List Handle) (receipt : Handle) (result : CancelSettlement) : List Handle :=
  match settleCancelObligation .logicallyClosed result with
  | .physicallyDischarged .committed | .physicallyDischarged .abandoned
  | .physicallyDischarged .conflict | .physicallyDischarged .convergedOther => owed.filter (fun h => decide (h ≠ receipt))
  | _ => owed

theorem foreign_receipt_preserves_debt (owed : List Handle) (h other : Handle)
    (different : h ≠ other) (result : CancelSettlement) :
    h ∈ pay owed other result ↔ h ∈ owed := by
  cases result <;> simp [pay, settleCancelObligation, different]

theorem equal_bytes_need_operation (owed : List Handle) (h : Handle) (op : Nat)
    (other : op ≠ h.operation) :
    pay owed h (settleCancelledUpload false true true (decide (op = h.operation))) = owed := by
  rw [decide_eq_false other]
  rfl

theorem delayed_commit_pays_only_its_handle (owed : List Handle) (h : Handle) :
    h ∉ pay owed h (settleCancelledUpload false true true true) := by
  change h ∉ owed.filter (fun x => decide (x ≠ h))
  simp

/-- Project every actual drain payment onto its exact handle. The register
retains a handle iff no matching payment in the entire suffix is terminal. -/
theorem payment_continuity (h : Handle) (owed : List Handle) (held : h ∈ owed)
    (events : List (Handle × CancelSettlement)) :
    h ∈ events.foldl (fun debt e => pay debt e.1 e.2) owed ↔
      Transfer.owed h (events.map fun e => (e.1, cancelPhysicallySettled e.2)) := by
  have general (debt : List Handle) (xs : List (Handle × CancelSettlement)) :
      h ∈ xs.foldl (fun d e => pay d e.1 e.2) debt ↔
        h ∈ debt ∧ Transfer.owed h (xs.map fun e => (e.1, cancelPhysicallySettled e.2)) := by
    induction xs generalizing debt with
    | nil => simp [Transfer.owed]
    | cons e xs ih =>
      rw [List.foldl_cons, ih]
      rcases e with ⟨k, result⟩
      cases result <;> simp [pay, settleCancelObligation, Transfer.owed, not_or,
        cancelPhysicallySettled, and_assoc]
  simpa [held] using general owed events

-- The register owns a token before it owns any right to transfer.
inductive Slot
  | unarmed
  | allocated (h : Handle)
  | attached (h : Handle)
deriving DecidableEq

def authorize (phase : Phase) (slot : Slot) (request : Handle) : Option Slot :=
  match phase, slot with
  | .writing _, .allocated h => if h = request then some (.attached request) else none
  | _, _ => none

/-- Lost attachment reply on a replaceable, deletable register. Two
contenders can compute the same next slot. Only the matching write wins. -/
theorem attachment_owner (h : Handle) (deadline mine winner : Nat) :
    authorize (.writing deadline) (.allocated h) h = some (.attached h) ∧
    (settleTaggedMutation false true true true (decide (winner = mine)) false = .landed ↔
      Transfer.eligible (some winner) mine [] false) ∧
    authorize (.writing deadline) (.attached h) h = none := by
  by_cases same : winner = mine <;> simp [same, authorize, settleTaggedMutation, Transfer.eligible, MutationSends.foldPrior,
    MutationSends.init]

theorem rival_attachment :
    settleTaggedMutation false true true true (decide (7 = 8)) false = .superseded ∧
    settleTaggedMutation false true true true true false = .landed := by decide

theorem authorization_requires_custody (phase : Phase) (slot : Slot) (h : Handle) :
    authorize phase slot h = some (.attached h) ↔
      (∃ deadline, phase = .writing deadline) ∧ slot = .allocated h := by
  cases phase <;> cases slot <;> simp [authorize] <;> split <;> simp_all

-- The closed register supplies the slot. The adapter supplies the scoped observation.
def discharge (slot : Slot) (receipt : Handle) (cancel : ForkCancellation)
    (present content operation : Bool) : Bool :=
  match slot with
  | .unarmed => false
  | .allocated h => decide (h = receipt) && cancel.releasesAllocation
  | .attached h =>
    decide (h = receipt) && cancelPhysicallySettled
      (settleCancelledUpload cancel.fencesTransfer present content operation)

theorem release_is_not_a_fence (h : Handle) (present content : Bool) :
    discharge (.allocated h) h .allocationReleased present content false = true ∧
    discharge (.attached h) h .allocationReleased present content false = false ∧
    discharge (.attached h) h .fenced false false false = true := by
  cases present <;> cases content <;>
    simp [discharge, ForkCancellation.fencesTransfer, ForkCancellation.releasesAllocation,
      settleCancelledUpload, settleStagedUpload, cancelPhysicallySettled]

theorem stale_cleanup_cannot_pay (h other : Handle) (different : h ≠ other)
    (c : ForkCancellation) (p d op : Bool) :
    discharge (.allocated h) other c p d op = false ∧
    discharge (.attached h) other c p d op = false := by
  simp [discharge, different]

theorem attached_discharge_is_exact (h : Handle) (c : ForkCancellation) (p d op : Bool) :
    discharge (.attached h) h c p d op = true ↔
      c = .fenced ∨ (p = true ∧ d = true ∧ op = true) := by
  simpa [discharge] using authorized_discharge c p d op

theorem fenced_conflict_only_pays_debt (owed : List Handle) (h : Handle) :
    h ∉ pay owed h (settleCancelledUpload true true false false) := by
  change h ∉ owed.filter (fun x => decide (x ≠ h))
  simp

-- Ordered ids greater than the cursor followed by those at or below it.
-- A pending or interrupted turn rotates its head to the end of the next cycle.
def turn : List Handle → List Handle
  | [] => []
  | h :: rest => rest ++ [h]

def turns : Nat → List Handle → List Handle
  | 0, queue => queue
  | n + 1, queue => turns n (turn queue)

theorem failed_prefix_cannot_starve (before after : List Handle) (target : Handle) :
    (turns before.length (before ++ target :: after)).head? = some target := by
  induction before generalizing after with
  | nil => rfl
  | cons h rest ih =>
    simp only [List.length_cons, List.cons_append, turns, turn, List.append_assoc]
    exact ih (after ++ [h])

-- Cursor order is the strictly greater suffix followed by the wrapped prefix.
-- A completed turn deletes the head. Every interruption retains it behind the suffix.
def visits (paid : Nat → Bool) : Nat → List Handle → List Handle
  | 0, queue => queue
  | _n + 1, [] => []
  | n + 1, h :: rest => visits paid n (if paid n then rest else rest ++ [h])

theorem mixed_revisits (paid : Nat → Bool) (before after : List Handle) (target : Handle) :
    (visits paid before.length (before ++ target :: after)).head? = some target := by
  induction before generalizing after with
  | nil => rfl
  | cons h rest ih =>
    simp only [List.length_cons, List.cons_append, visits]
    split
    · exact ih after
    · rw [List.append_assoc]
      exact ih (after ++ [h])

theorem indefinite_pending (h : Handle) (n : Nat) :
    visits (fun _ => false) n [h] = [h] := by
  induction n with
  | zero => rfl
  | succ n ih => exact ih

-- A successful Writing.finish hands the staged result to its own adoption path.
def canFinish (phase : Phase) (owed : List Handle) : Bool :=
  match phase with
  | .writing _ => owed.isEmpty
  | _ => false

theorem retry_after_closure_cannot_publish (phase next : Phase) (owed : List Handle)
    (won : reserve phase owed = some next) (h : Handle) (result : CancelSettlement) :
    canFinish next (pay owed h result) = false := by
  rw [(reserve_requires_fence phase next owed won).2]
  split <;> rfl

def acceptTransfer (phase : Phase) (owed : List Handle) (receipt : Handle) : Bool :=
  match phase with
  | .writing _ => decide (receipt ∈ owed)
  | .draining | .closed | .finished => false

theorem sibling_cannot_consume_receipt (deadline : Nat) (owed : List Handle) (receipt : Handle)
    (absent : receipt ∉ owed) :
    acceptTransfer (.writing deadline) owed receipt = false ∧
    acceptTransfer (.writing deadline) (receipt :: owed) receipt = true ∧
    acceptTransfer .closed (receipt :: owed) receipt = false := by
  simp [acceptTransfer, absent]

/-- A closed attempt's key order is fixed. Late resolutions can remove keys
but cannot insert a new one. The cursor may itself have disappeared. -/
def nextId (ids : List Nat) (cursor : Option Nat) : Option Nat :=
  match cursor with
  | none => ids.head?
  | some last =>
    match ids.find? (fun id => decide (last < id)) with
    | some id => some id
    | none => ids.head?

theorem next_after_removed (last first : Nat) (low high : List Nat)
    (passed : ∀ i ∈ low, i ≤ last) (ahead : last < first) :
    nextId (low ++ first :: high) (some last) = some first := by
  have found : (low ++ first :: high).find? (fun id => decide (last < id)) = some first := by
    induction low with
    | nil => simp [ahead]
    | cons i rest ih =>
      have old := passed i (by simp)
      have tail := ih (fun j hj => passed j (by simp [hj]))
      simp [Nat.not_lt.mpr old, tail]
  simp only [nextId, found]

theorem wrap_after_last (last first : Nat) (rest : List Nat)
    (passed : ∀ i ∈ first :: rest, i ≤ last) :
    nextId (first :: rest) (some last) = some first := by
  have missed : ∀ xs : List Nat, (∀ i ∈ xs, i ≤ last) →
      xs.find? (fun id => decide (last < id)) = none := by
    intro xs
    induction xs with
    | nil => intro _; rfl
    | cons i xs ih =>
      intro prior
      simp [List.find?, Nat.not_lt.mpr (prior i (by simp)), ih (fun j hj => prior j (by simp [hj]))]
  simp only [nextId, missed _ passed, List.head?_cons]

/-- A visit can lose an exact result before its payment CAS. A concurrent
lookup supplies ownership only. Other conclusions use a post-fence read. -/
inductive Visit
  | reserved
  | dispatched
  | interruptedAfterReply
  | allocation (cancel : ForkCancellation)
  | concurrent (creator : Handle)
  | readBack (cancel : ForkCancellation) (present content : Bool)

def paidAt (h : Handle) (slot : Slot) : Visit → Bool
  | .reserved | .dispatched | .interruptedAfterReply => false
  | .allocation c => match slot with
    | .allocated _ => discharge slot h c false false false
    | _ => false
  | .concurrent creator => match slot with
    | .attached _ => discharge slot h .unconfirmed true true (decide (creator = h))
    | _ => false
  | .readBack c p d => match slot with
    | .attached _ => discharge slot h c p d false
    | _ => false

theorem concurrent_exact (h creator : Handle) :
    paidAt h (.attached h) (.concurrent creator) = true ↔ creator = h := by
  simp [paidAt, attached_discharge_is_exact]

theorem empty_custody (h : Handle) (c : ForkCancellation) :
    paidAt h (.allocated h) (.allocation c) = true ↔ c ≠ .unconfirmed := by
  simp [paidAt, discharge, ForkCancellation.releasesAllocation]

/-- The actual outcome of the exact conditional replacement. An unknown
reply can correspond to either history. No client infers which from timeout. -/
inductive Payment
  | interrupted
  | refused
  | applied
  | appliedReplyLost
deriving DecidableEq

def Payment.landed : Payment → Bool
  | .applied | .appliedReplyLost => true
  | .interrupted | .refused => false

/-- The attempt key is fixed by the caller. The reservation and receipt
carry complete slots. Resolve compares again on every CAS base. -/
structure Resolution where
  receipt : Slot
  observation : Visit
  current : Option Slot
  payment : Payment

def removes (h : Handle) (reserved : Slot) (r : Resolution) : Bool :=
  decide (r.receipt = reserved) && paidAt h reserved r.observation &&
    decide (r.current = some reserved) && r.payment.landed

theorem resolve_turn (h : Handle) (reserved : Slot) (r : Resolution) :
    removes h reserved r = true ↔ r.receipt = reserved ∧
      paidAt h reserved r.observation = true ∧ r.current = some reserved ∧
      r.payment.landed = true := by
  simp [removes, and_assoc]

theorem exact_removal (h creator : Handle) (receipt : Slot) (current : Option Slot)
    (payment : Payment) :
    removes h (.attached h) ⟨receipt, .concurrent creator, current, payment⟩ = true ↔
      receipt = .attached h ∧ creator = h ∧ current = some (.attached h) ∧
      payment.landed = true := by
  simp [resolve_turn, concurrent_exact]

-- ForkReply opens at the provider boundary. The register supplies domain,
-- child and attempt separately. A cancel has no content request, including
-- when a later read is needed to classify its fence.
def Handle.native (h : Handle) :=
  (h.providerNamespace, h.qualifiedKey, h.operation, h.generation)

def openReply (reserved returned : Handle) (answer : Visit) : Visit :=
  let same := reserved.native = returned.native
  match answer with
  | .concurrent _ =>
    if same ∧ reserved.digest = returned.digest ∧ reserved.size = returned.size
    then answer else .interruptedAfterReply
  | .allocation _ | .readBack _ _ _ =>
    if same then answer else .interruptedAfterReply
  | .reserved | .dispatched | .interruptedAfterReply => answer

theorem foreign_native_unpaid (h other : Handle) (slot receipt : Slot)
    (answer : Visit) (base : Option Slot) (result : Payment)
    (foreign : h.operation ≠ other.operation ∨ h.generation ≠ other.generation ∨
      h.providerNamespace ≠ other.providerNamespace ∨ h.qualifiedKey ≠ other.qualifiedKey) :
    removes h slot ⟨receipt, openReply h other answer, base, result⟩ = false := by
  have mismatch : h.native ≠ other.native := by
    intro eq
    simp only [Handle.native, Prod.mk.injEq] at eq
    rcases foreign with op | gen | ns | key
    · exact op eq.2.2.1
    · exact gen eq.2.2.2
    · exact ns eq.1
    · exact key eq.2.1
  cases answer <;> simp [removes, openReply, mismatch, paidAt]

theorem completion_needs_request (h other creator : Handle) (base : Option Slot) (result : Payment) :
    removes h (.attached h)
      ⟨.attached h, openReply h other (.concurrent creator), base, result⟩ = true ↔
      h.native = other.native ∧ h.digest = other.digest ∧ h.size = other.size ∧
      creator = h ∧ base = some (.attached h) ∧ result.landed = true := by
  by_cases same : h.native = other.native ∧ h.digest = other.digest ∧ h.size = other.size
  · simp [openReply, same.1, same.2.1, same.2.2, exact_removal]
  · have no : openReply h other (.concurrent creator) = .interruptedAfterReply := by
      simp [openReply, same]
    constructor
    · intro yes
      simp [no, removes, paidAt] at yes
    · intro yes
      exact False.elim (same ⟨yes.1, yes.2.1, yes.2.2.1⟩)

-- A negative lookup overlapping cancellation never produces readBack.
-- A fresh, completed observation after the exact fence may establish any
-- content result. Positive ownership alone uses concurrent instead.
theorem readback_payment (h : Handle) (c : ForkCancellation) (p d : Bool)
    (receipt : Slot) (current : Option Slot) (payment : Payment) :
    removes h (.attached h) ⟨receipt, .readBack c p d, current, payment⟩ = true ↔
      receipt = .attached h ∧ c = .fenced ∧ current = some (.attached h) ∧
      payment.landed = true := by
  simp [resolve_turn, paidAt, attached_discharge_is_exact]

-- Order starts just after the durable cursor. Before reservation there is no
-- turn. After reservation even an interrupted turn moves the head to the back.
def settleTurn (slot : Handle → Slot) (v : Resolution) : List Handle → List Handle
  | [] => []
  | h :: rest => if removes h (slot h) v then rest else rest ++ [h]

theorem sibling_survives (slot : Handle → Slot) (h other : Handle)
    (different : other ≠ h) (rest : List Handle) (v : Resolution) :
    other ∈ settleTurn slot v (h :: rest) ↔ other ∈ rest := by
  simp only [settleTurn]
  split <;> simp [different]

theorem foreign_or_stale (slot : Handle → Slot) (h : Handle) (rest : List Handle)
    (r : Resolution) (bad : r.receipt ≠ slot h ∨ r.current ≠ some (slot h) ∨
      r.payment.landed = false) :
    settleTurn slot r (h :: rest) = rest ++ [h] := by
  have keep : ¬ removes h (slot h) r = true := by
    intro yes
    obtain ⟨same, _, current, applied⟩ := (resolve_turn h (slot h) r).mp yes
    rcases bad with foreign | stale | interrupted
    · exact foreign same
    · exact stale current
    · simp [applied] at interrupted
  simp [settleTurn, keep]

def owned (h : Handle) (payment : Payment) : Resolution :=
  ⟨.attached h, .concurrent h, some (.attached h), payment⟩

/-- Two operations can name exactly the same bytes. Reserve A, lose its
continuation, visit B observing A, then pay A while losing the CAS reply.
B survives even a replay of A's genuine receipt or an allocation release. -/
theorem restart_payment (a : Handle) (id : Nat) (different : id ≠ a.operation) :
    let b := { a with operation := id }
    let slots := Slot.attached
    let dropped := settleTurn slots (owned a .interrupted) [a,b]
    let rotated := settleTurn slots ⟨.attached b, .concurrent a, some (.attached b), .applied⟩ dropped
    let restarted := settleTurn slots (owned a .appliedReplyLost) rotated
    dropped = [b,a] ∧ rotated = [a,b] ∧ restarted = [b] ∧
      settleTurn slots (owned a .applied) restarted = [b] ∧
      settleTurn slots ⟨.attached b, .readBack .allocationReleased true true,
        some (.attached b), .applied⟩ restarted = [b] ∧
      settleTurn slots ⟨.attached b, .readBack .fenced true true,
        some (.attached b), .appliedReplyLost⟩ restarted = [] := by
  intro b slots dropped rotated restarted
  have distinct : a ≠ b := fun eq => different (congrArg Handle.operation eq.symm)
  simp [restarted, rotated, dropped, slots, settleTurn, owned, exact_removal,
    readback_payment, distinct, Payment.landed]

def runVisits (slot : Handle → Slot) : List Resolution → List Handle → List Handle
  | [], q => q
  | v :: vs, q => runVisits slot vs (settleTurn slot v q)

theorem one_cycle (slot : Handle → Slot) (before after : List Handle) (h : Handle) (vs : List Resolution)
    (size : vs.length = before.length)
    (bounded : (before ++ h :: after).length ≤ 64) :
    ∃ tail, runVisits slot vs (before ++ h :: after) = h :: tail ∧
      tail.length ≤ before.length + after.length ∧ vs.length < 64 := by
  induction before generalizing vs after with
  | nil =>
    cases vs with
    | nil => exact ⟨after, rfl, by simp, by decide⟩
    | cons => simp at size
  | cons x xs ih =>
    cases vs with
    | nil => simp at size
    | cons v vs =>
      simp only [List.length_cons, Nat.succ.injEq] at size
      simp only [List.length_append, List.length_cons] at bounded
      simp only [List.cons_append, runVisits, settleTurn]
      split
      · obtain ⟨tail, path, len, _⟩ := ih (after := after) (vs := vs) size (by simp <;> omega)
        exact ⟨tail, path, by simp <;> omega, by simp <;> omega⟩
      · rw [List.append_assoc]
        obtain ⟨tail, path, len, _⟩ := ih (after := after ++ [x]) (vs := vs) size (by simp <;> omega)
        simp only [List.length_append, List.length_cons, List.length_nil] at len
        exact ⟨tail, path, by simp <;> omega, by simp <;> omega⟩

theorem productive_cycle (slot : Handle → Slot) (before after : List Handle) (h : Handle)
    (vs : List Resolution) (size : vs.length = before.length)
    (bounded : (before ++ h :: after).length ≤ 64)
    (attached : slot h = .attached h) (payment : Payment) (won : payment.landed = true) :
    ∃ tail, runVisits slot vs (before ++ h :: after) = h :: tail ∧
      settleTurn slot (owned h payment) (h :: tail) = tail ∧
      tail.length < (before ++ h :: after).length ∧ vs.length < 64 := by
  obtain ⟨tail, path, len, limit⟩ := one_cycle slot before after h vs size bounded
  refine ⟨tail, path, ?_, ?_, limit⟩
  · simp [settleTurn, attached, owned, resolve_turn, concurrent_exact, won]
  · simp only [List.length_append, List.length_cons]
    omega

/-- Useful service is a joint condition on a reached turn. The provider
replies for the reserved slot with release of an unsent allocation, a verified
creator, or an exact fence with fresh read-back. The register is responsive
and the conditional replacement wins, whether or not its reply returns. -/
inductive Service (h : Handle) : Slot → Resolution → Prop where
  | allocated (c : ForkCancellation) (released : c ≠ .unconfirmed) (p : Payment)
      (won : p.landed = true) :
      Service h (.allocated h) ⟨.allocated h, .allocation c, some (.allocated h), p⟩
  | completed (p : Payment) (won : p.landed = true) :
      Service h (.attached h) (owned h p)
  | fenced (present content : Bool) (p : Payment) (won : p.landed = true) :
      Service h (.attached h)
        ⟨.attached h, .readBack .fenced present content, some (.attached h), p⟩

theorem Service.pays {h : Handle} {s : Slot} {r : Resolution} (served : Service h s r) :
    removes h s r = true := by
  cases served with
  | allocated c released p won => simp [resolve_turn, empty_custody, released, won]
  | completed p won => simp [owned, resolve_turn, concurrent_exact, won]
  | fenced present content p won => simp [readback_payment, won]

/-- Count actual durable reservations, excluding scheduler delays. Arbitrary
interruptions are allowed. A service opportunity must coincide with the head
being dispatched. A permanently inaccessible last handle violates this premise. -/
theorem finite_drain (slot : Handle → Slot) (queue : Nat → List Handle)
    (visit : Nat → Resolution)
    (step : ∀ i, queue (i+1) = settleTurn slot (visit i) (queue i))
    (useful : ∀ start, (∀ i ≥ start, queue i ≠ []) →
      ∃ i ≥ start, ∃ h rest, queue i = h :: rest ∧ Service h (slot h) (visit i)) :
    ∃ i, queue i = [] := by
  have smaller (i : Nat) : (queue (i+1)).length ≤ (queue i).length := by
    rw [step]
    cases queue i with
    | nil => exact Nat.le_refl _
    | cons h rest =>
      simp only [settleTurn]
      split <;> simp
  have bounded (start i : Nat) (later : start ≤ i) :
      (queue i).length ≤ (queue start).length := by
    induction later with
    | refl => exact Nat.le_refl _
    | step _ ih => exact Nat.le_trans (smaller _) ih
  apply Classical.byContradiction
  intro never
  have drops (n : Nat) : ∃ i, (queue i).length + n ≤ (queue 0).length := by
    induction n with
    | zero => exact ⟨0, by simp⟩
    | succ n ih =>
      obtain ⟨start, bound⟩ := ih
      obtain ⟨i, later, h, rest, head, service⟩ :=
        useful start (fun i _ empty => never ⟨i, empty⟩)
      have le := bounded start i later
      rw [head, List.length_cons] at le
      refine ⟨i+1, ?_⟩
      rw [step, head, settleTurn, ite_eq_left service.pays]
      omega
  obtain ⟨i, impossible⟩ := drops ((queue 0).length + 1)
  omega

theorem indefinite_sibling (h other : Handle) (different : other ≠ h) (n : Nat) :
    runVisits Slot.attached (List.replicate n
      ⟨.attached h, .concurrent other, some (.attached h), .applied⟩) [h] = [h] ∧
    runVisits Slot.attached (List.replicate n
      ⟨.attached h, .readBack .allocationReleased true true, some (.attached h), .applied⟩) [h] = [h] ∧
    runVisits Slot.attached (List.replicate n (owned h .interrupted)) [h] = [h] := by
  induction n with
  | zero => exact ⟨rfl, rfl, rfl⟩
  | succ n ih =>
    simpa [List.replicate_succ, runVisits, settleTurn, owned, exact_removal,
      readback_payment, different, Payment.landed] using ih

/-- The disposal driver observes a complete staging scan for this child.
One closed attempt contributes its actual remaining queue. Other attempts
can independently hold the barrier. A failed scan produces no Evidence. -/
def stagingEvidence (e : Kernel.Evidence) (otherWriters : Bool) (remaining : List Handle) :
    Kernel.Evidence :=
  { e with hasForkStagingWriters := otherWriters || !remaining.isEmpty }

/-- Between this turn and the scan there are no intervening resolutions.
Gone needs the last handle's exact payment, even with no roots left. A
Retire plan or completion of a logical discard need not clear this barrier. -/
theorem gone_after_turn (e : Kernel.Evidence) (otherWriters : Bool) (slot : Handle → Slot)
    (h : Handle) (rest : List Handle) (r : Resolution) (db : Kernel.Db)
    (gone : Kernel.verdict (stagingEvidence e otherWriters (settleTurn slot r (h :: rest))) =
      .gone db) :
    otherWriters = false ∧ rest = [] ∧ r.receipt = slot h ∧
      paidAt h (slot h) r.observation = true ∧ r.current = some (slot h) ∧
      r.payment.landed = true := by
  obtain ⟨_, _, _, _, noWriters, _⟩ := Kernel.gone_only_with_certified_or_excused_evidence gone
  by_cases paid : removes h (slot h) r = true
  · refine ⟨?_, ?_, (resolve_turn h (slot h) r).mp paid⟩
    · cases otherWriters with
      | false => rfl
      | true => simp [stagingEvidence] at noWriters
    · cases rest with
      | nil => rfl
      | cons => simp [stagingEvidence, settleTurn, paid] at noWriters
  · cases rest <;> simp [stagingEvidence, settleTurn, paid] at noWriters

/-- A fresh empty observation after any number of visits accounts for every
original handle. A receipt must occur at that handle's turn, even when
the reservation advanced durably and the caller lost the payment reply. -/
theorem empty_after_visits (slot : Handle → Slot) (vs : List Resolution)
    (q : List Handle) (h : Handle) (live : h ∈ q) (empty : runVisits slot vs q = []) :
    ∃ before r after tail, vs = before ++ r :: after ∧
      runVisits slot before q = h :: tail ∧ r.receipt = slot h ∧
      paidAt h (slot h) r.observation = true ∧ r.current = some (slot h) ∧
      r.payment.landed = true := by
  induction vs generalizing q with
  | nil => simp [runVisits] at empty; simp [empty] at live
  | cons v vs ih =>
    cases q with
    | nil => simp at live
    | cons x xs =>
      by_cases paid : x = h ∧ removes x (slot x) v = true
      · obtain ⟨rfl, won⟩ := paid
        exact ⟨[], v, vs, xs, rfl, rfl, (resolve_turn _ _ _).mp won⟩
      have remains : h ∈ settleTurn slot v (x :: xs) := by
        simp only [settleTurn]
        split
        · rename_i won
          exact (List.mem_cons.mp live).resolve_left (fun eq => paid ⟨eq.symm, won⟩)
        · simp only [List.mem_append, List.mem_singleton]
          exact Or.symm (List.mem_cons.mp live)
      obtain ⟨before, r, after, tail, path, head, evidence⟩ := ih _ remains empty
      exact ⟨v :: before, r, after, tail, by simp only [path, List.cons_append], head, evidence⟩

theorem gone_accounts_for_every_visit (e : Kernel.Evidence) (others : Bool)
    (slot : Handle → Slot) (vs : List Resolution) (q : List Handle) (db : Kernel.Db)
    (gone : Kernel.verdict (stagingEvidence e others (runVisits slot vs q)) = .gone db) :
    others = false ∧ ∀ h ∈ q, ∃ r ∈ vs, removes h (slot h) r = true := by
  obtain ⟨_, _, _, _, clear, _⟩ := Kernel.gone_only_with_certified_or_excused_evidence gone
  have closed : others = false ∧ runVisits slot vs q = [] := by
    cases others <;> cases eq : runVisits slot vs q <;> simp [stagingEvidence, eq] at clear ⊢
  refine ⟨closed.1, ?_⟩
  intro h live
  obtain ⟨before, r, after, _, path, _, evidence⟩ := empty_after_visits slot vs q h live closed.2
  exact ⟨r, by simp [path], (resolve_turn _ _ _).mpr evidence⟩

/-- Hold all unrelated disposal observations fixed. A paid head with a
sibling, or an interrupted final payment, still blocks destruction. -/
theorem disposal_restart :
    let e := { Kernel.Controls.heldDrop ⟨none, none⟩ with tombstone := true }
    let h : Handle := ⟨1,2,3,1,4,5,6,7,8,9⟩
    let sibling := { h with operation := 10, generation := 11 }
    let payment := owned h .appliedReplyLost
    let observe := fun q => Kernel.verdict (stagingEvidence e false q)
    observe (settleTurn Slot.attached payment [h,sibling]) = .await .forkStagingActive ∧
      observe (settleTurn Slot.attached (owned h .interrupted) [h]) = .await .forkStagingActive ∧
      observe (settleTurn Slot.attached payment [h]) = .gone 1 := by
  decide

/-! The terminal read spans register versions. Times below are positions in
the storage history, not host timestamps. The first three positions mark
publication of final retirement, tombstone and permanent DisposalReady.
Even if the predecessor is removed immediately on each handoff, a preparer
which passes all three fresh reads announced Writing before retirement. -/
structure Fence where
  retirement : Nat
  tombstone : Nat
  ready : Nat

def passes (f : Fence) (writing first second third : Nat) : Prop :=
  writing ≤ first ∧ first ≤ second ∧ second ≤ third ∧
  ¬ (f.retirement ≤ first ∧ first < f.tombstone) ∧
  ¬ (f.tombstone ≤ second ∧ second < f.ready) ∧ third < f.ready

theorem announced_before_retirement {f : Fence} {writing first second third : Nat}
    (ok : passes f writing first second third) : writing < f.retirement := by
  unfold passes at ok
  omega

/-! The disposal of a database closes its claims and lists them after that. A declared loss closes them only for the decision about
its legal holds, or right before the last sweep where nothing is left. The lists that it reads before can miss a claim, and
`listed` is the one that the last sweep reads. A writer writes its claim and reads afterwards
whether claims are closed. Times are positions in the storage history: the store is linearizable, so a read finds the mark
exactly when the mark was written before it, and a list has every claim written before it. The mark is never deleted. -/
structure Closing where
  closed : Nat
  listed : Nat
  order : closed ≤ listed

/-- The claim written at `claimed` got its ticket from a read at `asked`, which found no mark. -/
def Closing.admits (c : Closing) (claimed asked : Nat) : Prop := claimed ≤ asked ∧ asked < c.closed

/-- So no upload with a ticket is missed, however long its writer stands still before the bytes arrive. -/
theorem an_admitted_claim_is_in_every_later_list {c : Closing} {claimed asked : Nat}
    (ok : c.admits claimed asked) : claimed < c.listed := by
  obtain ⟨before, unmarked⟩ := ok
  have order := c.order
  omega

theorem a_claim_after_the_mark_is_refused {c : Closing} {claimed asked : Nat}
    (late : c.closed ≤ claimed) : ¬ c.admits claimed asked := by
  rintro ⟨before, unmarked⟩
  omega

/-- A loss that closes its claims no earlier than the decision refuses no writer before it. Such a writer can hold the only
copy of a commit that was acknowledged. -/
theorem a_writer_before_the_decision_is_admitted {c : Closing} {decided claimed asked : Nat}
    (late : decided ≤ c.closed) (before : claimed ≤ asked) (undecided : asked < decided) : c.admits claimed asked := by
  exact ⟨before, Nat.lt_of_lt_of_le undecided late⟩

/-- A loss that closes them when it is released refuses a writer although nobody has decided. -/
theorem closing_at_the_release_refuses_one_before_the_decision :
    ∃ (c : Closing) (decided claimed asked : Nat), claimed ≤ asked ∧ asked < decided ∧ ¬ c.admits claimed asked :=
  ⟨⟨1, 1, Nat.le_refl 1⟩, 4, 2, 3, by decide, by decide, a_claim_after_the_mark_is_refused (by decide)⟩

/-- A writer that asks first and claims afterwards can be missed. -/
theorem asking_before_the_claim_misses_one :
    ∃ (c : Closing) (asked claimed : Nat), asked < c.closed ∧ asked ≤ claimed ∧ ¬ claimed < c.listed :=
  ⟨⟨1, 1, Nat.le_refl 1⟩, 0, 2, by decide, by decide, by decide⟩

/-- A disposal that lists first and closes afterwards can miss one too. -/
theorem listing_before_the_mark_misses_one :
    ∃ closed listed claimed asked : Nat, claimed ≤ asked ∧ asked < closed ∧ listed ≤ closed ∧ ¬ claimed < listed :=
  ⟨3, 0, 1, 2, by decide, by decide, by decide, by decide⟩

/-! The same order for everything that stores for a database. The kinds are those of `WriterKind` in Rust, and each is ended by one
of two marks. A kind announces a write by a claim, by a custody record, or by the admission of the name itself, which the
disposal lists too. Each mark has its own list after it. -/
inductive EndMark
  | writers | erases

inductive StorerKind
  | epoch | logTail | rewrite | stagedPayload | root | eraseJob | eraseLedger | eraseProgress

def StorerKind.endedBy : StorerKind → EndMark
  | .epoch | .logTail | .rewrite | .stagedPayload | .root => .writers
  | .eraseJob | .eraseLedger | .eraseProgress => .erases

structure StoredWrite where
  kind : StorerKind
  announced : Nat
  asked : Nat
  stored : Nat

/-- A write is sent only after its writer announced it and found no mark. -/
def sends (marks : EndMark → Closing) (w : StoredWrite) : Prop :=
  (marks w.kind.endedBy).admits w.announced w.asked ∧ w.asked < w.stored

/-- However long the writer stands still between any two steps, the disposal knows of what it stores. -/
theorem whatever_is_stored_was_listed {marks : EndMark → Closing} {w : StoredWrite}
    (sent : sends marks w) : w.announced < (marks w.kind.endedBy).listed :=
  an_admitted_claim_is_in_every_later_list sent.1

theorem a_write_that_the_list_misses_is_never_sent {marks : EndMark → Closing} {w : StoredWrite}
    (missed : (marks w.kind.endedBy).listed ≤ w.announced) : ¬ sends marks w := fun sent =>
  Nat.lt_irrefl _ (Nat.lt_of_lt_of_le (whatever_is_stored_was_listed sent) missed)

/-- The state persisted for a lost database. An empty observation can precede a late claim. -/
inductive LossRecord
  | waiting | nothingLeft | decided
deriving DecidableEq

/-- What the custodian still owes. Only a custodian decision grants release. -/
inductive CustodyAnswer
  | pending | sealedEmpty | decided
deriving DecidableEq

/-- `CollectionRecords::custody_question` reads permanent disposal evidence and both
    admission marks for the lost database, then the record. The receipt must cover the
    durable log position, even when the version known to the custodian differs. -/
def custodyQuestion (covered writers erases : Bool) : LossRecord → CustodyAnswer
  | .waiting => .pending
  | .nothingLeft => if covered && writers && erases then .sealedEmpty else .pending
  | .decided => .decided

theorem custody_decided_iff (covered writers erases : Bool) (record : LossRecord) :
    custodyQuestion covered writers erases record = .decided ↔ record = .decided := by
  cases record <;> cases covered <;> cases writers <;> cases erases <;> decide

theorem pending_until_sealed (covered writers erases : Bool) :
    custodyQuestion covered writers erases .nothingLeft = .pending ↔
      covered = false ∨ writers = false ∨ erases = false := by
  cases covered <;> cases writers <;> cases erases <;> decide

/-- The receipt's obligation is limited to the announcements its final lists saw.
    `needs` means that the object could still require a custodian decision. A late
    physical write can exist. The claim preceding it has already been accounted for. -/
def SettlementCovers (marks : EndMark → Closing) (needs : StoredWrite → Prop) : Prop :=
  ∀ w, w.announced < (marks w.kind.endedBy).listed → ¬ needs w

theorem sealed_empty_excludes_late_obligations {marks : EndMark → Closing}
    {needs : StoredWrite → Prop} {covered writers erases : Bool} {record : LossRecord}
    (receipt : covered = true → writers = true → erases = true → SettlementCovers marks needs)
    (sealed : custodyQuestion covered writers erases record = .sealedEmpty)
    (w : StoredWrite) (sent : sends marks w) : ¬ needs w := by
  cases record with
  | waiting | decided => simp [custodyQuestion] at sealed
  | nothingLeft =>
    have all : covered = true ∧ writers = true ∧ erases = true := by
      cases covered <;> cases writers <;> cases erases <;> simp [custodyQuestion] at sealed ⊢
    exact receipt all.1 all.2.1 all.2.2 w (whatever_is_stored_was_listed sent)

/-- A scan at 1 missed an admitted upload, even though its bytes only arrive
    after both the mark at 4 and its final listing at 5. -/
theorem an_empty_observation_misses_a_late_writer :
    ∃ (marks : EndMark → Closing) (w : StoredWrite), 1 < w.announced ∧
      sends marks w ∧ (marks w.kind.endedBy).listed < w.stored ∧
      custodyQuestion false true true .nothingLeft = .pending :=
  ⟨fun _ => ⟨4, 5, by decide⟩, ⟨.epoch, 2, 3, 6⟩, by decide,
    ⟨⟨by decide, by decide⟩, by decide⟩, by decide, rfl⟩

/-- The jobs of an ended database go on while a relative can need them: `free` is when none can any more, and their mark is not
written before it. -/
theorem an_erase_that_a_relative_needs_is_not_refused {marks : EndMark → Closing} {w : StoredWrite} {free : Nat}
    (late : free ≤ (marks .erases).closed) (job : w.kind.endedBy = .erases)
    (order : w.announced ≤ w.asked) (needed : w.asked < free) (later : w.asked < w.stored) : sends marks w := by
  refine ⟨?_, later⟩
  rw [job]
  exact a_writer_before_the_decision_is_admitted late order needed

/-! Who writes under the name of a database is a list as well. Its relatives do: the writer of a fork records in the ledger of
each issuer that it follows which punctures its own log shows, and in the progress of an erase the roots that owe it. So the mark
that ends a name has to wait for every relative that can still write there. That is a linked one, and also one that is not linked
and still reads a patch: a fork from before a declared loss, whose issuer is the successor. -/
inductive NameWriter
  | issuer | relative

def StorerKind.writers : StorerKind → List NameWriter
  | .eraseLedger | .eraseProgress => [.issuer, .relative]
  | .epoch | .logTail | .rewrite | .stagedPayload | .root | .eraseJob => [.issuer]

/-- A relative writes only what the erase mark ends, so the mark of the database's own writers refuses none. -/
theorem what_a_relative_writes_ends_with_the_erases {k : StorerKind} (writes : NameWriter.relative ∈ k.writers) :
    k.endedBy = .erases := by
  revert writes
  cases k <;> simp [StorerKind.writers, StorerKind.endedBy]

/-- Until when a relative is linked to the issuer, and until when it, or a fork of it, reads a patch of the issuer. -/
structure Relative where
  linkedUntil : Nat
  readsUntil : Nat

def Relative.follows (r : Relative) (moment : Nat) : Prop := moment < r.linkedUntil ∨ moment < r.readsUntil

/-- The sweep writes the erase mark only when it finds no relative of either kind. -/
def waitsFor (marks : EndMark → Closing) (relatives : List Relative) : Prop :=
  ∀ r ∈ relatives, ¬ r.follows (marks .erases).closed

theorem a_relative_that_writes_under_the_name_is_not_refused {marks : EndMark → Closing} {relatives : List Relative}
    {r : Relative} {w : StoredWrite} (waits : waitsFor marks relatives) (known : r ∈ relatives)
    (writes : NameWriter.relative ∈ w.kind.writers) (order : w.announced ≤ w.asked) (follows : r.follows w.asked)
    (later : w.asked < w.stored) : sends marks w := by
  have ended := waits r known
  have unmarked : w.asked < (marks .erases).closed := by
    unfold Relative.follows at ended follows
    omega
  exact an_erase_that_a_relative_needs_is_not_refused (Nat.le_refl _) (what_a_relative_writes_ends_with_the_erases writes)
    order unmarked later

/-- A mark that waits for the linked relatives alone refuses one that is not linked and still reads a patch. -/
theorem a_mark_that_waits_only_for_the_linked_refuses_a_reader :
    ∃ (marks : EndMark → Closing) (r : Relative) (w : StoredWrite), r.linkedUntil ≤ (marks .erases).closed ∧
      NameWriter.relative ∈ w.kind.writers ∧ w.announced ≤ w.asked ∧ r.follows w.asked ∧ ¬ sends marks w :=
  ⟨fun _ => ⟨1, 1, Nat.le_refl 1⟩, ⟨0, 9⟩, ⟨.eraseLedger, 2, 3, 4⟩, by decide, by simp [StorerKind.writers], by decide,
    Or.inr (by decide),
    fun sent => a_claim_after_the_mark_is_refused (c := ⟨1, 1, Nat.le_refl 1⟩) (claimed := 2) (asked := 3) (by decide) sent.1⟩

/-- A kind that asks for no mark is missed: it announces after the list and stores all the same. -/
theorem a_kind_left_out_is_missed :
    ∃ (c : Closing) (announced stored : Nat), announced < stored ∧ c.closed ≤ announced ∧ ¬ announced < c.listed :=
  ⟨⟨1, 1, Nat.le_refl 1⟩, 2, 3, by decide, by decide, by decide⟩

/-- One mark for both groups, written when the database goes, refuses an erase job that a relative still needs. -/
theorem one_mark_for_all_refuses_a_needed_erase :
    ∃ (c : Closing) (free : Nat) (w : StoredWrite), w.kind.endedBy = .erases ∧ w.announced ≤ w.asked ∧ w.asked < free ∧
      ¬ sends (fun _ => c) w :=
  ⟨⟨1, 1, Nat.le_refl 1⟩, 4, ⟨.eraseJob, 2, 3, 4⟩, rfl, by decide, by decide,
    fun sent => a_claim_after_the_mark_is_refused (c := ⟨1, 1, Nat.le_refl 1⟩) (claimed := 2) (asked := 3) (by decide) sent.1⟩

-- A handle is counted once, at its final authority (allocation only or attached).
-- Its trials are the conditional updates at its operation id on successive bases.
-- Writer completion and due recovery can both appear in this history.
structure Debt where
  handle : Handle
  attached : Bool
  trials : List (Nat × Resolution)

def Debt.slot (d : Debt) : Slot :=
  if d.attached then .attached d.handle else .allocated d.handle

def Debt.paid (d : Debt) (t : Nat) : Bool :=
  d.trials.any fun trial => decide (trial.1 ≤ t) && removes d.handle d.slot trial.2

theorem payment_witness (d : Debt) (t : Nat) :
    d.paid t = true ↔ ∃ trial ∈ d.trials, trial.1 ≤ t ∧
      trial.2.receipt = d.slot ∧ paidAt d.handle d.slot trial.2.observation = true ∧
      trial.2.current = some d.slot ∧ trial.2.payment.landed = true := by
  simp [Debt.paid, List.any_eq_true, resolve_turn]

/-- The selected receipt keeps its own slot. Neither the provider's
answer alone nor an attempted CAS is a terminal payment. A lost reply
to a landed CAS counts at its linearization cut. -/
theorem Debt.transfer (d : Debt) (t : Nat) :
    Transfer.owed d.slot (d.trials.map fun trial =>
      (trial.2.receipt, decide (trial.1 ≤ t ∧
        paidAt d.handle d.slot trial.2.observation = true ∧
        trial.2.current = some d.slot ∧ trial.2.payment.landed = true))) ↔
      d.paid t = false := by
  constructor
  · intro retained
    cases paid : d.paid t with
    | false => rfl
    | true =>
      obtain ⟨trial, mem, time, same, evidence, current, won⟩ := (payment_witness d t).mp paid
      apply False.elim
      apply retained
      refine List.mem_map.mpr ⟨trial, mem, ?_⟩
      simp [same, time, evidence, current, won]
  · intro unpaid found
    obtain ⟨trial, mem, equal⟩ := List.mem_map.mp found
    have same : trial.2.receipt = d.slot := congrArg Prod.fst equal
    have yes : decide (trial.1 ≤ t ∧ paidAt d.handle d.slot trial.2.observation = true ∧
        trial.2.current = some d.slot ∧ trial.2.payment.landed = true) = true :=
      congrArg Prod.snd equal
    obtain ⟨time, payment⟩ := of_decide_eq_true yes
    have paid := (payment_witness d t).mpr ⟨trial, mem, time, same, payment⟩
    rw [unpaid] at paid
    cases paid

-- Trials record the order in which the register actually linearized each
-- attempted replacement. A stale base is refused, regardless of reply order.
theorem Debt.paid_later {d : Debt} {t u : Nat} (later : t ≤ u)
    (paid : d.paid t = true) : d.paid u = true := by
  obtain ⟨trial, found, time, exactSlot⟩ := (payment_witness d t).mp paid
  exact (payment_witness d u).mpr ⟨trial, found, Nat.le_trans time later, exactSlot⟩

theorem Debt.conservation (d : Debt) {t u : Nat} (later : t ≤ u) :
    d.paid u = false ↔ d.paid t = false ∧
      ¬ ∃ trial ∈ d.trials, t < trial.1 ∧ trial.1 ≤ u ∧
        removes d.handle d.slot trial.2 = true := by
  constructor
  · intro unpaid
    constructor
    · cases prior : d.paid t with
      | false => rfl
      | true => rw [Debt.paid_later later prior] at unpaid; contradiction
    · rintro ⟨trial, mem, _, time, yes⟩
      have paid := (payment_witness d u).mpr
        ⟨trial, mem, time, (resolve_turn _ _ _).mp yes⟩
      rw [paid] at unpaid
      contradiction
  · rintro ⟨prior, none⟩
    cases paid : d.paid u with
    | false => rfl
    | true =>
      obtain ⟨trial, mem, time, evidence⟩ := (payment_witness d u).mp paid
      by_cases after : t < trial.1
      · apply False.elim
        apply none
        exact ⟨trial, mem, after, time, (resolve_turn _ _ _).mpr evidence⟩
      · rw [(payment_witness d t).mpr ⟨trial, mem, by omega, evidence⟩] at prior
        contradiction

-- A finite family after all admissions and custody transitions have closed.
-- Count each slot once, even if a changing listing repeats a register.
def remaining (family : List Debt) (t : Nat) :=
  family.filter fun d => !d.paid t

theorem remaining_cons (d : Debt) (ds : List Debt) (t : Nat) :
    (remaining (d :: ds) t).length =
      (remaining ds t).length + (if d.paid t then 0 else 1) := by
  cases h : d.paid t <;> simp [remaining, h]

theorem remaining_shrinks (family : List Debt) {t u : Nat} (later : t ≤ u) :
    (remaining family u).length ≤ (remaining family t).length ∧
    (∀ d ∈ family, d.paid t = false → d.paid u = true →
      (remaining family u).length < (remaining family t).length) := by
  induction family with
  | nil => simp [remaining]
  | cons d ds ih =>
    have head : (if d.paid u then 0 else 1) ≤ (if d.paid t then 0 else 1) := by
      cases a : d.paid t with
      | false => cases d.paid u <;> decide
      | true => simp [Debt.paid_later later a]
    simp only [remaining_cons]
    constructor
    · exact Nat.add_le_add ih.1 head
    · intro other member old new
      rcases List.mem_cons.mp member with same | tail
      · subst other
        simpa [old, new] using Nat.lt_succ_of_le ih.1
      · have less := ih.2 other tail old new
        omega

-- One window is a bound on *joint* service, including reread and CAS.
-- Fair scheduling alone does not provide it. Siblings may finish in any order.
theorem bounded_settlement (family : List Debt) (start window : Nat)
    (service : ∀ t ≥ start, remaining family t ≠ [] →
      ∃ d ∈ family, d.paid t = false ∧ ∃ trial ∈ d.trials,
        t < trial.1 ∧ trial.1 ≤ t + window ∧ Service d.handle d.slot trial.2) :
    remaining family (start + (remaining family start).length * window) = [] := by
  have bound (n : Nat) : ∀ t ≥ start, (remaining family t).length ≤ n →
      remaining family (t + n * window) = [] := by
    induction n with
    | zero =>
      intro t _ size
      simpa using size
    | succ n ih =>
      intro t reached size
      rw [Nat.succ_mul, Nat.add_comm (n * window), ← Nat.add_assoc]
      apply ih (t + window) (by omega)
      have step := remaining_shrinks family (t := t) (u := t + window) (by omega)
      by_cases empty : remaining family t = []
      · have le := step.1
        rw [empty, List.length_nil] at le
        omega
      obtain ⟨d, member, old, trial, mem, _, time, useful⟩ := service t reached empty
      have paid := (payment_witness d (t + window)).mpr
        ⟨trial, mem, time, (resolve_turn _ _ _).mp useful.pays⟩
      have drop := step.2 d member old paid
      omega
  exact bound _ start (Nat.le_refl _) (Nat.le_refl _)

-- Before the drain CAS (or a successful empty finish), even an empty
-- Writing or Draining row holds. Afterwards only the unpaid set matters.
-- A time beyond the observed prefix represents an unreached transition.
structure Attempt where
  writing : Nat
  drained : Nat
  uploads : List Debt

-- The register key supplies these coordinates outside the serialized slot.
def Debt.atKey (d : Debt) (domain : Nat) (child : Kernel.Db) (id : Nat) : Prop :=
  d.handle.domain = domain ∧ d.handle.child = child ∧ d.handle.attempt = id

def Attempt.Keyed (a : Attempt) (domain : Nat) (child : Kernel.Db) (id : Nat) : Prop :=
  ∀ d ∈ a.uploads, d.atKey domain child id

def Attempt.blocks (a : Attempt) (t : Nat) : Bool :=
  decide (a.writing ≤ t) && (decide (t < a.drained) || a.uploads.any fun d => !d.paid t)

theorem continuous_writer {a : Attempt} {t u : Nat} (started : a.writing ≤ t)
    (earlier : t ≤ u) (held : a.blocks u = true) : a.blocks t = true := by
  simp only [Attempt.blocks, Bool.and_eq_true, Bool.or_eq_true, decide_eq_true_eq,
    List.any_eq_true, Bool.not_eq_true'] at held ⊢
  refine ⟨started, ?_⟩
  rcases held.2 with openRow | ⟨d, member, unpaid⟩
  · exact Or.inl (Nat.lt_of_le_of_lt earlier openRow)
  · refine Or.inr ⟨d, member, ?_⟩
    cases paid : d.paid t with
    | false => rfl
    | true =>
      rw [Debt.paid_later earlier paid] at unpaid
      contradiction

abbrev Attempts := Nat → Kernel.Db → Nat → Option Attempt

structure Page where
  domain : Nat
  child : Kernel.Db
  reads : List (Nat × Nat) -- attempt id, fresh row read position
  next : Option Nat

-- Only the exhaustive branch can give negative evidence. Failed or
-- interrupted calls have no terminal page. Zero denotes the empty token.
def exhausted (domain : Nat) (child : Kernel.Db) (seen : List Nat) : List Page → Bool
  | [] => false
  | p :: rest =>
    decide (p.domain = domain ∧ p.child = child ∧ p.reads.length ≤ 128) &&
      match p.next with
      | none => rest.isEmpty
      | some token =>
        decide (token ≠ 0 ∧ token ∉ seen) && exhausted domain child (token :: seen) rest

def reads (pages : List Page) := pages.flatMap Page.reads

def observed (book : Attempts) (domain : Nat) (child : Kernel.Db) (pages : List Page) : Bool :=
  (reads pages).any fun r =>
    match book domain child r.1 with
    | none => false
    | some a => a.blocks r.2

-- Additional provider premise: changing pages may omit transient keys,
-- but a key present throughout must occur at least once. No snapshot,
-- stable ordering or identical page boundaries across retries are needed.
def Covers (book : Attempts) (domain : Nat) (child : Kernel.Db)
    (pages : List Page) (start stop : Nat) : Prop :=
  ∀ id a, book domain child id = some a →
    (∀ t, start ≤ t → t ≤ stop → a.blocks t = true) →
    ∃ t, (id, t) ∈ reads pages ∧ start ≤ t ∧ t ≤ stop

-- Project just the recorded, tombstoned path in forget_ended. The other
-- evidence, in particular inventory, is read after the staging pass.
def terminal (book : Attempts) (domain : Nat) (pages : List Page) (e : Kernel.Evidence) :
    Option Kernel.Verdict :=
  if e.tombstone && exhausted domain e.ending.database [] pages then
    some (Kernel.verdict { e with hasForkStagingWriters := observed book domain e.ending.database pages })
  else none

/-- Disposal and ordered erase retirement use the same physical scan.
The caller supplies the order of Writing relative to its own admission fence. -/
theorem scan_requires_payments {book : Attempts} {domain : Nat} {pages : List Page}
    {db : Kernel.Db} {start stop id : Nat} {a : Attempt}
    (prior : a.writing ≤ start) (span : start ≤ stop)
    (listed : Covers book domain db pages start stop)
    (clear : observed book domain db pages = false)
    (row : book domain db id = some a) (keyed : a.Keyed domain db id) :
    a.drained ≤ stop ∧ ∀ d ∈ a.uploads, d.atKey domain db id ∧
      ∃ trial ∈ d.trials, trial.1 ≤ stop ∧
      trial.2.receipt = d.slot ∧ paidAt d.handle d.slot trial.2.observation = true ∧
      trial.2.current = some d.slot ∧ trial.2.payment.landed = true := by
  have finished : a.blocks stop = false := by
    cases held : a.blocks stop with
    | false => rfl
    | true =>
      have active := fun t (lo : start ≤ t) (hi : t ≤ stop) =>
        continuous_writer (Nat.le_trans prior lo) hi held
      obtain ⟨t, seen, lo, hi⟩ := listed id a row active
      have busy : observed book domain db pages = true := by
        unfold observed
        apply List.any_eq_true.mpr
        exact ⟨(id, t), seen, by simp [row, active t lo hi]⟩
      rw [busy] at clear
      contradiction
  have started := Nat.le_trans prior span
  simp [Attempt.blocks, started, List.any_eq_false] at finished
  exact ⟨finished.1, fun d mem => ⟨keyed d mem, (payment_witness d stop).mp (finished.2 d mem)⟩⟩

theorem grant_requires_payments {book : Attempts} {domain : Nat} {pages : List Page}
    {e : Kernel.Evidence} {db : Kernel.Db} {f : Fence} {start stop : Nat}
    (fenced : f.retirement ≤ start) (span : start ≤ stop)
    (listed : Covers book domain e.ending.database pages start stop)
    (grant : terminal book domain pages e = some (.gone db))
    {id : Nat} {a : Attempt} (row : book domain db id = some a) (keyed : a.Keyed domain db id)
    {first second third : Nat} (admitted : passes f a.writing first second third) :
    a.drained ≤ stop ∧ ∀ d ∈ a.uploads, d.atKey domain db id ∧
      ∃ trial ∈ d.trials, trial.1 ≤ stop ∧
      trial.2.receipt = d.slot ∧ paidAt d.handle d.slot trial.2.observation = true ∧
      trial.2.current = some d.slot ∧ trial.2.payment.landed = true := by
  unfold terminal at grant
  split at grant
  · obtain ⟨same, _, _, _, clear, _⟩ :=
      Kernel.gone_only_with_certified_or_excused_evidence (Option.some.inj grant)
    change db = e.ending.database at same
    change observed book domain e.ending.database pages = false at clear
    rw [same] at row
    have prior := Nat.le_trans (Nat.le_of_lt (announced_before_retirement admitted)) fenced
    rw [same] at keyed ⊢
    exact scan_requires_payments prior span listed clear row keyed
  · cases grant

-- A refused stale base does not consume an operation. A new base can
-- contain a newer cursor or fewer siblings and must still match this slot.
theorem retry_after_conflict (h : Handle) (fresh : Option Slot) (reply : Payment) :
    let d : Debt := ⟨h, true, [(4, owned h .refused),
      (6, ⟨.attached h, .concurrent h, fresh, reply⟩)]⟩
    d.paid 5 = false ∧ (d.paid 6 = true ↔ fresh = some (.attached h) ∧ reply.landed = true) := by
  intro d
  have refused : removes h (.attached h) (owned h .refused) = false := by
    simp [removes, owned, Payment.landed]
  simp [d, Debt.paid, Debt.slot, refused, exact_removal]

namespace Pages

def original : Handle := ⟨1,2,3,1,4,5,6,7,8,9⟩
def sibling : Handle := { original with operation := 10, generation := 11 }

-- Attempt 2 finishes on page one. In attempt 4 the first transfer wins
-- after cancellation stalled. A different reservation wins the first CAS.
-- The final fence pays the sibling only on the later scan.
def debtRow : Attempt := ⟨2, 6, [
  ⟨original, true, [(7, owned original .interrupted),
    (8, owned original .refused), (10, owned original .appliedReplyLost)]⟩,
  ⟨sibling, true, [
    (9, ⟨.attached sibling, .readBack .allocationReleased true true, some (.attached sibling), .interrupted⟩),
    (11, ⟨.attached sibling, openReply sibling original (.concurrent original),
      some (.attached sibling), .interrupted⟩),
    (12, ⟨.attached { sibling with attempt := 1 }, .readBack .fenced true true,
      some (.attached sibling), .interrupted⟩),
    (13, ⟨.attached sibling, .readBack .fenced true true, some (.attached sibling), .applied⟩)]⟩]⟩

-- A birth can be the only transfer. Its immutable mount is part of
-- qualifiedKey even if a unit has the same relative key and content.
def birth : Handle := { original with qualifiedKey := 100 }
def birthOnly : Attempt := ⟨2, 6, [⟨birth, true, [
  (5, owned birth .interrupted),
  (7, ⟨.attached birth, openReply birth original (.concurrent birth),
    some (.attached birth), .applied⟩),
  (8, owned birth .appliedReplyLost)]⟩]⟩

theorem birth_requires_its_mount :
    birthOnly.blocks 6 = true ∧ birthOnly.blocks 7 = true ∧ birthOnly.blocks 8 = false ∧
    authorize .finished (.allocated birth) birth = none := by
  decide

-- B sorts before page one's id 2. B entered after an interrupted pre-close
-- scan started, then paid before A. C announces after retirement and fails
-- the marker check. Its empty Writing row may still cause a positive scan.
def behind : Handle := { original with attempt := 1, operation := 12, generation := 13 }
def earlier : Attempt := ⟨3, 5, [⟨behind, true, [(7, ⟨.attached behind,
  .readBack .fenced true true, some (.attached behind), .applied⟩)]⟩]⟩
def late : Attempt := ⟨9, 11, []⟩

def book : Attempts := fun domain child id =>
  if domain = 3 ∧ child = 1 then
    if id = 0 then some late else if id = 1 then some earlier else
    if id = 2 then some ⟨1, 2, []⟩ else if id = 4 then some debtRow else none
  else none

-- Database 1 denotes CHILD. The previously checked successor 77 is
-- historical here. A recorded loss uses no successor test in the swept arm.
def e : Kernel.Evidence := { Kernel.Controls.heldDrop ⟨none, none⟩ with
  ending := ⟨1, 9, .lost 77⟩, tombstone := true, successorRootedOrEnded := false, parent := some 42 }
def first : Page := ⟨3, 1, [(2, 8)], some 77⟩
def second : Page := ⟨3, 1, [(4, 11)], none⟩
def restart : Page := ⟨3, 1, [(4, 14)], none⟩
def sweptAttempt : Page := ⟨3, 1, [(4, 17)], none⟩
def finalPage : Page := ⟨3, 1, [(4, 20)], none⟩
def short : List Page := [{ first with next := none }]

-- Loss 1 → 77 still counts as a live child. The initial plan can
-- retire roots but cannot install a tombstone. A subsequent Retired
-- observation can resume the tombstone without taking the roots again.
def loss : Kernel.Evidence :=
  { e with
    tombstone := false, lineageHolds := true, successorRootedOrEnded := true,
    hasForkStagingWriters := true, inventoryEmpty := false }

def retired (pages : List Page) : Kernel.Evidence :=
  { loss with
    hasFinalRetirement := true, successorRootedOrEnded := false,
    hasForkStagingWriters := observed book 3 1 pages }

theorem retirement_with_live_successor :
    Kernel.verdict { loss with successorRootedOrEnded := false } = .await (.successorUnrooted 77) ∧
    Kernel.verdict loss = .retire ⟨1, true, none⟩ ∧
    Kernel.verdict (retired [first, second]) = .await .forkStagingActive ∧
    Kernel.verdict (retired [restart]) = .await .lineageHoldsRemain ∧
    terminal book 3 [restart] (retired [restart]) = none ∧
    Kernel.verdict { (retired [restart]) with lineageHolds := false } = .retire ⟨1, false, some (some 42)⟩ := by
  decide

-- A terminal driver discards all navigation at process loss. The evidence
-- function is the authoritative inventory read at the indicated position.
def postScan (pages : List Page) (inventory : Nat → Kernel.Evidence)
    (stop sample : Nat) : Option Kernel.Verdict :=
  if decide (stop < sample) && (reads pages).all (fun r => decide (r.2 ≤ stop)) then
    terminal book 3 pages (inventory sample)
  else none

def inventoryAt (t : Nat) : Kernel.Evidence :=
  { e with tombstone := decide (16 ≤ t), inventoryEmpty := !decide (2 ≤ t ∧ t < 19) }

theorem fresh_inventory :
    postScan [first] inventoryAt 8 18 = none ∧
    postScan [⟨3, 1, [], none⟩] inventoryAt 20 19 = none ∧
    postScan [sweptAttempt] inventoryAt 17 1 = none ∧
    postScan [sweptAttempt] inventoryAt 17 18 = some .sweep ∧
    postScan [finalPage] inventoryAt 20 21 = some (.gone 1) := by
  decide

theorem changed_page :
    terminal book 3 [first] e = none ∧
    terminal book 3 [first, { second with domain := 7 }] e = none ∧
    terminal book 3 [first, { second with child := 2 }] e = none ∧
    terminal book 3 [first, { second with next := some 77 }, restart] e = none ∧
    terminal book 3 [first, second] e = some (.await .forkStagingActive) ∧
    terminal book 3 [restart] { e with inventoryEmpty := false } = some .sweep ∧
    terminal book 3 [restart] e = some (.gone 1) := by
  decide

-- Exhaustion alone cannot detect an omitted continuous key. The same
-- example with a lying terminal page violates the listing premise.
theorem missing_page :
    terminal book 3 short e = some (.gone 1) ∧ ¬ Covers book 3 1 short 8 11 := by
  refine ⟨by decide, ?_⟩
  intro listed
  have active : ∀ t, 8 ≤ t → t ≤ 11 → debtRow.blocks t = true := by
    intro t lo hi
    exact continuous_writer (show debtRow.writing ≤ t from Nat.le_trans (by decide) lo) hi (by decide)
  obtain ⟨t, member, _⟩ := listed 4 debtRow rfl active
  simp [short, reads, first] at member

theorem keyed : debtRow.Keyed 3 1 4 := by
  simp [Attempt.Keyed, Debt.atKey, debtRow, sibling, original]

theorem misplaced :
    debtRow.blocks 14 = false ∧
    ¬ debtRow.Keyed 3 1 5 ∧ ¬ debtRow.Keyed 3 2 4 ∧ ¬ debtRow.Keyed 7 1 4 := by
  refine ⟨by decide, ?_⟩
  simp [Attempt.Keyed, Debt.atKey, debtRow, sibling, original]

theorem restarted_grant :
    ∀ d ∈ debtRow.uploads, d.atKey 3 1 4 ∧
      ∃ trial ∈ d.trials, trial.1 ≤ 20 ∧
      trial.2.receipt = d.slot ∧ paidAt d.handle d.slot trial.2.observation = true ∧
      trial.2.current = some d.slot ∧ trial.2.payment.landed = true := by
  have listed : Covers book 3 1 [finalPage] 19 20 := by
    intro id a row live
    by_cases current : id = 4
    · subst id
      exact ⟨20, by decide, by decide, by decide⟩
    have held := live 19 (by decide) (by decide)
    by_cases c : id = 0
    · subst id
      have eq : late = a := by simpa [book] using row
      rw [← eq] at held
      exact False.elim ((by decide : late.blocks 19 ≠ true) held)
    by_cases b : id = 1
    · subst id
      have eq : earlier = a := by simpa [book] using row
      rw [← eq] at held
      exact False.elim ((by decide : earlier.blocks 19 ≠ true) held)
    by_cases prior : id = 2
    · subst id
      have eq : (⟨1, 2, []⟩ : Attempt) = a := by simpa [book] using row
      rw [← eq] at held
      simp [Attempt.blocks] at held
    simp [book, c, b, prior, current] at row
  have fresh : terminal book 3 [finalPage] (inventoryAt 21) = some (.gone 1) :=
    fresh_inventory.2.2.2.2
  exact (grant_requires_payments (book := book) (domain := 3) (pages := [finalPage])
    (start := 19) (stop := 20) (e := inventoryAt 21) (db := 1) (f := ⟨4,16,22⟩)
    (id := 4) (a := debtRow) (first := 3) (second := 3) (third := 3)
    (by decide) (by decide) listed fresh rfl keyed (by simp [passes, debtRow])).2

def residual (t : Nat) :=
  (remaining (earlier.uploads ++ debtRow.uploads) t).map Debt.handle

theorem interrupted_family :
    residual 6 = [behind, original, sibling] ∧
    residual 7 = [original, sibling] ∧ residual 9 = [original, sibling] ∧
    residual 10 = [sibling] ∧ residual 12 = [sibling] ∧ residual 13 = [] ∧
    terminal book 3 [⟨3, 1, [(2, 2)], some 71⟩] { e with tombstone := false } = none ∧
    terminal book 3 [⟨3, 1, [(1, 6)], some 72⟩, second] e =
      some (.await .forkStagingActive) ∧
    late.blocks 10 = true ∧ late.blocks 11 = false ∧
    terminal book 3 [restart] { e with lineageHolds := true } = some .sweep ∧
    terminal book 3 [restart] { e with coverage := .unknown } = some .sweep := by
  decide

-- A receipt for an equal slot in a different register cannot pay.
-- Model a landed outcome to isolate the scope check from transport errors.
theorem wrong_attempt (h wrong : Handle) (different :
    wrong.domain ≠ h.domain ∨ wrong.child ≠ h.child ∨ wrong.attempt ≠ h.attempt) :
    removes h (.attached h)
      ⟨.attached wrong, .readBack .fenced true true, some (.attached h), .applied⟩ = false := by
  have mismatch : wrong ≠ h := by
    intro same
    subst wrong
    simp at different
  simp [removes, mismatch]

theorem late_attempt :
    ¬ passes ⟨4,16,22⟩ 9 10 11 12 ∧ ¬ passes ⟨4,16,22⟩ 14 15 16 17 ∧
    ¬ passes ⟨4,16,22⟩ 23 24 25 26 := by
  simp [passes]

end Pages

inductive Claim
  | attaching
  | expired
  | discarding (order target : Nat)
  | discarded (order target fence : Nat)
deriving DecidableEq

def claim (prior : Option Claim) (requested : Claim) : Claim :=
  prior.getD requested

def closeDiscard (prior : Claim) (order target fence : Nat) : Claim :=
  if prior = .discarding order target then .discarded order target fence else prior

theorem attach_and_expiry_exclude_discard (order target fence : Nat) :
    closeDiscard (claim (some .attaching) (.discarding order target)) order target fence = .attaching ∧
    closeDiscard (claim (some .expired) (.discarding order target)) order target fence = .expired := by
  simp [closeDiscard, claim]

theorem discard_retry_binds_target (order target other fence : Nat) (different : other ≠ target) :
    closeDiscard (.discarding order target) order other fence = .discarding order target ∧
    claim (some (closeDiscard (.discarding order target) order target fence)) .attaching =
      .discarded order target fence := by
  simp [closeDiscard, claim, Ne.symm different]

#print axioms reserve_requires_fence
#print axioms foreign_receipt_preserves_debt
#print axioms failed_prefix_cannot_starve
#print axioms retry_after_closure_cannot_publish

end Fork

end RTDB.Reclaim.Provider
