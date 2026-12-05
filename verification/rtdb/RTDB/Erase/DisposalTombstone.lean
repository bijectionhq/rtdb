import Std

namespace RTDB.Erase.DisposalTombstone

structure State where
  recordWritten : Bool := false
  tombstone : Bool := false

inductive Step (before : State) : State → Prop where
  | record : Step before { before with recordWritten := true }
  | mark : before.recordWritten = true → Step before { before with tombstone := true }
  | forget : Step before { before with tombstone := false }

inductive Reachable : State → Prop where
  | initial : Reachable {}
  | next : Reachable before → Step before after → Reachable after

theorem a_tombstone_witnesses_an_earlier_retirement_record {state : State}
    (history : Reachable state) (marked : state.tombstone = true) : state.recordWritten = true := by
  induction history with
  | initial => contradiction
  | next _ step ih =>
    cases step with
    | record => rfl
    | mark recorded => exact recorded
    | forget => contradiction

theorem a_mark_before_the_record_breaks_the_invariant :
    ¬ Reachable ({ tombstone := true } : State) := by
  intro history
  have recorded := a_tombstone_witnesses_an_earlier_retirement_record history rfl
  contradiction

inductive Disposal where
  | undisposed | disposing | absent
  deriving DecidableEq

def disposal (tombstone rooted released : Bool) : Disposal :=
  if tombstone then .disposing else if rooted || released then .undisposed else .absent

theorem absence_requires_no_tombstone_root_or_loss_release (tombstone rooted released : Bool) :
    disposal tombstone rooted released = .absent ↔ tombstone = false ∧ rooted = false ∧ released = false := by
  cases tombstone <;> cases rooted <;> cases released <;> decide

inductive Operation where
  | dispose | collectDisposed | collect | unresolvedIssuer

inductive Action where
  | done | begin | finish | collectLive | retryIssuer
  deriving DecidableEq

def route : Operation → Disposal → Action
  | _, .absent => .done
  | .dispose, .undisposed => .begin
  | .collectDisposed, .undisposed | .unresolvedIssuer, .undisposed => .retryIssuer
  | .collect, .undisposed => .collectLive
  | _, .disposing => .finish

theorem a_finished_disposal_does_not_restart (operation : Operation)
    {tombstone rooted released : Bool} (gone : disposal tombstone rooted released = .absent) :
    route operation (disposal tombstone rooted released) = .done := by
  rw [gone]
  cases operation <;> rfl

inductive DisposalEffect where
  | resolve (database : Nat)
  | readParent (database : Nat)
  | record (database : Nat)
  | mark (database : Nat)
  | collect (database : Nat)
  deriving DecidableEq

def disposalPlan (database : Nat) : Disposal → List DisposalEffect
  | .absent => []
  | .disposing => [.collect database]
  | .undisposed => [.resolve database, .readParent database, .record database, .mark database, .collect database]

def completedEffects (succeeds : DisposalEffect → Bool) : List DisposalEffect → List DisposalEffect
  | [] => []
  | effect :: rest => if succeeds effect then effect :: completedEffects succeeds rest else []

theorem an_absent_disposal_issues_no_effects (database : Nat) (succeeds : DisposalEffect → Bool) :
    completedEffects succeeds (disposalPlan database .absent) = [] := rfl

theorem a_disposal_retry_resumes_at_collection (database : Nat) :
    disposalPlan database .disposing = [.collect database] := rfl

theorem a_new_tombstone_follows_resolution_and_final_retirement_for_its_database
    {database : Nat} {status : Disposal} {succeeds : DisposalEffect → Bool}
    (marked : DisposalEffect.mark database ∈ completedEffects succeeds (disposalPlan database status)) :
    status = .undisposed ∧ succeeds (.resolve database) = true ∧ succeeds (.record database) = true := by
  cases status with
  | absent => simp [disposalPlan, completedEffects] at marked
  | disposing =>
    cases collection : succeeds (.collect database) <;> simp [disposalPlan, completedEffects, collection] at marked
  | undisposed =>
    cases resolution : succeeds (.resolve database) with
    | false => simp [disposalPlan, completedEffects, resolution] at marked
    | true =>
      cases parent : succeeds (.readParent database) with
      | false => simp [disposalPlan, completedEffects, resolution, parent] at marked
      | true =>
        cases retirement : succeeds (.record database) with
        | false => simp [disposalPlan, completedEffects, resolution, parent, retirement] at marked
        | true => simp [resolution, retirement]

def mayForgetChild (marked stillChild pinned : Bool) : Bool := marked && !stillChild && !pinned

theorem a_link_or_pin_keeps_the_tombstone (marked stillChild pinned : Bool) :
    mayForgetChild marked stillChild pinned = true ↔ marked = true ∧ stillChild = false ∧ pinned = false := by
  cases marked <;> cases stillChild <;> cases pinned <;> decide

def canForgetChildVersion (marked linked manifest birth pinned : Bool) : Bool :=
  mayForgetChild marked linked pinned && !manifest && !birth

theorem a_child_version_goes_only_after_its_lineage_and_pins
    (marked linked manifest birth pinned : Bool) :
    canForgetChildVersion marked linked manifest birth pinned = true ↔
      marked = true ∧ linked = false ∧ manifest = false ∧ birth = false ∧ pinned = false := by
  cases marked <;> cases linked <;> cases manifest <;> cases birth <;> cases pinned <;> decide

def removeObserved (observed current : List Nat) : List Nat :=
  current.filter fun version => decide (version ∉ observed)

theorem a_stale_delete_preserves_a_replacement_version (observed current : List Nat) (version : Nat)
    (present : version ∈ current) (fresh : version ∉ observed) :
    version ∈ removeObserved observed current := by
  simp [removeObserved, present, fresh]

def memberAfterRefresh (linked disposed : Bool) : Option Bool :=
  if linked then some disposed else none

theorem refresh_excludes_a_child_unlinked_since_the_snapshot (disposed : Bool) :
    memberAfterRefresh false disposed = none := rfl

def replayPinReleases (persisted registry : List Nat) : List Nat :=
  persisted.filter fun child => decide (child ∉ registry)

theorem a_pin_release_remains_replayable_after_deregistration
    (persisted registry : List Nat) (child : Nat)
    (recorded : child ∈ persisted) (unpinned : child ∉ registry) :
    child ∈ replayPinReleases persisted registry := by
  simp [replayPinReleases, recorded, unpinned]

def timerNeedsDisposal (filesRemain tombstone : Bool) : Bool :=
  filesRemain || tombstone

theorem the_child_timer_retries_while_its_tombstone_remains :
    timerNeedsDisposal false true = true := rfl

inductive Head where
  | live | ended

inductive Claim where
  | forbidden | ended | unused
  deriving DecidableEq

def claim (head : Option Head) (tombstone root : Bool) : Claim :=
  match head with
  | some .ended => .ended
  | some .live => .forbidden
  | none => if tombstone then .ended else if root then .forbidden else .unused

theorem the_ended_head_refuses_a_claim_after_tombstone_collection (root : Bool) :
    claim (some .ended) false root = .ended := rfl

end RTDB.Erase.DisposalTombstone
