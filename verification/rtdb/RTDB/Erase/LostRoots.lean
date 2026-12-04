import RTDB.Erase.CustodyDestroy

namespace RTDB.Erase.LostRoots

inductive End where
  | live | dropped | moved | lost (successor : Option Nat)

inductive Refusal where
  | notLost | unrooted | awaitsDestroy | awaitsResolution
  deriving DecidableEq

def authorize (head : End) (registered : Nat → Bool) (destroyOwed resolutionOwed : Bool) :
    Except Refusal Nat :=
  match head with
  | .lost (some successor) =>
      if !registered successor then .error .unrooted
      else if destroyOwed then .error .awaitsDestroy
      else if resolutionOwed then .error .awaitsResolution
      else .ok successor
  | _ => .error .notLost

theorem a_release_takes_a_named_lost_end_and_the_successors_own_root
    {head : End} {registered : Nat → Bool} {destroyOwed resolutionOwed : Bool} {successor : Nat}
    (authorized : authorize head registered destroyOwed resolutionOwed = .ok successor) :
    head = .lost (some successor) ∧ registered successor = true := by
  cases head with
  | live => simp [authorize] at authorized
  | dropped => simp [authorize] at authorized
  | moved => simp [authorize] at authorized
  | lost named =>
      cases named with
      | none => simp [authorize] at authorized
      | some own =>
          cases rooted : registered own <;> cases destroyOwed <;> cases resolutionOwed <;>
            simp [authorize, rooted] at authorized
          subst successor
          exact ⟨rfl, rooted⟩

theorem a_successor_without_its_own_root_refuses_before_other_work
    {successor : Nat} {registered : Nat → Bool} (unrooted : registered successor = false)
    (destroyOwed resolutionOwed : Bool) :
    authorize (.lost (some successor)) registered destroyOwed resolutionOwed = .error .unrooted := by
  simp [authorize, unrooted]

def authorizeDropped (head : End) (checkedDrop : Nat) (destroyOwed resolutionOwed : Bool) :
    Except Refusal Nat :=
  authorize head (fun successor => decide (successor = checkedDrop)) destroyOwed resolutionOwed

theorem a_checked_drop_releases_only_the_loss_that_names_it
    {head : End} {checkedDrop successor : Nat} {destroyOwed resolutionOwed : Bool}
    (authorized : authorizeDropped head checkedDrop destroyOwed resolutionOwed = .ok successor) :
    head = .lost (some successor) ∧ successor = checkedDrop := by
  obtain ⟨lost, namesDrop⟩ :=
    a_release_takes_a_named_lost_end_and_the_successors_own_root
      (registered := fun successor => decide (successor = checkedDrop)) authorized
  exact ⟨lost, of_decide_eq_true namesDrop⟩

def authorizeRelease (lost : Nat) (head : End) (registered : Nat → Bool)
    (owed : List CustodyDestroy.Due) (resolutionOwed : Bool) : Except Refusal Nat :=
  authorize head registered (!CustodyDestroy.disposalMayDelete lost false owed) resolutionOwed

theorem a_lost_release_waits_on_exactly_its_own_destroys {lost successor : Nat}
    {registered : Nat → Bool} (rooted : registered successor = true) (owed : List CustodyDestroy.Due) :
    authorizeRelease lost (.lost (some successor)) registered owed false = .ok successor ↔
      ∀ due ∈ owed, due.origin ≠ lost := by
  rw [← CustodyDestroy.a_nonfinal_disposal_waits_exactly_on_its_origin lost owed]
  cases ready : CustodyDestroy.disposalMayDelete lost false owed <;>
    simp [authorizeRelease, authorize, rooted, ready]

theorem an_unresolved_predicate_prevents_release {lost successor : Nat} {registered : Nat → Bool}
    (rooted : registered successor = true) (owed : List CustodyDestroy.Due)
    (clear : CustodyDestroy.disposalMayDelete lost false owed = true) :
    authorizeRelease lost (.lost (some successor)) registered owed true = .error .awaitsResolution := by
  simp [authorizeRelease, authorize, rooted, clear]

inductive Phase where
  | beforeRecord | recorded | marked
  deriving DecidableEq

inductive Action where
  | record | mark | deregister | collect
  deriving DecidableEq

def resume (phase : Phase) (permission : Except Refusal Nat) : List Action :=
  match phase with
  | .marked => [.deregister, .collect]
  | .beforeRecord | .recorded =>
    match permission with
    | .error _ => []
    | .ok _ => (if phase = .beforeRecord then [.record] else []) ++ [.mark, .deregister, .collect]

theorem a_refused_first_release_makes_no_release_edits (reason : Refusal) :
    resume .beforeRecord (.error reason) = [] := rfl

theorem a_pre_marker_retry_reuses_its_record (successor : Nat) :
    resume .recorded (.ok successor) = [.mark, .deregister, .collect] := rfl

theorem a_marked_retry_deregisters_before_collection (permission : Except Refusal Nat) :
    resume .marked permission = [.deregister, .collect] := rfl

def lossMayEnterDisposal (released : Bool) (children edges : List Nat) : Bool :=
  released && children.isEmpty && edges.isEmpty

theorem a_released_loss_enters_disposal_after_its_children_and_edges_leave
    (released : Bool) (children edges : List Nat) :
    lossMayEnterDisposal released children edges = true ↔
      released = true ∧ children = [] ∧ edges = [] := by
  cases released <;> cases children <;> cases edges <;> simp [lossMayEnterDisposal]

def retryRelease (absent : Bool) (phase : Phase) (permission : Except Refusal Nat) : List Action :=
  if absent then [] else resume phase permission

theorem a_collected_loss_does_not_restart_the_release (phase : Phase)
    (permission : Except Refusal Nat) : retryRelease true phase permission = [] := rfl

def ordinaryCollection (observedLoss finalInSnapshot marked : Bool) : Bool :=
  marked || (!observedLoss && !finalInSnapshot)

theorem a_loss_head_defers_collection_before_the_release_marker (finalInSnapshot : Bool) :
    ordinaryCollection true finalInSnapshot false = false := rfl

theorem the_final_retirement_snapshot_fences_a_pass_that_missed_the_lost_head :
    ordinaryCollection false true false = false := rfl

theorem settling_the_final_record_requires_the_release_marker (observedLoss marked : Bool)
    (collects : ordinaryCollection observedLoss true marked = true) : marked = true := by
  cases observedLoss <;> cases marked <;> simp [ordinaryCollection] at collects ⊢

def finishPins (children : List Nat) (disposed registered : Nat → Bool) : List Nat :=
  children.filter fun child => !disposed child && !registered child

theorem finishing_keeps_exactly_the_pins_a_child_needs (children : List Nat)
    (disposed registered : Nat → Bool) (child : Nat) :
    child ∈ finishPins children disposed registered ↔
      child ∈ children ∧ disposed child = false ∧ registered child = false := by
  simp [finishPins, Bool.and_eq_true]

theorem repeating_deregistration_with_the_same_child_status_is_idempotent
    (children : List Nat) (disposed registered : Nat → Bool) :
    finishPins (finishPins children disposed registered) disposed registered =
      finishPins children disposed registered := by
  simp [finishPins, List.filter_filter]

structure Root where
  owner : Nat
  through : Nat
  keys : List Nat

def heldBefore (roots : List Root) (lost final : Nat) : Bool :=
  roots.any (fun root => decide (root.owner = lost ∧ root.through < final))

def reachesOther (roots : List Root) (lost key : Nat) : Bool :=
  roots.any (fun root => decide (root.owner ≠ lost ∧ key ∈ root.keys))

def mayDelete (roots : List Root) (lost final key : Nat) : Bool :=
  !heldBefore roots lost final && !reachesOther roots lost key

theorem a_lost_root_keeps_the_final_retirement_pending
    {roots : List Root} {lost final key : Nat} {root : Root}
    (current : root ∈ roots) (owner : root.owner = lost) (beforeFinal : root.through < final) :
    mayDelete roots lost final key = false := by
  have held : heldBefore roots lost final = true :=
    List.any_eq_true.mpr ⟨root, current, by simp [owner, beforeFinal]⟩
  simp [mayDelete, held]

theorem every_live_roots_keys_stay_when_the_final_retirement_runs
    {roots : List Root} {lost final key : Nat}
    (ownBelowFinal : ∀ root ∈ roots, root.owner = lost → root.through < final)
    (deleted : mayDelete roots lost final key = true) :
    ∀ root ∈ roots, key ∉ root.keys := by
  intro root current reached
  by_cases owner : root.owner = lost
  · have waits := a_lost_root_keeps_the_final_retirement_pending (key := key)
      current owner (ownBelowFinal root current owner)
    rw [waits] at deleted
    contradiction
  · have stillReached : reachesOther roots lost key = true :=
      List.any_eq_true.mpr ⟨root, current, by simp [owner, reached]⟩
    simp [mayDelete, stillReached] at deleted

theorem the_final_retirement_cannot_settle_while_the_newest_root_is_current
    {roots : List Root} {lost final key : Nat} {root : Root}
    (current : root ∈ roots) (owner : root.owner = lost) (beforeFinal : root.through < final) :
    mayDelete roots lost final key = false :=
  a_lost_root_keeps_the_final_retirement_pending current owner beforeFinal

end RTDB.Erase.LostRoots
