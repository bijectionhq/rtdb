import Std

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
