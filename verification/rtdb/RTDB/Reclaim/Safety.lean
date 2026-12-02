import RTDB.Reclaim.Step

namespace RTDB.Reclaim

inductive Build : State → State → Prop where
  | start (inv : initial.inv) : Build initial initial
  | next : Build initial before → Step before after → Build initial after

theorem reach_disjoint_granted {initial s : State} (reachable : Build initial s) : s.safe := by
  cases reachable with
  | start inv => exact inv.1
  | next _ step => exact (step_preserves_inv step).1

theorem grant_iff_unreachable (s : State) (x : Name) :
    s.grantable x ↔ s.born x ∧ ¬ s.reach x ∧ ¬ s.granted x := Iff.rfl

theorem any_reachable_grant_breaks_safety (s : State) (candidate : Name)
    (reachable : s.reach candidate) :
    ¬ ({ s with granted := fun x => s.granted x ∨ x = candidate } : State).safe := by
  intro safe
  exact safe candidate reachable (Or.inl (Or.inr rfl))

theorem grant_frame {s after : State} {epoch : Option Epoch} {xs : List Name}
    (success : apply s epoch (.grant xs) = .ok after) :
    after = { s with granted := fun x => s.granted x ∨ x ∈ xs ∧ s.grantable x } := by
  have h := (apply_sound success).2.2
  change Except.ok ({ s with granted := fun x => s.granted x ∨ x ∈ xs ∧ s.grantable x } : State) =
    .ok after at h
  exact (Except.ok.inj h).symm

theorem settle_exact {s after : State} {epoch : Option Epoch} {x : Name}
    (success : apply s epoch (.settle x) = .ok after) :
    s.granted x ∧ after = { s with dead := fun y => s.dead y ∨ y = x } := by
  classical
  have h := (apply_sound success).2.2
  by_cases granted : s.granted x
  · simp [draft, granted] at h
    exact ⟨granted, h.symm⟩
  · simp [draft, granted] at h

theorem settle_idempotent (s : State) (x : Name) :
    (fun y => (s.dead y ∨ y = x) ∨ y = x) = (fun y => s.dead y ∨ y = x) := by
  funext y
  apply propext
  constructor
  · rintro ((dead | same) | same)
    · exact Or.inl dead
    · exact Or.inr same
    · exact Or.inr same
  · exact Or.inl

structure Physical (s : State) where
  present : Names
  put : Names
  delete : ∀ x, put x → ¬ present x → s.granted x

theorem live_roots_present {s : State} (inv : s.inv) (store : Physical s) {x : Name}
    (reachable : s.reach x) (written : store.put x) : store.present x := by
  classical
  apply Classical.byContradiction
  intro absent
  exact inv.1 x reachable (Or.inl (store.delete x written absent))

theorem granted_monotone {before after : State} (step : Step before after) :
    Subset before.granted after.granted := by
  classical
  obtain ⟨epoch, op, success⟩ := step
  have drafted := (apply_sound success).2.2
  intro x previous
  cases op <;> simp only [draft] at drafted
  all_goals repeat (first | contradiction | split at drafted)
  all_goals
    cases drafted <;> (first | exact previous | exact Or.inl previous)

theorem granted_never_rereferenced {before after : State} {x : Name}
    (next : Step before after) (previously : before.granted x) : ¬ after.reach x := by
  intro reachable
  exact (step_preserves_inv next).1 x reachable (Or.inl (granted_monotone next x previously))

private theorem retain_subset {s : State} {owner : Owner} {id : RootId} {target : Target}
    (covered : Subset (s.expand target) s.reach) :
    Subset ({ s with roots := put id (some ⟨owner, target⟩) s.roots } : State).reach s.reach := by
  apply closure_least
  · intro x seed
    rcases seed with head | alloc | ⟨rootId, root, ⟨rootValue, ownerActive, rootActive⟩, mem⟩
    · exact .seed (Or.inl head)
    · exact .seed (Or.inr (Or.inl alloc))
    · change put id (some ⟨owner, target⟩) s.roots rootId = some root at rootValue
      by_cases same : rootId = id
      · subst rootId
        simp at rootValue
        subst root
        exact covered _ mem
      · have value : s.roots rootId = some root := by simpa [put, same] using rootValue
        exact .seed (Or.inr (Or.inr ⟨rootId, root, ⟨value, ownerActive, rootActive⟩, mem⟩))
  · intro _ _ reach edge
    exact .edge reach edge

theorem held_targets_admit (s : State) (owner : Owner) (id : RootId) (target : Target)
    (epoch : Option Epoch) (legal : s.inv) (ownerActive : s.ended owner = none)
    (fresh : s.roots id = none) (unused : s.released id = none) (valid : target.valid s)
    (underWriter : (Op.retain owner id target).fenced s epoch = false)
    (recovery : recoveryOwner owner = true → completeRecovery s target)
    (covered : Subset (s.expand target) s.reach) :
    apply s epoch (.retain owner id target) =
      .ok { s with roots := put id (some ⟨owner, target⟩) s.roots } := by
  classical
  let next : State := { s with roots := put id (some ⟨owner, target⟩) s.roots }
  have closed : next.inv := by
    refine ⟨?_, ?_, legal.2.2⟩
    · intro x reached
      exact legal.1 x (retain_subset covered x reached)
    · intro p positive trimmed reached
      exact legal.2.1 p positive trimmed (retain_subset covered _ reached)
  have keeps : s.recovery → next.recovery := by
    rintro ⟨rootId, root, checkpoint, ⟨value, ownerActive, rootActive⟩, recovery, closure⟩
    have ne : rootId ≠ id := by
      intro same
      subst rootId
      rw [fresh] at value
      contradiction
    exact ⟨rootId, root, checkpoint, ⟨by simpa [next, put, ne] using value, ownerActive, rootActive⟩, recovery, closure⟩
  have complete : (recoveryOwner owner && !decide (completeRecovery s target)) = false := by
    cases h : recoveryOwner owner
    · rfl
    · simp [recovery h]
  apply apply_of_draft underWriter _ closed keeps
  simp [draft, ownerActive, fresh, unused, valid, complete, next]

end RTDB.Reclaim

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

end RTDB.Reclaim.Provider
