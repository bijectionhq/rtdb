import RTDB.Reclaim.State

namespace RTDB.Reclaim

def State.forkSeeds (s : State) : Names := fun x =>
  ∃ id root child, s.live id root ∧ root.owner = .fork child ∧ s.expand root.target x

def State.disposalReach (s : State) : Names := Reach s.edges s.forkSeeds

theorem disposal_reach_subset (s : State) : Subset s.disposalReach s.reach := by
  apply closure_mono (fun _ _ h => h)
  rintro x ⟨id, root, _, live, _, covered⟩
  exact Or.inr (Or.inr ⟨id, root, live, covered⟩)

theorem disposal_preserves_fork {s : State} {id : RootId} {root : Root} {child : Incarnation}
    (live : s.live id root) (fork : root.owner = .fork child) :
    Subset (Reach s.edges (s.expand root.target)) s.disposalReach :=
  closure_mono (fun _ _ h => h) (fun _ covered => ⟨id, root, child, live, fork, covered⟩)

theorem disposal_safe {s : State} (safe : s.safe) (x : Name) :
    s.disposalReach x → ¬ s.closed x :=
  fun reachable => safe x (disposal_reach_subset s x reachable)

theorem disposal_after_final_fork {s : State}
    (noForks : ∀ id root child, s.live id root → root.owner ≠ .fork child) :
    ∀ x, ¬ s.disposalReach x := by
  intro x reachable
  induction reachable with
  | seed member =>
    obtain ⟨id, root, child, live, owner, _⟩ := member
    exact noForks id root child live owner
  | edge _ _ ih => exact ih

end RTDB.Reclaim
