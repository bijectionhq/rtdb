import RTDB.Reclaim.Graph

namespace RTDB.Reclaim.Collection

def collect (edges : EdgeRel) (remaining stored candidates : Names) : Names := fun x =>
  stored x ∧ ¬ (candidates x ∧ ¬ Reach edges remaining x)

theorem surviving_references {edges : EdgeRel} {prior remaining stored candidates : Names}
    (healthy : Subset (Reach edges prior) stored) (detached : Subset remaining prior) :
    Subset (Reach edges remaining) (collect edges remaining stored candidates) := by
  intro x reachable
  have priorReach := closure_mono (fun _ _ h => h) detached x reachable
  exact ⟨healthy x priorReach, fun removal => removal.2 reachable⟩

theorem shared_object_survives {edges : EdgeRel} {remaining stored candidates : Names}
    {member object : Name} (retained : remaining member) (uses : edges member object)
    (present : stored object) : collect edges remaining stored candidates object :=
  ⟨present, fun removal => removal.2 (.edge (.seed retained) uses)⟩

theorem first_removal_is_insufficient {edges : EdgeRel} {remaining stored removed : Names}
    {member object : Name} (retained : remaining member) (uses : edges member object)
    (candidate : removed object) :
    ¬ Subset (Reach edges remaining) (fun x => stored x ∧ ¬ removed x) := by
  intro preserve
  exact (preserve object (.edge (.seed retained) uses)).2 candidate

end RTDB.Reclaim.Collection
