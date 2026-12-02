import RTDB.Reclaim.Policy

namespace RTDB.Reclaim.Refines.Multi

structure Retained where
  edges : EdgeRel
  roots : Names

def Retained.reach (retained : Retained) : Names := Reach retained.edges retained.roots

theorem multi_refines {retained : Retained} {ledger : State}
    (edges : ∀ x y, retained.edges x y ↔ ledger.edges x y)
    (roots : ∀ x, retained.roots x ↔ ledger.seeds x) (x : Name) :
    retained.reach x ↔ ledger.reach x := by
  constructor
  · exact closure_mono (fun a b h => (edges a b).mp h) (fun a h => (roots a).mp h) _
  · exact closure_mono (fun a b h => (edges a b).mpr h) (fun a h => (roots a).mpr h) _

theorem epoch_rule_overapprox {retained : Retained} {allocationRoots upper : Names}
    (roots : Subset retained.roots upper) (inflight : Subset allocationRoots upper) :
    Subset (Reach retained.edges (fun x => retained.roots x ∨ allocationRoots x))
      (Reach retained.edges upper) :=
  closure_mono (fun _ _ h => h) (fun x h => h.elim (roots x) (inflight x))

end RTDB.Reclaim.Refines.Multi
