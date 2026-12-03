import RTDB.System.Sim.Oracles.Durable

set_option autoImplicit false

namespace RTDB.System.Sim

structure SegmentEnsemble where
  segment : Nat
  members : List KeeperCopy

structure RosterImpact where
  before : List SegmentEnsemble
  after : List SegmentEnsemble

private def sameEnsemble (before after : SegmentEnsemble) : Prop :=
  before.segment = after.segment ∧ before.members ≠ [] ∧ (before.members.map KeeperCopy.keeper).Nodup ∧
  (after.members.map KeeperCopy.keeper).Nodup ∧
  (∀ keeper ∈ before.members, keeper ∈ after.members) ∧
  ∀ keeper ∈ after.members, keeper ∈ before.members

private instance (before after : SegmentEnsemble) : Decidable (sameEnsemble before after) := by
  unfold sameEnsemble
  infer_instance

private def uniqueSegments (change : RosterImpact) : Prop :=
  (change.before.map SegmentEnsemble.segment).Nodup ∧ (change.after.map SegmentEnsemble.segment).Nodup

private instance (change : RosterImpact) : Decidable (uniqueSegments change) := by
  unfold uniqueSegments
  infer_instance

def stableEnsembles : Oracle (List RosterImpact) where
  name := .keepers
  Holds := fun trace => ∀ change ∈ trace, uniqueSegments change ∧
    ∀ before ∈ change.before, ∃ after ∈ change.after, sameEnsemble before after
  check := fun trace => trace.all fun change => decide (uniqueSegments change) &&
    change.before.all (fun before => change.after.any fun after => decide (sameEnsemble before after))
  decides := by
    intro trace
    simp only [Bool.and_eq_true, List.all_eq_true, List.any_eq_true, decide_eq_true_eq]
  antecedent := fun trace => trace.any fun change => !change.before.isEmpty

private def original : SegmentEnsemble := ⟨7, [⟨1, "a"⟩, ⟨2, "b"⟩, ⟨3, "c"⟩]⟩
private def replacement : SegmentEnsemble := ⟨8, [⟨1, "a"⟩, ⟨2, "b"⟩, ⟨4, "c"⟩]⟩

example : stableEnsembles.check [⟨[original], [replacement, { original with members := original.members.reverse }]⟩]
    = true := by decide

theorem live_ensemble_change_rejected : stableEnsembles.check
    [⟨[original], [{ replacement with segment := original.segment }]⟩] = false := by decide

theorem missing_live_ensemble_rejected : stableEnsembles.check [⟨[original], [replacement]⟩] = false := by decide

example : stableEnsembles.check [⟨[original], [original, { replacement with segment := original.segment }]⟩]
    = false := by decide

end RTDB.System.Sim
