import RTDB.Core.History
import RTDB.System.Sim.Oracle

set_option autoImplicit false

namespace RTDB.System.Sim

open RTDB.Core (Cut Digest Incarnation)

structure CommittedCoordinate where
  cut : Cut
  digest : Digest
  deriving DecidableEq

structure PlacementEntry where
  before : CommittedCoordinate
  after : Option CommittedCoordinate

inductive PlacementContinuation where
  | causal (token : Cut) (resumed : Option Cut)
  | cursor (snapshot : Cut) (resumed : Option Cut)

structure PlacementObservation where
  before : Incarnation
  after : Incarnation
  entries : List PlacementEntry
  continuations : List PlacementContinuation

private def entryPreserved (incarnation : Incarnation) (entry : PlacementEntry) : Prop :=
  entry.before.cut.incarnation = incarnation ∧ entry.after = some entry.before

private instance (incarnation : Incarnation) (entry : PlacementEntry) :
    Decidable (entryPreserved incarnation entry) := by
  unfold entryPreserved
  infer_instance

private def continuationPreserved (incarnation : Incarnation) : PlacementContinuation → Prop
  | .causal token (some resumed) =>
    token.incarnation = incarnation ∧ resumed.incarnation = incarnation ∧ token.through ≤ resumed.through
  | .cursor snapshot (some resumed) => snapshot.incarnation = incarnation ∧ resumed = snapshot
  | .causal _ none | .cursor _ none => False

private instance (incarnation : Incarnation) (continuation : PlacementContinuation) :
    Decidable (continuationPreserved incarnation continuation) := by
  cases continuation <;> rename_i resumed <;> cases resumed <;> unfold continuationPreserved <;> infer_instance

def placementIdentity : Oracle (List PlacementObservation) where
  name := .identity
  Holds := fun trace => ∀ placement ∈ trace,
    placement.after = placement.before ∧
    (∀ entry ∈ placement.entries, entryPreserved placement.before entry) ∧
    (∀ continuation ∈ placement.continuations, continuationPreserved placement.before continuation)
  check := fun trace => trace.all fun placement =>
    decide (placement.after = placement.before) &&
    (placement.entries.all (fun entry => decide (entryPreserved placement.before entry)) &&
     placement.continuations.all (fun continuation => decide (continuationPreserved placement.before continuation)))
  decides := by
    intro trace
    simp only [List.all_eq_true, Bool.and_eq_true, decide_eq_true_eq]
  antecedent := fun trace => trace.any fun placement =>
    !placement.entries.isEmpty && !placement.continuations.isEmpty

private def database : Incarnation := ⟨Vector.replicate 32 1⟩
private def prior : CommittedCoordinate := ⟨⟨database, 7⟩, Vector.replicate 32 2⟩
private def placement : PlacementObservation :=
  ⟨database, database, [⟨prior, some prior⟩], [.causal prior.cut (some ⟨database, 9⟩), .cursor prior.cut (some prior.cut)]⟩

example : placementIdentity.check [placement] = true := by decide

theorem replacement_incarnation_rejected :
    placementIdentity.check [{ placement with after := ⟨Vector.replicate 32 3⟩ }] = false := by decide

theorem relocated_commit_rejected :
    placementIdentity.check [{ placement with entries := [⟨prior, some { prior with cut := ⟨database, 8⟩ }⟩] }] =
      false := by decide

theorem changed_commit_digest_rejected :
    placementIdentity.check [{ placement with entries := [⟨prior, some { prior with digest := Vector.replicate 32 3 }⟩] }] =
      false := by decide

theorem missing_committed_entry_rejected :
    placementIdentity.check [{ placement with entries := [⟨prior, none⟩] }] = false := by decide

theorem lost_placement_token_rejected :
    placementIdentity.check [{ placement with continuations := [.causal prior.cut none] }] = false := by decide

theorem moved_cursor_snapshot_rejected :
    placementIdentity.check [{ placement with continuations := [.cursor prior.cut (some ⟨database, 9⟩)] }] =
      false := by decide

end RTDB.System.Sim
