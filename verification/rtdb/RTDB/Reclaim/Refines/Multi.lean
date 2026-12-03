import RTDB.Reclaim.HostedTrieRelease
import RTDB.Reclaim.Policy
import RTDB.Reclaim.ReferenceManifest
import RTDB.Reclaim.ReferenceRevision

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

def manifestRoots {Owner : Type} (references : ReferenceManifest.References Name Owner) : Names :=
  fun name => ∃ owner, references name owner

theorem withdraw_manifest_reach {Owner : Type} (edges : EdgeRel)
    (current requested : ReferenceManifest.References Name Owner) :
    Subset (Reach edges (manifestRoots (ReferenceManifest.withdraw current requested)))
      (Reach edges (manifestRoots current)) := by
  apply closure_mono (fun _ _ h => h)
  rintro name ⟨owner, retained⟩
  exact ⟨owner, ReferenceManifest.a_withdrawal_cannot_add_a_reference current requested name owner retained⟩

theorem untouched_manifest_reference_reaches_dependency {Owner : Type} {edges : EdgeRel}
    {current requested : ReferenceManifest.References Name Owner} {name child : Name} {owner : Owner}
    (reference : current name owner) (untouched : ¬ requested name owner) (edge : edges name child) :
    Reach edges (manifestRoots (ReferenceManifest.withdraw current requested)) child := by
  have retained := (ReferenceManifest.another_owner_is_preserved current requested name owner untouched).mpr reference
  exact .edge (.seed ⟨owner, retained⟩) edge

def publicationRoots {Referrer : Type} (roots : Referrer → Names) (referrers : List Referrer) : Names :=
  fun name => ∃ referrer ∈ referrers, roots referrer name

theorem unchanged_revision_preserves_reach {Id : Type} (edges : EdgeRel) (roots : Id → Names)
    (initial : ReferenceRevision.State Id) (events : List (ReferenceRevision.Event Id))
    (current : ReferenceRevision.Current initial.revision (ReferenceRevision.run initial events)) :
    Reach edges (publicationRoots roots (ReferenceRevision.run initial events).referrers) =
      Reach edges (publicationRoots roots initial.referrers) := by
  rw [ReferenceRevision.an_unchanged_cut_preserves_the_reference_inventory initial events current]

theorem unfinished_hosted_plan_blocks_grant {plan : HostedTrieRelease.State}
    {files : List Nat} {ledger : State} {file : Nat} (nameOf : Nat → Name)
    (history : HostedTrieRelease.History files plan) (remaining : file ∈ plan.remaining)
    (hold : ∀ id ∈ plan.remaining, ledger.seeds (nameOf id)) :
    plan.pending = true ∧ ¬ ledger.grantable (nameOf file) := by
  have recoverable := (HostedTrieRelease.every_history_preserves_release_authority_and_plan history).2.1
  have unfinished : plan.remaining ≠ [] := by
    intro empty
    simp [empty] at remaining
  exact ⟨recoverable unfinished, fun grantable => grantable.2.1 (.seed (hold file remaining))⟩

theorem queued_hosted_release_has_receipt_and_floor {plan : HostedTrieRelease.State}
    {files : List Nat} {file : Nat} (history : HostedTrieRelease.History files plan)
    (queued : file ∈ plan.released) : plan.receipt = true ∧ plan.floor = true := by
  apply (HostedTrieRelease.every_history_preserves_release_authority_and_plan history).1
  intro empty
  simp [empty] at queued

end RTDB.Reclaim.Refines.Multi
