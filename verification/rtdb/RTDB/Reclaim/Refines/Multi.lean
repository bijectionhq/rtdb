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

def publicationAfter (covered : Option Position) (position : Position) : Prop :=
  match covered with
  | none => True
  | some through => through < position

def retainedPublications (covered : Option Position) (published : Position → Names) : Names :=
  fun file => ∃ position, published position file ∧ publicationAfter covered position

def publicationWalkSeeds (walked : Option (Position × Name)) (published : Position → Names) : Names :=
  fun file =>
    (∃ observed, walked = some observed ∧ file = observed.2) ∨
    retainedPublications (walked.map Prod.fst) published file

theorem publication_handoff_preserves_live_files {edges : EdgeRel}
    {walked : Option (Position × Name)} {published : Position → Names} {live : Names}
    (complete : ∀ observed, walked = some observed → ∀ position, position ≤ observed.1 →
      ∀ file, published position file → live file → Reach edges (· = observed.2) file) :
    Subset (fun file => live file ∧ ∃ position, published position file)
      (Reach edges (publicationWalkSeeds walked published)) := by
  rintro file ⟨required, position, recorded⟩
  cases walked with
  | none => exact .seed (Or.inr ⟨position, recorded, trivial⟩)
  | some observed =>
    by_cases covered : position ≤ observed.1
    · exact closure_mono (fun _ _ edge => edge)
        (fun _ root => Or.inl ⟨observed, rfl, root⟩) _
        (complete observed rfl position covered file recorded required)
    · exact .seed (Or.inr ⟨position, recorded, Nat.lt_of_not_ge covered⟩)

theorem observed_settlement_preserves_publication_seeds
    {walked : Option (Position × Name)} {settled : Option Position} {published : Position → Names}
    (readsAfter : ∀ through, settled = some through →
      ∃ observed, walked = some observed ∧ through ≤ observed.1) :
    publicationWalkSeeds walked (fun position file => published position file ∧ publicationAfter settled position) =
      publicationWalkSeeds walked published := by
  funext file
  apply propext
  constructor
  · intro retained
    rcases retained with root | ⟨position, ⟨recorded, _⟩, pending⟩
    · exact Or.inl root
    · exact Or.inr ⟨position, recorded, pending⟩
  · intro retained
    rcases retained with root | ⟨position, recorded, pending⟩
    · exact Or.inl root
    · refine Or.inr ⟨position, ⟨recorded, ?_⟩, pending⟩
      cases settled with
      | none => trivial
      | some through =>
        obtain ⟨observed, exactWalk, covers⟩ := readsAfter through rfl
        rw [exactWalk] at pending
        exact Nat.lt_of_le_of_lt covers pending

theorem unwitnessed_publication_cut_loses_file {root file : Name} (distinct : file ≠ root) :
    let published : Position → Names := fun position name => position = 1 ∧ name = file
    Reach (fun _ _ => False) (publicationWalkSeeds (some (0, root)) published) file ∧
      ¬ Reach (fun _ _ => False)
        (publicationWalkSeeds (some (0, root))
          (fun position name => published position name ∧ publicationAfter (some 1) position)) file := by
  refine ⟨.seed (Or.inr ⟨1, ⟨rfl, rfl⟩, Nat.zero_lt_succ 0⟩), ?_⟩
  intro reached
  cases reached with
  | seed member =>
    rcases member with ⟨observed, recordedRoot, same⟩ | ⟨position, ⟨⟨publishedAt, _⟩, after⟩, _⟩
    · have equality := Option.some.inj recordedRoot
      subst observed
      exact distinct same
    · subst position
      exact Nat.lt_irrefl 1 after
  | edge _ impossible => exact impossible

theorem matching_position_does_not_authorize_retirement {planned current file : Name}
    (differentRoot : planned ≠ current) (differentFile : file ≠ planned) :
    let announced : Position → Name → Prop := fun position root => position = 1 ∧ root = current
    let edges : EdgeRel := fun root child => root = current ∧ child = file
    (∃ root, announced 1 root) ∧ ¬ announced 1 planned ∧
      ¬ Reach edges (· = planned) file ∧ Reach edges (· = current) file := by
  refine ⟨⟨current, rfl, rfl⟩, fun recorded => differentRoot recorded.2, ?_,
    .edge (.seed rfl) ⟨rfl, rfl⟩⟩
  intro reached
  have onlyPlanned : Subset (Reach (fun root child => root = current ∧ child = file) (· = planned))
      (· = planned) := by
    refine closure_least (edges := fun root child => root = current ∧ child = file)
      (seed := (· = planned)) (closed := (· = planned)) (fun _ source => source) ?_
    intro root _ source edge
    exact False.elim (differentRoot (source.symm.trans edge.1))
  exact differentFile (onlyPlanned file reached)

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
