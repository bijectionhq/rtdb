import Std
import RTDB.Serve.RestorableFloor

namespace RTDB.Erase.ReverseBirth

structure BirthEdge where
  owner : Nat
  child : Nat
  catalog : List Nat
  hasBirth : Bool

inductive Replaces (patch : Nat → Nat → Prop) : Nat → Nat → Prop where
  | same (key : Nat) : Replaces patch key key
  | via {old next candidate : Nat} :
      patch old next → Replaces patch next candidate → Replaces patch old candidate

def shares (patch : Nat → Nat → Prop) (edge : BirthEdge) (candidate : Nat) : Prop :=
  ∃ original ∈ edge.catalog, Replaces patch original candidate

inductive Probe (edges : List BirthEdge) (patch : Nat → Nat → Prop) (candidate : Nat) :
    Nat → Nat → Prop where
  | down (edge : BirthEdge) :
      edge ∈ edges → edge.hasBirth = true → shares patch edge candidate →
        Probe edges patch candidate edge.owner edge.child
  | up (edge : BirthEdge) :
      edge ∈ edges → edge.hasBirth = true → shares patch edge candidate →
        Probe edges patch candidate edge.child edge.owner

theorem Probe.reverse {edges : List BirthEdge} {patch : Nat → Nat → Prop}
    {candidate from to : Nat} (probe : Probe edges patch candidate from to) :
    Probe edges patch candidate to from := by
  cases probe with
  | down edge indexed live shared => exact .up edge indexed live shared
  | up edge indexed live shared => exact .down edge indexed live shared

inductive ProbePath (edges : List BirthEdge) (patch : Nat → Nat → Prop) (candidate : Nat) :
    Nat → Nat → Prop where
  | here (database : Nat) : ProbePath edges patch candidate database database
  | step {from next to : Nat} : Probe edges patch candidate from next →
      ProbePath edges patch candidate next to → ProbePath edges patch candidate from to

theorem ProbePath.append {edges : List BirthEdge} {patch : Nat → Nat → Prop}
    {candidate from middle to : Nat} (first : ProbePath edges patch candidate from middle) :
    ProbePath edges patch candidate middle to → ProbePath edges patch candidate from to := by
  induction first with
  | here _ =>
    intro last
    exact last
  | step hop _ ih =>
    intro last
    exact .step hop (ih last)

theorem ProbePath.reverse {edges : List BirthEdge} {patch : Nat → Nat → Prop}
    {candidate from to : Nat} (path : ProbePath edges patch candidate from to) :
    ProbePath edges patch candidate to from := by
  induction path with
  | here database => exact .here database
  | step hop _ ih => exact ih.append (.step hop.reverse (.here _))

inductive CurrentReach (edges : List BirthEdge) (patch : Nat → Nat → Prop)
    (origin : Nat → Nat) : Nat → Nat → Prop where
  | published (key : Nat) : CurrentReach edges patch origin (origin key) key
  | inherited (edge : BirthEdge) {key : Nat} :
      edge ∈ edges → edge.hasBirth = true → key ∈ edge.catalog →
      CurrentReach edges patch origin edge.owner key →
        CurrentReach edges patch origin edge.child key
  | replaced {database old next : Nat} :
      CurrentReach edges patch origin database old → patch old next → origin old = origin next →
        CurrentReach edges patch origin database next

theorem a_reachable_object_has_a_path_from_its_origin
    {edges : List BirthEdge} {patch : Nat → Nat → Prop} {origin : Nat → Nat} {database key : Nat}
    (reached : CurrentReach edges patch origin database key) :
    ∀ candidate, Replaces patch key candidate → ProbePath edges patch candidate (origin key) database := by
  induction reached with
  | published original =>
    intro candidate chain
    exact .here (origin original)
  | inherited edge indexed live member _ ih =>
    intro candidate chain
    exact (ih candidate chain).append (.step (.down edge indexed live ⟨_, member, chain⟩) (.here edge.child))
  | replaced _ replacement sameOrigin ih =>
    intro candidate chain
    rw [← sameOrigin]
    exact ih candidate (.via replacement chain)

theorem current_roots_share_only_through_birth_catalogs_reaching_the_candidate_or_its_predecessor
    {edges : List BirthEdge} {patch : Nat → Nat → Prop} {origin : Nat → Nat}
    {first other candidate : Nat}
    (left : CurrentReach edges patch origin first candidate)
    (right : CurrentReach edges patch origin other candidate) :
    ProbePath edges patch candidate first other := by
  have fromOriginLeft := a_reachable_object_has_a_path_from_its_origin left candidate (.same candidate)
  have fromOriginRight := a_reachable_object_has_a_path_from_its_origin right candidate (.same candidate)
  exact fromOriginLeft.reverse.append fromOriginRight

theorem an_outside_reader_has_the_same_probed_path
    {edges : List BirthEdge} {patch : Nat → Nat → Prop} {origin : Nat → Nat}
    {issuer candidate : Nat} {inside : List Nat}
    (issued : CurrentReach edges patch origin issuer candidate)
    (shared : ∃ reader, reader ∉ inside ∧ CurrentReach edges patch origin reader candidate) :
    ∃ reader, reader ∉ inside ∧ ProbePath edges patch candidate issuer reader := by
  obtain ⟨reader, outside, reads⟩ := shared
  exact ⟨reader, outside,
    current_roots_share_only_through_birth_catalogs_reaching_the_candidate_or_its_predecessor issued reads⟩

def collectionAllowed (eligible : Bool) (reader : Except Error (Option Nat))
    (lastCheck : Except Error Bool) : Except Error Bool := do
  if !eligible then return false
  if (← reader).isSome then return false
  lastCheck

theorem a_collection_effect_requires_a_clear_reach_check_and_path_guard
    {eligible : Bool} {reader : Except Error (Option Nat)} {lastCheck : Except Error Bool}
    (allowed : collectionAllowed eligible reader lastCheck = .ok true) :
    eligible = true ∧ reader = .ok none ∧ lastCheck = .ok true := by
  cases eligible with
  | false => simp [collectionAllowed] at allowed
  | true =>
    cases reader with
    | error _ => simp [collectionAllowed] at allowed
    | ok owner =>
      cases owner with
      | none => exact ⟨rfl, rfl, by simpa [collectionAllowed] using allowed⟩
      | some _ => simp [collectionAllowed] at allowed

theorem a_failed_reach_read_propagates_before_the_effect (error : Error) (lastCheck : Except Error Bool) :
    collectionAllowed true (.error error) lastCheck = .error error := rfl

theorem a_failed_root_or_keyring_check_propagates_before_the_effect (error : Error) :
    collectionAllowed true (.ok none) (.error error) = .error error := rfl

def inheritedBirth (predecessor : BirthEdge) (successor : Nat) : BirthEdge :=
  { predecessor with child := successor, hasBirth := true }

theorem an_unflushed_loss_successor_probes_the_original_catalog_owner
    (predecessor : BirthEdge) (successor : Nat) (patch : Nat → Nat → Prop) (candidate : Nat) :
    (inheritedBirth predecessor successor).owner = predecessor.owner ∧
      (shares patch (inheritedBirth predecessor successor) candidate ↔ shares patch predecessor candidate) :=
  ⟨rfl, Iff.rfl⟩

def forgetBirth (edge : BirthEdge) (children openEdges : Nat) : Option BirthEdge :=
  if children = 0 ∧ openEdges = 0 then some { edge with hasBirth := false } else none

theorem a_reverse_reference_stays_live_until_its_child_edges_leave
    (edge : BirthEdge) (children openEdges : Nat) (live : children ≠ 0 ∨ openEdges ≠ 0) :
    forgetBirth edge children openEdges = none := by
  rcases live with childrenRemain | edgesRemain <;> simp [forgetBirth, *]

theorem a_forgotten_birth_cannot_qualify_an_outgoing_reference
    (edge forgotten : BirthEdge) (children openEdges : Nat)
    (removed : forgetBirth edge children openEdges = some forgotten) :
    children = 0 ∧ openEdges = 0 ∧ forgotten.hasBirth = false := by
  by_cases leaf : children = 0 ∧ openEdges = 0
  · have same : { edge with hasBirth := false } = forgotten := by simpa [forgetBirth, leaf] using removed
    exact ⟨leaf.1, leaf.2, by rw [← same]⟩
  · simp [forgetBirth, leaf] at removed

structure BirthEvidence where
  segment : Option Nat
  archive : Option Nat
  scopedHead : Option Nat

def keepBirthBatch (evidence : BirthEvidence) : BirthEvidence :=
  { evidence with archive := evidence.archive.or evidence.segment }

theorem the_archived_birth_batch_survives_segment_key_drop (batch : Nat) (head : Option Nat) :
    { keepBirthBatch ⟨some batch, none, head⟩ with segment := none }.archive = some batch := rfl

open RTDB.Serve.RestorableFloor in
def collectBirthPack (database last : Nat) (observed : FloorObservation) (disposed : Bool)
    (evidence : BirthEvidence) : BirthEvidence :=
  if collectablePack database observed disposed ⟨database, last, true⟩ then
    { evidence with archive := none }
  else evidence

open RTDB.Serve.RestorableFloor in
theorem collecting_a_birth_pack_does_not_change_scoped_birth_evidence (database last : Nat)
    (observed : FloorObservation) (disposed : Bool) (evidence : BirthEvidence) :
    (collectBirthPack database last observed disposed evidence).scopedHead = evidence.scopedHead := by
  unfold collectBirthPack
  split <;> rfl

open RTDB.Serve.RestorableFloor in
theorem an_eligible_birth_pack_can_be_collected_with_its_scoped_proof_intact (database last : Nat)
    (observed : FloorObservation) (disposed : Bool) (evidence : BirthEvidence)
    (collectable : collectablePack database observed disposed ⟨database, last, true⟩ = true) :
    (collectBirthPack database last observed disposed evidence).archive = none ∧
      (collectBirthPack database last observed disposed evidence).scopedHead = evidence.scopedHead := by
  simp [collectBirthPack, collectable]

end RTDB.Erase.ReverseBirth
