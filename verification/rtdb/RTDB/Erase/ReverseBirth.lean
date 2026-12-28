import Std
import RTDB.Reclaim.RestorableFloor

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
    {candidate «from» to : Nat} (probe : Probe edges patch candidate «from» to) :
    Probe edges patch candidate to «from» := by
  cases probe with
  | down edge indexed live shared => exact .up edge indexed live shared
  | up edge indexed live shared => exact .down edge indexed live shared

inductive ProbePath (edges : List BirthEdge) (patch : Nat → Nat → Prop) (candidate : Nat) :
    Nat → Nat → Prop where
  | here (database : Nat) : ProbePath edges patch candidate database database
  | step {«from» next to : Nat} : Probe edges patch candidate «from» next →
      ProbePath edges patch candidate next to → ProbePath edges patch candidate «from» to

theorem ProbePath.append {edges : List BirthEdge} {patch : Nat → Nat → Prop}
    {candidate «from» middle to : Nat} (first : ProbePath edges patch candidate «from» middle) :
    ProbePath edges patch candidate middle to → ProbePath edges patch candidate «from» to := by
  induction first with
  | here _ =>
    intro last
    exact last
  | step hop _ ih =>
    intro last
    exact .step hop (ih last)

theorem ProbePath.reverse {edges : List BirthEdge} {patch : Nat → Nat → Prop}
    {candidate «from» to : Nat} (path : ProbePath edges patch candidate «from» to) :
    ProbePath edges patch candidate to «from» := by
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
  | false =>
    change Except.ok false = Except.ok true at allowed
    cases allowed
  | true =>
    cases reader with
    | error error =>
      change Except.error error = Except.ok true at allowed
      cases allowed
    | ok owner =>
      cases owner with
      | none => exact ⟨rfl, rfl, allowed⟩
      | some _ =>
        change Except.ok false = Except.ok true at allowed
        cases allowed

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

/-! Phase two of a disposed fork leaf (`reclaim/src/birth_release.rs` `BirthReleaseCheck`, `reclaim/src/reach.rs` `kept_answered_by_owner`;
`erasure/src/passes/collection.rs` `collect_disposal`, `certified_leaf_birth_release`, `answered_by_owner`). Phase one
deletes what no other member reads. Phase two decides when the leaf may be swept and `forget_ended` may release its
incoming birth reference, although records of it still name objects that others read.

The birth catalog is no witness for that. Its pages go once no root names them, which is before the leaf goes. The
owner of the catalog is asked instead: a current root of it names the object, or an open retirement record of it owes the
removal. -/

structure BirthReleaseCheck where
  certifiedDisposal : Bool
  hasLineageHolds : Bool
  hasPendingRegistry : Bool
  hasIncomingBirth : Bool

def BirthReleaseCheck.ready (check : BirthReleaseCheck) : Bool :=
  check.certifiedDisposal && !check.hasLineageHolds && !check.hasPendingRegistry && check.hasIncomingBirth

theorem a_birth_release_is_ready_iff_a_certified_leaf_without_holds_or_registry_has_its_birth
    (check : BirthReleaseCheck) :
    check.ready = true ↔
      check.certifiedDisposal = true ∧ check.hasLineageHolds = false ∧
        check.hasPendingRegistry = false ∧ check.hasIncomingBirth = true := by
  cases check with
  | mk certified holds registry birth =>
    cases certified <;> cases holds <;> cases registry <;> cases birth <;> decide

/-- `kept_answered_by_owner`: every kept key is among the answers of the owner. -/
def keptAnswered (answers kept : List Nat) : Bool := kept.all fun key => decide (key ∈ answers)

theorem every_kept_key_is_answered {answers kept : List Nat} (covered : keptAnswered answers kept = true) :
    ∀ key ∈ kept, key ∈ answers := by
  intro key member
  exact of_decide_eq_true (List.all_eq_true.mp covered key member)

/-- What the walk of the owner's roots, and then of its records, names of `wanted`. A walk that stopped early or met a gap
names less, and never more. -/
def ownerAnswers (wanted roots records : List Nat) : List Nat :=
  (roots ++ records).filter fun key => decide (key ∈ wanted)

theorem owner_answer_witnesses {wanted roots records : List Nat}
    (covered : keptAnswered (ownerAnswers wanted roots records) wanted = true) :
    ∀ key ∈ wanted, key ∈ roots ∨ key ∈ records := by
  intro key member
  exact List.mem_append.mp (List.mem_filter.mp (every_kept_key_is_answered covered key member)).1

/-- At the permanent admission boundary a fresh miss can leave the
pending set only after payment. A lost erase reply still owes review. -/
def keptOf (stored : Nat → Bool) (recorded : List Nat) : List Nat :=
  recorded.filter stored

def reviewPending (current : BirthReleaseCheck) (stored settled : Nat → Bool)
    (recorded : List Nat) (covered : Except Unit Bool) : Except Unit Bool :=
  if current.ready && recorded.all (fun key => stored key || settled key) then covered
  else .ok false

theorem missing_unpaid_blocks (current : BirthReleaseCheck) (stored settled : Nat → Bool)
    (recorded : List Nat) (covered : Except Unit Bool)
    (release : reviewPending current stored settled recorded covered = .ok true) :
    current.ready = true ∧ covered = .ok true ∧
      ∀ key ∈ recorded, key ∈ keptOf stored recorded ∨ settled key = true := by
  unfold reviewPending at release
  split at release
  · rename_i admitted
    obtain ⟨ready, paid⟩ := Bool.and_eq_true_iff.mp admitted
    refine ⟨ready, release, ?_⟩
    intro key named
    rcases Bool.or_eq_true_iff.mp (List.all_eq_true.mp paid key named) with present | done
    · exact .inl (List.mem_filter.mpr ⟨named, present⟩)
    · exact .inr done
  · cases release

theorem late_reader_blocks (stored settled : Nat → Bool) (recorded : List Nat) :
    reviewPending ⟨true, true, false, true⟩ stored settled recorded (.ok true) = .ok false := by
  simp [reviewPending, BirthReleaseCheck.ready]

/-- `certified_leaf_birth_release`: refuses unless `ready`; otherwise re-settles the pending records under the
certified disposal (`retry`), releases when none remain pending, and else answers `kept_answered_by_owner`. -/
def leafBirthRelease {Error : Type} (check : BirthReleaseCheck) (retry : Except Error Nat)
    (covered : Except Error Bool) : Except Error Bool :=
  if check.ready then
    match retry with
    | .error error => .error error
    | .ok 0 => .ok true
    | .ok (_ + 1) => covered
  else .ok false

theorem pending_birth_custody (initial current : BirthReleaseCheck)
    (stored settled : Nat → Bool) (recorded roots records : List Nat) (remaining : Nat)
    (released : leafBirthRelease initial (.ok (remaining + 1))
      (reviewPending current stored settled recorded
        (.ok (keptAnswered (ownerAnswers (keptOf stored recorded) roots records) (keptOf stored recorded)))) = .ok true) :
    initial.ready = true ∧ current.ready = true ∧
      ∀ key ∈ recorded, settled key = true ∨ key ∈ roots ∨ key ∈ records := by
  unfold leafBirthRelease at released
  split at released
  · rename_i ready
    obtain ⟨fresh, hits, paid⟩ := missing_unpaid_blocks current stored settled recorded _ released
    simp only [Except.ok.injEq] at hits
    refine ⟨ready, fresh, ?_⟩
    intro key named
    rcases paid key named with kept | done
    · exact .inr (owner_answer_witnesses hits key kept)
    · exact .inl done
  · cases released

/-- `collect_disposal` reaches `disposal_pending`, `sweep_disposed` and `forget_ended` only when phase one left
nothing pending or, short-circuited after it, the leaf's birth release holds. -/
def proceedsToSweep {Error : Type} (pending : Nat) (release : Except Error Bool) : Except Error Bool :=
  if pending = 0 then .ok true else release

theorem a_disposal_sweeps_only_after_phase_one_drains_or_the_owner_answers
    {Error : Type} {check : BirthReleaseCheck} {pending : Nat} {retry : Except Error Nat}
    {answers kept : List Nat}
    (sweeps : proceedsToSweep pending
      (leafBirthRelease check retry (.ok (keptAnswered answers kept))) = .ok true) :
    pending = 0 ∨ (check.ready = true ∧ (retry = .ok 0 ∨ ∀ key ∈ kept, key ∈ answers)) := by
  unfold proceedsToSweep at sweeps
  by_cases drained : pending = 0
  · exact .inl drained
  · rw [ite_eq_right drained] at sweeps
    right
    unfold leafBirthRelease at sweeps
    by_cases ready : check.ready = true
    · rw [ite_eq_left ready] at sweeps
      refine ⟨ready, ?_⟩
      cases retry with
      | error _ => simp at sweeps
      | ok remaining =>
        cases remaining with
        | zero => exact .inl rfl
        | succ _ => exact .inr (every_kept_key_is_answered (by simpa using sweeps))
    · rw [ite_eq_right ready] at sweeps
      simp at sweeps

/-- Released with records still pending, every still-stored object they name is owed by the owner: an object only the child
created was deleted and punctured in phase one. -/
theorem a_released_leaf_leaves_no_object_that_nobody_owes
    {answers : List Nat} {owes : Nat → Prop} {stored : Nat → Bool} {recorded : List Nat}
    (sound : ∀ key ∈ answers, owes key) (covered : keptAnswered answers (keptOf stored recorded) = true) :
    ∀ key ∈ recorded, stored key = true → owes key := by
  intro key named still
  have kept : key ∈ keptOf stored recorded := by
    unfold keptOf
    exact List.mem_filter.mpr ⟨named, still⟩
  exact sound key (every_kept_key_is_answered covered key kept)

/-- Forgetting the birth keeps the owner and its catalog, so an object shared through it stays named by the
owner's catalog once `forget_ended` releases the child's incoming reference. -/
theorem a_shared_object_stays_in_the_owner_catalog_after_the_birth_is_forgotten
    (edge forgotten : BirthEdge) (children openEdges : Nat) (patch : Nat → Nat → Prop) (key : Nat)
    (removed : forgetBirth edge children openEdges = some forgotten) :
    forgotten.owner = edge.owner ∧ forgotten.catalog = edge.catalog ∧
      (shares patch forgotten key ↔ shares patch edge key) := by
  by_cases leaf : children = 0 ∧ openEdges = 0
  · have same : { edge with hasBirth := false } = forgotten := by simpa [forgetBirth, leaf] using removed
    subst same
    exact ⟨rfl, rfl, Iff.rfl⟩
  · simp [forgetBirth, leaf] at removed

/-! Mutation controls: each mutant admits a release the law refuses. -/

def readyWithoutCertifiedDisposal (check : BirthReleaseCheck) : Bool :=
  !check.hasLineageHolds && !check.hasPendingRegistry && check.hasIncomingBirth

def readyWithoutLineageHolds (check : BirthReleaseCheck) : Bool :=
  check.certifiedDisposal && !check.hasPendingRegistry && check.hasIncomingBirth

def readyWithoutPendingRegistry (check : BirthReleaseCheck) : Bool :=
  check.certifiedDisposal && !check.hasLineageHolds && check.hasIncomingBirth

def readyWithoutIncomingBirth (check : BirthReleaseCheck) : Bool :=
  check.certifiedDisposal && !check.hasLineageHolds && !check.hasPendingRegistry

theorem each_dropped_ready_conjunct_admits_a_refused_release :
    readyWithoutCertifiedDisposal ⟨false, false, false, true⟩ = true ∧
      BirthReleaseCheck.ready ⟨false, false, false, true⟩ = false ∧
    readyWithoutLineageHolds ⟨true, true, false, true⟩ = true ∧
      BirthReleaseCheck.ready ⟨true, true, false, true⟩ = false ∧
    readyWithoutPendingRegistry ⟨true, false, true, true⟩ = true ∧
      BirthReleaseCheck.ready ⟨true, false, true, true⟩ = false ∧
    readyWithoutIncomingBirth ⟨true, false, false, false⟩ = true ∧
      BirthReleaseCheck.ready ⟨true, false, false, false⟩ = false := by
  decide

/-- The old witness. The catalog `[7]` still names object `7`, and the owner neither roots it nor owes it. A release on
the word of the catalog leaves an object that nobody removes. -/
theorem the_birth_catalog_releases_an_object_that_nobody_owes :
    keptAnswered [7] [7] = true ∧ keptAnswered (ownerAnswers [7] [] []) [7] = false := by decide

/-- A sibling still reads `7`, which the owner dropped. The open record of the owner answers for it. A check of the roots
alone would keep the leaf until the sibling has gone. -/
theorem the_open_request_query_witnesses_for_what_a_sibling_reads :
    keptAnswered (ownerAnswers [7] [] [7]) [7] = true ∧ keptAnswered (ownerAnswers [7] [] []) [7] = false := by decide

/-- Hardcoding `Ok(true)` for the answer, or bypassing the release, sweeps with an unanswered kept object pending. -/
theorem bypassing_the_owner_sweeps_with_an_unanswered_object_pending :
    proceedsToSweep (Error := Unit) 1 (leafBirthRelease ⟨true, false, false, true⟩ (.ok 1) (.ok true)) = .ok true ∧
      proceedsToSweep (Error := Unit) 1 (leafBirthRelease ⟨true, false, false, true⟩ (.ok 1)
        (.ok (keptAnswered [] [7]))) = .ok false := ⟨rfl, rfl⟩

end RTDB.Erase.ReverseBirth
