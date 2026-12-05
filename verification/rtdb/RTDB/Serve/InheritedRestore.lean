import RTDB.Serve.RestorableFloor

namespace RTDB.Serve.InheritedRestore

open RestorableFloor (Cut)

structure Exact where
  database : Nat
  previousLast : Nat
  last : Nat
  verified : Bool
  deriving DecidableEq

def holds (batch : Exact) (database position : Nat) : Prop :=
  batch.verified = true ∧ batch.database = database ∧ batch.previousLast < position ∧ position ≤ batch.last

structure ForkBirth where
  child : Nat
  parent : Nat
  inherited : Cut
  filterDigest : Nat
  genesisBase : Nat
  openingVerified : Bool
  singleton : Exact
  deriving DecidableEq

structure LossBasis where
  predecessor : Nat
  successor : Nat
  surviving : Cut
  durableThrough : Nat
  endedThrough : Nat
  checkedLostEnd : Bool
  deriving DecidableEq

inductive Proof where
  | genesis
  | exact (batch : Exact)
  | forkBirth (birth : ForkBirth)
  | declaredLoss (basis : LossBasis)
  deriving DecidableEq

def authenticates (database : Nat) (cut : Cut) : Proof → Prop
  | .genesis => cut.position = 0 ∧ cut.time = none
  | .exact batch => holds batch database cut.position
  | .forkBirth birth => birth.child = database ∧ birth.parent ≠ birth.child ∧ birth.inherited = cut ∧
      birth.openingVerified = true ∧ holds birth.singleton database birth.genesisBase ∧
      birth.singleton.previousLast + 1 = birth.genesisBase ∧ birth.singleton.last = birth.genesisBase
  | .declaredLoss basis => basis.checkedLostEnd = true ∧ basis.successor = database ∧ basis.predecessor ≠ database ∧
      basis.surviving = cut ∧ basis.durableThrough = cut.position ∧ cut.position ≤ basis.endedThrough

instance (database : Nat) (cut : Cut) (proof : Proof) : Decidable (authenticates database cut proof) := by
  cases proof <;> simp only [authenticates, holds] <;> infer_instance

inductive Origin where
  | empty
  | fork (boundary : Cut) (birth : Option ForkBirth)
  | declaredLoss (boundary : Cut) (basis : Option LossBasis)

def Origin.cut : Origin → Cut
  | .empty => ⟨0, none⟩
  | .fork cut _ | .declaredLoss cut _ => cut

def Origin.evidence : Origin → Option Proof
  | .empty => some .genesis
  | .fork _ birth => birth.map Proof.forkBirth
  | .declaredLoss _ basis => basis.map Proof.declaredLoss

structure Observation where
  database : Nat
  origin : Origin
  annex : Option (Cut × Option Exact)

def effectiveCut (observed : Observation) : Cut :=
  match observed.annex with
  | none => observed.origin.cut
  | some (cut, _) => cut

def floorProof (observed : Observation) : Option Proof :=
  match observed.annex with
  | none => observed.origin.evidence
  | some (_, batch) => batch.map Proof.exact

def headsFloor (observed : Observation) : Option (Cut × Proof) :=
  (floorProof observed).bind fun proof =>
    let cut := effectiveCut observed
    if authenticates observed.database cut proof then some (cut, proof) else none

theorem a_successful_heads_floor_is_authenticated (observed : Observation) (cut : Cut) (proof : Proof)
    (reported : headsFloor observed = some (cut, proof)) :
    effectiveCut observed = cut ∧ authenticates observed.database cut proof := by
  cases found : floorProof observed with
  | none => simp [headsFloor, found] at reported
  | some evidence =>
    by_cases valid : authenticates observed.database (effectiveCut observed) evidence
    · have pair : (effectiveCut observed, evidence) = (cut, proof) := by
        simpa [headsFloor, found, valid] using reported
      have sameCut := congrArg Prod.fst pair
      have sameProof := congrArg Prod.snd pair
      refine ⟨sameCut, ?_⟩
      rw [← sameCut, ← sameProof]
      exact valid
    · simp [headsFloor, found, valid] at reported

def restoreFloorAllows (observed : Observation) (requested : Nat) : Bool :=
  decide ((effectiveCut observed).position ≤ requested)

theorem the_heads_floor_admits_its_own_boundary_and_retires_all_earlier_cuts
    (observed : Observation) (cut : Cut) (proof : Proof) (requested : Nat)
    (reported : headsFloor observed = some (cut, proof)) :
    (restoreFloorAllows observed requested = true ↔ cut.position ≤ requested) ∧
      (restoreFloorAllows observed requested = false ↔ requested < cut.position) := by
  have same := (a_successful_heads_floor_is_authenticated observed cut proof reported).1
  simp [restoreFloorAllows, same, Nat.not_le]

theorem a_missing_inherited_proof_cannot_be_a_successful_heads_answer (database : Nat) (cut : Cut) :
    headsFloor ⟨database, .fork cut none, none⟩ = none ∧
      headsFloor ⟨database, .declaredLoss cut none, none⟩ = none := ⟨rfl, rfl⟩

def projectOwnFloor (inheritedThrough proposal : Nat) : Option Nat :=
  if proposal ≤ inheritedThrough then none else some proposal

theorem parking_inside_the_inherited_prefix_keeps_its_floor (observed : Observation)
    (inheritedThrough proposal : Nat) (inside : proposal ≤ inheritedThrough)
    (empty : observed.annex = none) :
    projectOwnFloor inheritedThrough proposal = none ∧ effectiveCut observed = observed.origin.cut := by
  simp [projectOwnFloor, inside, effectiveCut, empty]

theorem a_committed_owned_floor_supersedes_the_birth (observed : Observation) (cut : Cut)
    (batch : Option Exact) (committed : observed.annex = some (cut, batch)) :
    effectiveCut observed = cut ∧ floorProof observed = batch.map Proof.exact := by
  simp [effectiveCut, floorProof, committed]

structure AdoptionTarget where
  cell : Nat
  pool : Nat
  database : Nat
  version : Nat
  through : Nat
  deriving DecidableEq

structure AdoptedFloor where
  target : AdoptionTarget
  observation : Observation

def carriedThrough (cut : Cut) : Proof → Nat
  | .forkBirth birth => birth.genesisBase
  | _ => cut.position

def adoptFloor (target requested : AdoptionTarget) (occupied cold bareAnnex : Bool)
    (source : Observation) : Option AdoptedFloor :=
  if occupied = false ∧ cold = true ∧ bareAnnex = true ∧ requested = target ∧ source.database = target.database then
    (headsFloor source).bind fun (cut, proof) =>
      if cut.position ≤ target.through ∧ carriedThrough cut proof ≤ target.through then some ⟨target, source⟩ else none
  else none

theorem adoption_creates_the_requested_head_with_the_source_annex_and_proof
    {target requested : AdoptionTarget} {occupied cold bareAnnex : Bool}
    {source : Observation} {installed : AdoptedFloor}
    (created : adoptFloor target requested occupied cold bareAnnex source = some installed) :
    occupied = false ∧ cold = true ∧ bareAnnex = true ∧ requested = target ∧
      installed.target = target ∧ installed.observation = source ∧
      ∃ cut proof, headsFloor installed.observation = some (cut, proof) ∧
        cut.position ≤ target.through ∧ carriedThrough cut proof ≤ target.through := by
  by_cases eligible : occupied = false ∧ cold = true ∧ bareAnnex = true ∧ requested = target ∧ source.database = target.database
  · cases evidence : headsFloor source with
    | none => simp [adoptFloor, eligible, evidence] at created
    | some answer =>
      obtain ⟨cut, proof⟩ := answer
      by_cases boundary : cut.position ≤ target.through ∧ carriedThrough cut proof ≤ target.through
      · have retained : AdoptedFloor.mk target source = installed := by
          simpa [adoptFloor, eligible, evidence, boundary] using created
        subst installed
        exact ⟨eligible.1, eligible.2.1, eligible.2.2.1, eligible.2.2.2.1, rfl, rfl, cut, proof, evidence, boundary⟩
      · simp [adoptFloor, eligible, evidence, boundary] at created
  · simp [adoptFloor, eligible] at created

theorem a_moved_forks_heads_and_rewind_use_the_same_scoped_birth_proof
    {target requested : AdoptionTarget} {occupied cold bareAnnex : Bool} {installed : AdoptedFloor}
    (database : Nat) (cut : Cut) (birth : ForkBirth)
    (signed : authenticates database cut (.forkBirth birth))
    (created : adoptFloor target requested occupied cold bareAnnex ⟨database, .fork cut (some birth), none⟩ = some installed) :
    headsFloor installed.observation = some (cut, .forkBirth birth) ∧
      restoreFloorAllows installed.observation cut.position = true := by
  obtain ⟨_, _, _, _, _, same, _⟩ := adoption_creates_the_requested_head_with_the_source_annex_and_proof created
  rw [same]
  exact ⟨by simp [headsFloor, effectiveCut, floorProof, Origin.cut, Origin.evidence, signed],
    by simp [restoreFloorAllows, effectiveCut, Origin.cut]⟩

theorem a_moved_loss_successor_reads_its_checked_basis_in_the_destination
    {target requested : AdoptionTarget} {occupied cold bareAnnex : Bool} {installed : AdoptedFloor}
    (database : Nat) (cut : Cut) (basis : LossBasis)
    (checked : authenticates database cut (.declaredLoss basis))
    (created : adoptFloor target requested occupied cold bareAnnex
      ⟨database, .declaredLoss cut (some basis), none⟩ = some installed) :
    headsFloor installed.observation = some (cut, .declaredLoss basis) ∧
      restoreFloorAllows installed.observation cut.position = true := by
  obtain ⟨_, _, _, _, _, same, _⟩ := adoption_creates_the_requested_head_with_the_source_annex_and_proof created
  rw [same]
  exact ⟨by simp [headsFloor, effectiveCut, floorProof, Origin.cut, Origin.evidence, checked],
    by simp [restoreFloorAllows, effectiveCut, Origin.cut]⟩

theorem an_adopted_committed_annex_keeps_precedence_over_the_birth
    {target requested : AdoptionTarget} {occupied cold bareAnnex : Bool}
    {source : Observation} {installed : AdoptedFloor} {cut : Cut} {batch : Option Exact}
    (committed : source.annex = some (cut, batch))
    (created : adoptFloor target requested occupied cold bareAnnex source = some installed) :
    effectiveCut installed.observation = cut ∧ floorProof installed.observation = batch.map Proof.exact := by
  obtain ⟨_, _, _, _, _, same, _⟩ := adoption_creates_the_requested_head_with_the_source_annex_and_proof created
  rw [same]
  exact a_committed_owned_floor_supersedes_the_birth source cut batch committed

theorem a_move_with_no_annex_refuses_to_create_an_inherited_head_without_its_proof
    (target requested : AdoptionTarget) (occupied cold bareAnnex : Bool) (database : Nat) (cut : Cut) :
    adoptFloor target requested occupied cold bareAnnex ⟨database, .fork cut none, none⟩ = none ∧
      adoptFloor target requested occupied cold bareAnnex ⟨database, .declaredLoss cut none, none⟩ = none := by
  have missing := a_missing_inherited_proof_cannot_be_a_successful_heads_answer database cut
  simp [adoptFloor, missing.1, missing.2]

def recordLossFloor (database : Nat) (floor : Cut) (endEvidence : LossBasis) : Option LossBasis :=
  if authenticates database floor (.declaredLoss endEvidence) ∧ endEvidence.endedThrough = floor.position then
    some endEvidence
  else none

theorem the_stored_loss_basis_comes_from_the_checked_end_for_its_successor
    {database : Nat} {floor : Cut} {endEvidence kept : LossBasis}
    (recorded : recordLossFloor database floor endEvidence = some kept) :
    kept = endEvidence ∧ authenticates database floor (.declaredLoss kept) ∧ kept.endedThrough = floor.position := by
  by_cases checked : authenticates database floor (.declaredLoss endEvidence) ∧ endEvidence.endedThrough = floor.position
  · have same : endEvidence = kept := by simpa [recordLossFloor, checked] using recorded
    subst kept
    exact ⟨rfl, checked⟩
  · simp [recordLossFloor, checked] at recorded

structure Row where
  id : Nat
  position : Nat

def birthView (cut : Cut) (selected erased : Nat → Bool) (rows : List Row) : List Row :=
  rows.filter fun row => decide (row.position ≤ cut.position) && selected row.id && !erased row.id

theorem rewinding_to_birth_uses_its_selection_and_the_current_erasure_state
    (cut : Cut) (selected erased : Nat → Bool) (birthRows childWrites : List Row)
    (later : ∀ row ∈ childWrites, cut.position < row.position) :
    birthView cut selected erased (birthRows ++ childWrites) = birthView cut selected erased birthRows := by
  have hidden : birthView cut selected erased childWrites = [] := by
    induction childWrites with
    | nil => rfl
    | cons row rest ih =>
      have after := later row (by simp)
      have tail := ih (fun other mem => later other (List.mem_cons_of_mem _ mem))
      simpa [birthView, Nat.not_le.mpr after] using tail
  simp only [birthView] at hidden
  simp [birthView, List.filter_append, hidden]

theorem a_row_visible_after_rewind_is_selected_and_unerased
    (cut : Cut) (selected erased : Nat → Bool) (rows : List Row) (row : Row)
    (visible : row ∈ birthView cut selected erased rows) : selected row.id = true ∧ erased row.id = false := by
  unfold birthView at visible
  have admitted := (List.mem_filter.mp visible).2
  have checked : row.position ≤ cut.position ∧ selected row.id = true ∧ erased row.id = false := by
    simpa [and_assoc] using admitted
  exact checked.2

structure RestoredMarker where
  database : Nat
  retry : Nat
  cut : Cut
  proof : Proof
  markerDigest : Nat
  markerVerified : Bool
  deriving DecidableEq

def exposeRestore (rootDurable : Bool) (first : RestoredMarker) (saved : Option RestoredMarker) : Option RestoredMarker :=
  if rootDurable && first.markerVerified then saved.filter (fun receipt => decide (receipt = first)) else none

theorem restore_exposure_keeps_the_exact_markers_cut_proof (rootDurable : Bool)
    (first receipt : RestoredMarker) (saved : Option RestoredMarker)
    (published : exposeRestore rootDurable first saved = some receipt) :
    rootDurable = true ∧ first.markerVerified = true ∧ saved = some receipt ∧ receipt = first := by
  cases rootDurable with
  | false => simp [exposeRestore] at published
  | true =>
    cases saved with
    | none => simp [exposeRestore] at published
    | some kept =>
      by_cases same : kept = first <;> cases verified : first.markerVerified <;>
        simp_all [exposeRestore, Option.filter]

end RTDB.Serve.InheritedRestore
