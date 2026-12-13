import RTDB.Repr.Catalog

namespace RTDB.Repr.Catalog.Bounded

structure State where
  live : List File := []
  life : List Life := []
  flushed : Pos := 0
  lastWrite : Pos := 0
  lastErase : Option Pos := none
  floor : Pos := 0
  retired : Option Pos := none
  deriving DecidableEq, Repr

def State.view (state : State) : TableCat :=
  { live := state.live, life := state.life, flushed := state.flushed,
    floor := state.floor, retired := state.retired }

/-- Every argument is a version: the catalog folds each event at its record's version under the stream map. -/
def acceptsErasePosition (catalog applying erase : Pos) : Prop :=
  catalog ≤ applying ∧ erase = applying

/-- The split-stream form (engine audit A40), for a catalog that folds at log positions: `eraseLsn` is the erase's
record, `stream.lsn(erase)`. -/
def acceptsErasePositionSplit (catalogFolded applying eraseLsn : Pos) : Prop :=
  catalogFolded ≤ applying ∧ eraseLsn = applying

/-- The aligned stream map's record of a version: `stream.lsn(v) = v - d`, and none below the offset. -/
def alignedLsn (offset version : Pos) : Option Pos :=
  if offset ≤ version then some (version - offset) else none

/-- The split-stream form as A40 states it, with the erase given as a version. -/
def acceptsErasePositionAt (offset catalogFolded applying erase : Pos) : Prop :=
  ∃ eraseLsn, alignedLsn offset erase = some eraseLsn ∧ acceptsErasePositionSplit catalogFolded applying eraseLsn

/-- With an aligned map (`version = lsn + d`) the version form at the mapped versions is the split-stream form. -/
theorem the_split_form_agrees_on_an_aligned_map (offset catalogFolded applying eraseLsn : Pos) :
    acceptsErasePosition (catalogFolded + offset) (applying + offset) (eraseLsn + offset) ↔
      acceptsErasePositionSplit catalogFolded applying eraseLsn := by
  unfold acceptsErasePosition acceptsErasePositionSplit
  unfold Pos at *
  constructor
  · intro ⟨before, same⟩
    exact ⟨by omega, by omega⟩
  · intro ⟨before, same⟩
    exact ⟨by omega, by omega⟩

/-- The A40 form with the erase as a version agrees with the version form on every mapped coordinate. -/
theorem the_split_stream_form_reads_the_erase_record (offset catalogFolded applying erase : Pos) :
    acceptsErasePositionAt offset catalogFolded applying (erase + offset) ↔
      acceptsErasePosition (catalogFolded + offset) (applying + offset) (erase + offset) := by
  rw [the_split_form_agrees_on_an_aligned_map]
  unfold acceptsErasePositionAt alignedLsn
  constructor
  · intro ⟨eraseLsn, found, accepted⟩
    rw [ite_eq_left (Nat.le_add_left offset erase)] at found
    have same : erase = eraseLsn := by
      have exactLsn := Option.some.inj found
      unfold Pos at *
      omega
    subst same
    exact accepted
  · intro accepted
    exact ⟨erase, by rw [ite_eq_left (Nat.le_add_left offset erase), Nat.add_sub_cancel], accepted⟩

/-- With `d = 0` the two forms are one, so the existing version theorem is the instance. -/
theorem the_forms_coincide_at_offset_zero (catalog applying erase : Pos) :
    acceptsErasePosition catalog applying erase ↔ acceptsErasePositionSplit catalog applying erase :=
  the_split_form_agrees_on_an_aligned_map 0 catalog applying erase

/-- Under `d = 3`: the erase's own record folds the event and is accepted; one record later is refused; and the
mutant comparing the applying log position with the erase's version refuses the erase's own record. -/
theorem an_erase_folds_only_at_its_own_record_under_an_offset :
    acceptsErasePosition (2 + 3) (5 + 3) (5 + 3) ∧ ¬ acceptsErasePosition (2 + 3) (6 + 3) (5 + 3) ∧
      acceptsErasePositionAt 3 2 5 (5 + 3) ∧ ¬ acceptsErasePositionSplit 2 5 (5 + 3) := by
  unfold acceptsErasePosition acceptsErasePositionAt acceptsErasePositionSplit alignedLsn
  refine ⟨⟨by decide, rfl⟩, by decide, ⟨5, by decide, by decide, rfl⟩, by decide⟩

def retry (state : State) (pub : Publication) : Bool :=
  !pub.outputs.isEmpty && pub.outputs.all (fun file => state.view.bornNames.contains file.name) &&
    pub.inputs.all (fun name => state.life.any (fun life => life.file.name == name && life.removed.isSome))

def staleAfter (pub : Publication) (latest : Option Pos) : Option Pos :=
  latest.filter fun erase => Decidable.decide (pub.base < erase) && pub.absorbsErase.all fun witness =>
    Decidable.decide (witness < erase)

def State.firstUnavailableInput (state : State) (position : Pos) (pub : Publication) : Option Name :=
  pub.inputs.find? fun name =>
    let covers := state.life.any fun life =>
      life.file.name == name && life.admitted ≤ pub.base && life.admitted ≤ position &&
        life.removed.all (fun endPos => pub.base < endPos && position < endPos)
    !Decidable.decide (heldInput (state.view.liveNames.contains name) covers)

def State.firstTaintedInput (state : State) (erase : Pos) (pub : Publication) : Option Name :=
  pub.inputs.find? fun name =>
    state.life.any fun life => life.file.name == name &&
      !Decidable.decide (eraseCoversInput life.admitted erase pub.absorbsErase)

def decideB (state : State) (position : Pos) (pub : Publication) : Catalog.Outcome := Id.run do
  if state.retired.isSome then return .refused .tableRetired
  if retry state pub then return .alreadyApplied
  if pub.inputs.isEmpty && pub.tail.isNone then return .refused .empty
  if position ≤ pub.base then return .refused .baseNotBeforePublication
  if let some name := state.firstUnavailableInput position pub then return .refused (.inputNotLive name)
  if let some name := firstNonFresh pub.outputs state.view.bornNames then
    return .refused (.outputNotFresh name)
  if let some tail := pub.tail then
    if ¬ tailAdjacent state.flushed tail.lower tail.upper position then return .refused .tailMismatch
  if let some witness := pub.absorbsErase then
    if position ≤ witness || state.lastErase.all (· < witness) then
      return .refused (.invalidErasureWitness witness)
  if let some erase := state.lastErase then
    if position ≤ erase || (staleAfter pub state.lastErase).isSome then
      return .refused (.erasedSincePlan erase)
    if let some name := state.firstTaintedInput erase pub then
      return .refused (.taintedInput name erase)
  if let some prune := pub.dropMarkersBelow then
    if ¬ canCloseBelow prune state.floor state.flushed then return .refused .markerAboveFloor
  if let some name := pub.belowFloor state.view then return .refused (.incompleteBelow name)
  return .applied

inductive Record where
  | publication (value : Publication)
  | removed (names : List Name)
  | batchTouch
  | noteErase
  | noteFloor (floor : Pos)
  deriving DecidableEq, Repr

inductive Outcome where
  | applied
  | alreadyApplied
  | refused (cause : Refusal)
  | removedLive (name : Name)
  | floorBeyondCut (requested position : Pos)
  deriving DecidableEq, Repr

def step (state : State) (position : Pos) : Record → State × Outcome
  | .publication pub =>
    match decideB state position pub with
    | .applied =>
      let result := applyPublication state.view position pub
      ({ state with live := result.live, life := result.life, flushed := result.flushed }, .applied)
    | .alreadyApplied => (state, .alreadyApplied)
    | .refused cause => (state, .refused cause)
  | .removed names =>
    match names.find? state.view.liveNames.contains with
    | none => ({ state with life := state.life.filter (fun entry => !names.contains entry.file.name) }, .applied)
    | some name => (state, .removedLive name)
  | .batchTouch => ({ state with lastWrite := max state.lastWrite position }, .applied)
  | .noteErase => ({ state with lastErase := some position }, .applied)
  | .noteFloor floor =>
    if floor ≤ position then ({ state with floor := max state.floor floor }, .applied)
    else (state, .floorBeyondCut floor position)

theorem a_publication_refuses_when_retirement_is_installed (state : State) (position : Pos) (pub : Publication)
    (installed : state.retired.isSome = true) :
    step state position (.publication pub) = (state, .refused .tableRetired) := by
  simp [step, decideB, installed]

theorem floor_in_future_refuses (state : State) (position floor : Pos) (future : position < floor) :
    step state position (.noteFloor floor) = (state, .floorBeyondCut floor position) := by
  simp [step, Nat.not_le.mpr future]

theorem accepted_floor_is_monotone (state : State) (position floor : Pos)
    (prior : state.floor ≤ position) (requested : floor ≤ position) :
    let next := step state position (.noteFloor floor)
    next.2 = .applied ∧ state.floor ≤ next.1.floor ∧ floor ≤ next.1.floor ∧ next.1.floor ≤ position := by
  dsimp only
  rw [step, ite_eq_left requested]
  exact ⟨rfl, Nat.le_max_left .., Nat.le_max_right .., Nat.max_le.mpr ⟨prior, requested⟩⟩

structure DefinitionRegistry where
  nextOrdinal : Nat
  ended : Nat → Option (Option Int)

def DefinitionRegistry.prune (state : DefinitionRegistry) (floor : Int) : DefinitionRegistry :=
  { state with ended := fun ordinal =>
      match state.ended ordinal with
      | some (some ending) => if ending ≤ floor then none else some (some ending)
      | version => version }

def DefinitionRegistry.selectFrozen (state : DefinitionRegistry) (frozen : Nat → Option (Option Int))
    (ordinal : Nat) : Option (Option Int) :=
  if ordinal < state.nextOrdinal ∧ state.ended ordinal = none then none else frozen ordinal

theorem pruned_definition_stays_absent_in_frozen_schema (state : DefinitionRegistry)
    (frozen : Nat → Option (Option Int)) (ordinal : Nat) (ending floor : Int)
    (allocated : ordinal < state.nextOrdinal) (recorded : state.ended ordinal = some (some ending))
    (expired : ending ≤ floor) : (state.prune floor).selectFrozen frozen ordinal = none := by
  simp [DefinitionRegistry.prune, DefinitionRegistry.selectFrozen, allocated, recorded, expired]

theorem frozen_schema_keeps_a_new_allocation (state : DefinitionRegistry)
    (frozen : Nat → Option (Option Int)) (ordinal : Nat) (floor : Int)
    (fresh : state.nextOrdinal ≤ ordinal) :
    (state.prune floor).selectFrozen frozen ordinal = frozen ordinal := by
  simp [DefinitionRegistry.prune, DefinitionRegistry.selectFrozen, Nat.not_lt.mpr fresh]

#print axioms pruned_definition_stays_absent_in_frozen_schema
#print axioms frozen_schema_keeps_a_new_allocation

theorem removed_frame (state : State) (position : Pos) (names : List Name)
    (unavailable : ∀ name ∈ names, name ∉ state.view.liveNames) :
    step state position (.removed names) =
      ({ state with life := state.life.filter (fun entry => !names.contains entry.file.name) }, .applied) := by
  have found : names.find? state.view.liveNames.contains = none :=
    List.find?_eq_none.mpr (by simpa using unavailable)
  simp [step, found]

theorem removed_live_refused {state : State} {position : Pos} {names : List Name} {name : Name}
    (found : names.find? state.view.liveNames.contains = some name) :
    name ∈ state.view.liveNames ∧ step state position (.removed names) = (state, .removedLive name) := by
  exact ⟨by simpa using List.find?_some found, by simp [step, found]⟩

private def staleCandidate (pub : Publication) (erase : Pos) : Prop :=
  pub.base < erase ∧ ∀ witness, pub.absorbsErase = some witness → witness < erase

private theorem stale_candidate_mono {pub : Publication} {earlier latest : Pos}
    (stale : staleCandidate pub earlier) (before : earlier ≤ latest) : staleCandidate pub latest :=
  ⟨Nat.lt_of_lt_of_le stale.1 before, fun witness used => Nat.lt_of_lt_of_le (stale.2 witness used) before⟩

private theorem stale_test (pub : Publication) (erase position : Pos) (recorded : erase < position) :
    (Decidable.decide (eraseBetween pub.base erase position) && !pub.absorbsErase.any (erase ≤ ·)) = true ↔
      staleCandidate pub erase := by
  cases witness : pub.absorbsErase <;> simp [staleCandidate, witness, eraseBetween, recorded, Nat.not_le]

private theorem last_stale_test (pub : Publication) (erase : Pos) :
    (staleAfter pub (some erase)).isSome ↔ staleCandidate pub erase := by
  cases witness : pub.absorbsErase <;> simp [staleAfter, staleCandidate, witness]

theorem last_erase_equiv (catalog : TableCat) (position : Pos) (pub : Publication)
    (recorded : ∀ erase ∈ catalog.erased, erase < position) :
    (pub.firstStaleErase catalog position).isSome ↔ (staleAfter pub catalog.erased.max?).isSome := by
  unfold Publication.firstStaleErase
  rw [List.isSome_min?_iff]
  cases latest : catalog.erased.max? with
  | none => simp [List.max?_eq_none_iff.mp latest, staleAfter]
  | some erase =>
    have ⟨member, upper⟩ := List.max?_eq_some_iff.mp latest
    rw [last_stale_test]
    constructor
    · intro nonempty
      obtain ⟨first, rest, present⟩ := List.ne_nil_iff_exists_cons.mp nonempty
      have inFiltered : first ∈ catalog.erased.filter
          (fun candidate => Decidable.decide (eraseBetween pub.base candidate position) && !pub.absorbsErase.any (candidate ≤ ·)) := by
        rw [present]
        exact List.mem_cons_self
      obtain ⟨known, stale⟩ := List.mem_filter.mp inFiltered
      exact stale_candidate_mono ((stale_test pub first position (recorded first known)).mp stale)
        (upper first known)
    · intro stale
      have inFiltered : erase ∈ catalog.erased.filter
          (fun candidate => Decidable.decide (eraseBetween pub.base candidate position) && !pub.absorbsErase.any (candidate ≤ ·)) :=
        List.mem_filter.mpr ⟨member, (stale_test pub erase position (recorded erase member)).mpr stale⟩
      exact List.ne_nil_of_mem inFiltered

theorem publish_refusal_frame {state : State} {position : Pos} {pub : Publication} {outcome : Catalog.Outcome}
    (decision : decideB state position pub = outcome) (refused : outcome ≠ .applied) :
    (step state position (.publication pub)).1 = state := by
  cases outcome <;> simp_all [step]

theorem latest_notice_masks_iff (notices : List Pos) (admitted : Pos) :
    notices.max?.any (fun position => Decidable.decide (admitted < position)) = true ↔
      ∃ position ∈ notices, admitted < position := by
  cases latest : notices.max? with
  | none => simp [List.max?_eq_none_iff.mp latest]
  | some position =>
    obtain ⟨member, upper⟩ := List.max?_eq_some_iff.mp latest
    change Decidable.decide (admitted < position) = true ↔ _
    rw [decide_eq_true_eq]
    constructor
    · exact fun after => ⟨position, member, after⟩
    · rintro ⟨earlier, included, after⟩
      exact Nat.lt_of_lt_of_le after (upper earlier included)

private theorem life_count (life : List Life) :
    life.length = (life.filter (·.removed.isNone)).length + (life.filter (·.removed.isSome)).length := by
  induction life with
  | nil => rfl
  | cons first rest ih =>
    cases removed : first.removed <;> simp [removed] <;> omega

theorem catalog_size_bound (state : State)
    (openLife : ((state.life.filter (·.removed.isNone)).map Life.file) = state.live) :
    state.life.length = state.live.length + (state.life.filter (·.removed.isSome)).length := by
  have openCount := congrArg List.length openLife
  simp only [List.length_map] at openCount
  exact openCount ▸ life_count state.life

#print axioms removed_frame
#print axioms removed_live_refused
#print axioms floor_in_future_refuses
#print axioms accepted_floor_is_monotone
#print axioms last_erase_equiv
#print axioms publish_refusal_frame
#print axioms latest_notice_masks_iff
#print axioms catalog_size_bound
#print axioms the_split_form_agrees_on_an_aligned_map
#print axioms the_split_stream_form_reads_the_erase_record
#print axioms the_forms_coincide_at_offset_zero
#print axioms an_erase_folds_only_at_its_own_record_under_an_offset

end RTDB.Repr.Catalog.Bounded
