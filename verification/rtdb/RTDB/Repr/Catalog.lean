import Std
import Logkeeper.Fold

/-!
| Legacy catalog recovery law | Ordered publication law |
| --- | --- |
| Exact recovered pending set | `checkpoint_roundtrip` preserves the entire installed catalog. |
| Current and suffix replay agree with a scan of the catalog | `catalog_fold_det` preserves the result of the ordered suffix. |
| Exact promotion includes both recencies | `publication_has_every_output` installs all outputs of a publication. |
-/

namespace RTDB.Repr.Catalog

abbrev Name := Nat
abbrev Pos := Nat

structure File where
  name : Name
  digest : Nat
  descriptor : Nat
  first : Pos
  last : Pos
  hasRows : Bool
  deriving DecidableEq, Repr

def File.mightCoverBelow (file : File) (bound : Pos) : Bool :=
  file.hasRows && file.first ≤ bound

structure Life where
  file : File
  admitted : Pos
  removed : Option Pos
  deriving DecidableEq, Repr

structure Tail where
  lower : Pos
  upper : Pos
  deriving DecidableEq, Repr

abbrev tailAdjacent (flushed lower upper position : Pos) : Prop :=
  lower = flushed ∧ lower < upper ∧ upper < position

abbrev eraseBetween (base erase position : Pos) : Prop := base < erase ∧ erase < position

abbrev eraseCoversInput (admitted erase : Pos) (witness : Option Pos) : Prop :=
  erase ≤ admitted ∨ witness = some erase

/-- An erase at or above the record, or one after the plan that the witness does not reach. -/
abbrev eraseFollowsPlan (base erase position : Pos) (witness : Option Pos) : Prop :=
  position ≤ erase ∨ (base < erase ∧ match witness with
    | some covered => covered < erase
    | none => True)

abbrev canCloseBelow (bound floor flushed : Pos) : Prop := bound ≤ floor ∧ bound ≤ flushed

abbrev heldInput (live coversBase : Bool) : Prop := live = true ∧ coversBase = true

structure Publication where
  base : Pos
  inputs : List Name
  tail : Option Tail
  outputs : List File
  dropMarkersBelow : Option Pos
  absorbsErase : Option Pos
  deriving DecidableEq, Repr

structure TableCat where
  live : List File := []
  life : List Life := []
  flushed : Pos := 0
  erased : List Pos := []
  floor : Pos := 0
  retired : Option Pos := none
  applied : List (Pos × Publication) := []
  deriving DecidableEq, Repr

inductive Refusal
  | tableRetired
  | empty
  | inputNotLive (name : Name)
  | outputNotFresh (name : Name)
  | tailMismatch
  | baseNotBeforePublication
  | erasedSincePlan (erase : Pos)
  | invalidErasureWitness (erase : Pos)
  | taintedInput (name : Name) (erase : Pos)
  | markerAboveFloor
  | incompleteBelow (name : Name)
  /-- A `Removed` record names a live file (Rust `Decision::RemovedLive`); decided by `Bounded.step`. -/
  | removedLive (name : Name)
  /-- A floor record above the cut it is recorded at (Rust `Decision::FloorBeyondCut`); decided by `Bounded.step`. -/
  | floorBeyondCut (requested position : Pos)
  deriving DecidableEq, Repr

inductive Outcome
  | applied
  | alreadyApplied
  | refused (cause : Refusal)
  deriving DecidableEq, Repr

inductive Record
  | publication (value : Publication)
  | noteErase
  | noteFloor (floor : Pos)
  deriving DecidableEq, Repr

def TableCat.liveNames (catalog : TableCat) : List Name := catalog.live.map File.name

def TableCat.bornNames (catalog : TableCat) : List Name := catalog.life.map (·.file.name)

def Publication.firstUnavailableInput (pub : Publication) (catalog : TableCat) : Option Name :=
  pub.inputs.find? fun name =>
    let covers := catalog.life.any fun life =>
      life.file.name == name && life.admitted ≤ pub.base &&
        life.removed.all (pub.base < ·)
    !decide (heldInput (catalog.liveNames.contains name) covers)

def firstNonFresh (outputs : List File) (seen : List Name) : Option Name :=
  match outputs with
  | [] => none
  | file :: rest =>
    if seen.contains file.name then some file.name else firstNonFresh rest (file.name :: seen)

def Publication.firstStaleErase (pub : Publication) (catalog : TableCat) (position : Pos) : Option Pos :=
  (catalog.erased.filter fun erase =>
    decide (eraseBetween pub.base erase position) && !pub.absorbsErase.any (erase ≤ ·)).min?

def Publication.belowFloor (pub : Publication) (catalog : TableCat) : Option Name :=
  pub.dropMarkersBelow.bind fun prune =>
    ((catalog.live.filter fun file => !pub.inputs.contains file.name && file.mightCoverBelow prune).map File.name).min?

def decide (catalog : TableCat) (position : Pos) (pub : Publication) : Outcome := Id.run do
  if catalog.retired.isSome then return .refused .tableRetired
  if catalog.applied.any (fun receipt => receipt.2 == pub) then return .alreadyApplied
  if pub.inputs.isEmpty && pub.tail.isNone then return .refused .empty
  if position ≤ pub.base then return .refused .baseNotBeforePublication
  if let some name := pub.firstUnavailableInput catalog then return .refused (.inputNotLive name)
  if let some name := firstNonFresh pub.outputs catalog.bornNames then
    return .refused (.outputNotFresh name)
  if let some tail := pub.tail then
    if ¬ tailAdjacent catalog.flushed tail.lower tail.upper position then
      return .refused .tailMismatch
  if let some erase := pub.absorbsErase then
    if position ≤ erase || !catalog.erased.contains erase then return .refused (.invalidErasureWitness erase)
  if let some erase := pub.firstStaleErase catalog position then return .refused (.erasedSincePlan erase)
  if let some prune := pub.dropMarkersBelow then
    if ¬ canCloseBelow prune catalog.floor catalog.flushed then return .refused .markerAboveFloor
  if let some name := pub.belowFloor catalog then return .refused (.incompleteBelow name)
  return .applied

def applyPublication (catalog : TableCat) (position : Pos) (pub : Publication) : TableCat :=
  { catalog with
    live := catalog.live.filter (fun file => !pub.inputs.contains file.name) ++ pub.outputs
    life := catalog.life.map (fun entry =>
      if pub.inputs.contains entry.file.name && entry.removed.isNone then
        { entry with removed := some position } else entry) ++
      pub.outputs.map (fun file => ⟨file, position, none⟩)
    flushed := pub.tail.elim catalog.flushed Tail.upper
    applied := (position, pub) :: catalog.applied }

def publish (catalog : TableCat) (position : Pos) (pub : Publication) : TableCat × Outcome :=
  match decide catalog position pub with
  | .applied => (applyPublication catalog position pub, .applied)
  | other => (catalog, other)

def retire (catalog : TableCat) (position : Pos) : TableCat :=
  if catalog.retired.isSome then catalog
  else
    { catalog with
      live := []
      life := catalog.life.map (fun entry =>
        if entry.removed.isNone then { entry with removed := some position } else entry)
      retired := some position }

def appliedAt (catalog : TableCat) (pub : Publication) : Option Pos :=
  (catalog.applied.find? fun receipt => receipt.2 == pub).map Prod.fst

theorem retire_preserves_applied_receipt (catalog : TableCat) (position : Pos) (pub : Publication) :
    appliedAt (retire catalog position) pub = appliedAt catalog pub := by
  unfold retire
  split <;> rfl

def step (catalog : TableCat) (position : Pos) : Record → TableCat × Outcome
  | .publication pub => publish catalog position pub
  | .noteErase => ({ catalog with erased := position :: catalog.erased }, .applied)
  | .noteFloor floor => ({ catalog with floor := max catalog.floor floor }, .applied)

theorem publish_fn_sound (catalog : TableCat) (position : Pos) (pub : Publication) :
    (publish catalog position pub).2 = decide catalog position pub := by
  unfold publish
  cases decide catalog position pub <;> rfl

theorem applied_requires_held_input {catalog : TableCat} {position : Pos} {pub : Publication}
    (applied : decide catalog position pub = .applied) {name : Name} (input : name ∈ pub.inputs) :
    name ∈ catalog.liveNames ∧ ∃ life ∈ catalog.life,
      life.file.name = name ∧ life.admitted ≤ pub.base ∧
        ∀ removed, life.removed = some removed → pub.base < removed := by
  have available : pub.firstUnavailableInput catalog = none := by
    unfold decide at applied
    repeat first | contradiction | split at applied
    all_goals
      cases unavailable : pub.firstUnavailableInput catalog with
      | none => rfl
      | some missing =>
        exfalso
        solve_by_elim
  unfold Publication.firstUnavailableInput at available
  have found := Bool.eq_false_iff.mpr (List.find?_eq_none.mp available name input)
  simp only [Bool.not_eq_false', decide_eq_true_eq, heldInput] at found
  obtain ⟨live, covered⟩ := found
  rcases List.any_eq_true.mp covered with ⟨life, member, properties⟩
  simp only [Bool.and_eq_true, beq_iff_eq, decide_eq_true_eq] at properties
  refine ⟨List.contains_iff_mem.mp live, life, member, properties.1.1,
    properties.1.2, ?_⟩
  intro removed closed
  simpa [closed, Option.all] using properties.2

theorem applied_has_no_stale_erase {catalog : TableCat} {position : Pos} {pub : Publication}
    (applied : decide catalog position pub = .applied) : pub.firstStaleErase catalog position = none := by
  unfold decide at applied
  repeat first | contradiction | split at applied
  all_goals
    cases stale : pub.firstStaleErase catalog position with
    | none => rfl
    | some erase =>
      exfalso
      solve_by_elim

theorem applied_requires_erasure_cover {catalog : TableCat} {position erase : Pos} {pub : Publication}
    (applied : decide catalog position pub = .applied) (present : erase ∈ catalog.erased)
    (later : pub.base < erase) (earlier : erase < position) :
    ∃ covered, pub.absorbsErase = some covered ∧ erase ≤ covered := by
  by_cases covers : pub.absorbsErase.any (erase ≤ ·) = true
  · cases witness : pub.absorbsErase with
    | none => simp [witness] at covers
    | some covered => exact ⟨covered, rfl, by simpa [witness] using covers⟩
  · have none := applied_has_no_stale_erase applied
    unfold Publication.firstStaleErase at none
    have filtered : erase ∈ catalog.erased.filter (fun erase =>
        Decidable.decide (eraseBetween pub.base erase position) && !pub.absorbsErase.any (erase ≤ ·)) := by
      apply List.mem_filter.mpr
      refine ⟨present, ?_⟩
      rw [decide_eq_true (show eraseBetween pub.base erase position from ⟨later, earlier⟩),
        Bool.eq_false_iff.mpr covers]
      rfl
    rw [List.min?_eq_none_iff.mp none] at filtered
    simp at filtered

theorem applied_requires_marker_floor {catalog : TableCat} {position bound : Pos} {pub : Publication}
    (applied : decide catalog position pub = .applied) (marker : pub.dropMarkersBelow = some bound) :
    canCloseBelow bound catalog.floor catalog.flushed := by
  by_cases floor : canCloseBelow bound catalog.floor catalog.flushed
  · exact floor
  · unfold decide at applied
    simp only [marker, ite_eq_left floor] at applied
    repeat first | contradiction | split at applied

theorem applied_requires_adjacent_tail {catalog : TableCat} {position : Pos} {pub : Publication}
    (applied : decide catalog position pub = .applied) {tail : Tail} (included : pub.tail = some tail) :
    tailAdjacent catalog.flushed tail.lower tail.upper position := by
  by_cases adjacent : tailAdjacent catalog.flushed tail.lower tail.upper position
  · exact adjacent
  · unfold decide at applied
    simp only [included, ite_eq_left adjacent] at applied
    repeat first | contradiction | split at applied

private theorem applied_has_no_incomplete_file {catalog : TableCat} {position : Pos} {pub : Publication}
    (applied : decide catalog position pub = .applied) : pub.belowFloor catalog = none := by
  unfold decide at applied
  repeat first | contradiction | split at applied
  all_goals
    cases uncovered : pub.belowFloor catalog with
    | none => rfl
    | some name =>
      exfalso
      solve_by_elim

theorem applied_marker_floor_covers_lower_files {catalog : TableCat} {position bound : Pos} {pub : Publication}
    (applied : decide catalog position pub = .applied) (marker : pub.dropMarkersBelow = some bound)
    (file : File) (present : file ∈ catalog.live) (below : file.mightCoverBelow bound = true) :
    file.name ∈ pub.inputs := by
  apply Classical.byContradiction
  intro omitted
  have uncovered := applied_has_no_incomplete_file applied
  unfold Publication.belowFloor at uncovered
  rw [marker] at uncovered
  have absent : pub.inputs.contains file.name = false := Bool.eq_false_iff.mpr (fun hasFile =>
    omitted (List.contains_iff_mem.mp hasFile))
  have included : file ∈ catalog.live.filter (fun stored =>
      !pub.inputs.contains stored.name && stored.mightCoverBelow bound) := by
    apply List.mem_filter.mpr
    exact ⟨present, by rw [absent, below]; rfl⟩
  have names : file.name ∈ (catalog.live.filter (fun stored =>
      !pub.inputs.contains stored.name && stored.mightCoverBelow bound)).map File.name := List.mem_map_of_mem included
  change ((catalog.live.filter (fun stored =>
    !pub.inputs.contains stored.name && stored.mightCoverBelow bound)).map File.name).min? = none at uncovered
  rw [List.min?_eq_none_iff.mp uncovered] at names
  exact List.not_mem_nil names

theorem publish_spec (catalog : TableCat) (position : Pos) (pub : Publication) :
    (publish catalog position pub).1 =
      if decide catalog position pub = .applied then applyPublication catalog position pub else catalog := by
  unfold publish
  cases decide catalog position pub <;> rfl

/-- A flush applies: an input-free publication of new files whose tail continues the flushed
position, on an open catalog that has not applied it and has no erase after its base. -/
theorem flush_applies {catalog : TableCat} {position : Pos} {pub : Publication} {tail : Tail}
    (openTable : catalog.retired = none)
    (unapplied : (catalog.applied.any fun receipt => receipt.2 == pub) = false)
    (inputs : pub.inputs = []) (included : pub.tail = some tail) (later : pub.base < position)
    (fresh : firstNonFresh pub.outputs catalog.bornNames = none)
    (adjacent : tailAdjacent catalog.flushed tail.lower tail.upper position)
    (witness : pub.absorbsErase = none) (current : pub.firstStaleErase catalog position = none)
    (markers : pub.dropMarkersBelow = none) :
    decide catalog position pub = .applied := by
  have available : pub.firstUnavailableInput catalog = none := by
    unfold Publication.firstUnavailableInput
    rw [inputs] <;> rfl
  have complete : pub.belowFloor catalog = none := by
    unfold Publication.belowFloor
    rw [markers] <;> rfl
  obtain ⟨lower, upper⟩ := tail
  obtain ⟨rfl, below, above⟩ := adjacent
  have proper : catalog.flushed < upper := below
  have earlier : upper < position := above
  simp [decide, tailAdjacent, openTable, unapplied, inputs, included, Nat.not_le.mpr later, available,
    fresh, proper, earlier, witness, current, markers, complete]

theorem applied_live_membership {catalog next : TableCat} {position : Pos} {pub : Publication}
    (applied : publish catalog position pub = (next, .applied)) (file : File) :
    file ∈ next.live ↔
      (file ∈ catalog.live ∧ file.name ∉ pub.inputs) ∨ file ∈ pub.outputs := by
  have outcome := publish_fn_sound catalog position pub
  rw [applied] at outcome
  have state := publish_spec catalog position pub
  rw [applied] at state
  simp [← outcome] at state
  subst next
  simp [applyPublication]

theorem publish_retired (catalog : TableCat) (position : Pos) (pub : Publication)
    (retired : catalog.retired.isSome = true) :
    publish catalog position pub = (catalog, .refused .tableRetired) := by
  simp [publish, decide, retired]

theorem retry_idempotent (catalog : TableCat) (position retryAt : Pos) (pub : Publication)
    (openTable : catalog.retired = none) :
    publish (applyPublication catalog position pub) retryAt pub =
      (applyPublication catalog position pub, .alreadyApplied) := by
  simp [publish, decide, applyPublication, openTable]

theorem retire_table (catalog : TableCat) (position : Pos) (openTable : catalog.retired = none) :
    (retire catalog position).live = [] ∧ (retire catalog position).retired = some position := by
  simp [retire, openTable]

theorem retirement_preserves_prior_cut (catalog : TableCat) (position : Pos)
    (closedTable : catalog.retired.isSome = true) : retire catalog position = catalog := by
  simp [retire, closedTable]

structure Checkpoint where
  live : List File
  life : List Life
  flushed : Pos
  erased : List Pos
  floor : Pos
  retired : Option Pos
  applied : List (Pos × Publication)
  deriving DecidableEq, Repr

def checkpoint (catalog : TableCat) : Checkpoint :=
  ⟨catalog.live, catalog.life, catalog.flushed, catalog.erased, catalog.floor,
    catalog.retired, catalog.applied⟩

def restore (image : Checkpoint) : TableCat :=
  ⟨image.live, image.life, image.flushed, image.erased, image.floor, image.retired, image.applied⟩

def foldCatalog (start : TableCat) (history : List (Pos × Record)) : TableCat :=
  history.foldl (fun catalog entry => (step catalog entry.1 entry.2).1) start

def resumeCatalog (image : Checkpoint) (suffix : List (Pos × Record)) : TableCat :=
  foldCatalog (restore image) suffix

def OpenLifeMatches (catalog : TableCat) : Prop :=
  ∀ file, file ∈ catalog.live ↔ ∃ life ∈ catalog.life, life.file = file ∧ life.removed = none

def LifetimesAtOrBefore (catalog : TableCat) (head : Pos) : Prop :=
  ∀ entry ∈ catalog.life, entry.admitted ≤ head ∧
    ∀ removed, entry.removed = some removed → removed ≤ head

theorem publication_preserves_open_life (catalog : TableCat) (position : Pos) (pub : Publication)
    (valid : OpenLifeMatches catalog) : OpenLifeMatches (applyPublication catalog position pub) := by
  intro file
  simp only [applyPublication, List.mem_append, List.mem_filter, Bool.not_eq_true', List.mem_map]
  constructor
  · rintro (⟨held, untouched⟩ | born)
    · obtain ⟨entry, present, key, openLife⟩ := (valid file).mp held
      refine ⟨entry, Or.inl ⟨entry, present, ?_⟩, key, openLife⟩
      rw [key, untouched]
      rfl
    · exact ⟨⟨file, position, none⟩, Or.inr ⟨file, born, rfl⟩, rfl, rfl⟩
  · rintro ⟨entry, ⟨old, prior, rfl⟩ | ⟨born, output, rfl⟩, key, openLife⟩
    · by_cases updated : (pub.inputs.contains old.file.name && old.removed.isNone) = true
      · rw [ite_eq_left updated] at openLife
        cases openLife
      · rw [ite_eq_right updated] at key openLife
        refine Or.inl ⟨(valid file).mpr ⟨old, prior, key, openLife⟩, ?_⟩
        apply Bool.eq_false_iff.mpr
        intro input
        exact updated (by simp only [key, input, openLife, Option.isNone_none, Bool.and_self])
    · exact Or.inr (key ▸ output)

theorem retire_preserves_open_life (catalog : TableCat) (position : Pos)
    (valid : OpenLifeMatches catalog) : OpenLifeMatches (retire catalog position) := by
  unfold retire
  split
  · exact valid
  · intro file
    constructor
    · intro absent
      exact False.elim (List.not_mem_nil absent)
    · rintro ⟨life, held, _, openLife⟩
      obtain ⟨old, _, rfl⟩ := List.mem_map.mp held
      split at openLife
      · simp at openLife
      · rename_i closed
        simp [openLife] at closed

theorem step_preserves_open_life (catalog : TableCat) (position : Pos) (record : Record)
    (valid : OpenLifeMatches catalog) : OpenLifeMatches (step catalog position record).1 := by
  cases record with
  | publication publication =>
    change OpenLifeMatches (publish catalog position publication).1
    rw [publish_spec]
    split
    · exact publication_preserves_open_life catalog position publication valid
    · exact valid
  | noteErase => exact valid
  | noteFloor _ => exact valid

theorem fold_preserves_open_life (catalog : TableCat) (history : List (Pos × Record))
    (valid : OpenLifeMatches catalog) : OpenLifeMatches (foldCatalog catalog history) := by
  induction history generalizing catalog with
  | nil => exact valid
  | cons entry rest ih => exact ih _ (step_preserves_open_life catalog entry.1 entry.2 valid)

private theorem new_lifetime_bound (file : File) {position head : Pos}
    (beforeHead : position ≤ head) :
    (⟨file, position, none⟩ : Life).admitted ≤ head ∧
      ∀ removed, (⟨file, position, none⟩ : Life).removed = some removed → removed ≤ head := by
  simp [beforeHead]

private theorem closed_lifetime_bound (entry : Life) {position head : Pos}
    (bornBeforeHead : entry.admitted ≤ head) (beforeHead : position ≤ head) :
    ({ entry with removed := some position } : Life).admitted ≤ head ∧
      ∀ removed, ({ entry with removed := some position } : Life).removed = some removed → removed ≤ head := by
  simp [bornBeforeHead, beforeHead]

theorem retire_keeps_lifetimes_at_or_before (catalog : TableCat) (position head : Pos)
    (valid : LifetimesAtOrBefore catalog head) (beforeHead : position ≤ head) :
    LifetimesAtOrBefore (retire catalog position) head := by
  unfold retire
  split
  · exact valid
  · intro entry present
    obtain ⟨prior, priorMember, rfl⟩ := List.mem_map.mp present
    split
    · exact closed_lifetime_bound prior (valid prior priorMember).1 beforeHead
    · exact valid prior priorMember

theorem step_keeps_lifetimes_at_or_before (catalog : TableCat) (position head : Pos) (record : Record)
    (valid : LifetimesAtOrBefore catalog head) (beforeHead : position ≤ head) :
    LifetimesAtOrBefore (step catalog position record).1 head := by
  cases record with
  | publication publication =>
    change LifetimesAtOrBefore (publish catalog position publication).1 head
    rw [publish_spec]
    split
    · intro entry present
      rcases List.mem_append.mp present with kept | added
      · obtain ⟨prior, priorMember, rfl⟩ := List.mem_map.mp kept
        split
        · exact closed_lifetime_bound prior (valid prior priorMember).1 beforeHead
        · exact valid prior priorMember
      · obtain ⟨file, _, rfl⟩ := List.mem_map.mp added
        exact new_lifetime_bound file beforeHead
    · exact valid
  | noteErase => exact valid
  | noteFloor _ => exact valid

theorem fold_keeps_lifetimes_at_or_before (catalog : TableCat) (history : List (Pos × Record)) (head : Pos)
    (valid : LifetimesAtOrBefore catalog head) (boundedHistory : ∀ entry ∈ history, entry.1 ≤ head) :
    LifetimesAtOrBefore (foldCatalog catalog history) head := by
  induction history generalizing catalog with
  | nil => exact valid
  | cons entry rest ih =>
    exact ih _ (step_keeps_lifetimes_at_or_before catalog entry.1 head entry.2 valid (boundedHistory entry (by simp)))
      (fun r member => boundedHistory r (List.mem_cons_of_mem _ member))

theorem checkpoint_roundtrip (catalog : TableCat) : restore (checkpoint catalog) = catalog := by
  cases catalog
  rfl

theorem restored_retirement_preserves_lifetimes (catalog : TableCat) (position head : Pos)
    (matching : OpenLifeMatches catalog) (bounded : LifetimesAtOrBefore catalog head)
    (beforeHead : position ≤ head) :
    let restored := restore (checkpoint (retire catalog position))
    OpenLifeMatches restored ∧ LifetimesAtOrBefore restored head := by
  dsimp only
  rw [checkpoint_roundtrip]
  exact ⟨retire_preserves_open_life catalog position matching,
    retire_keeps_lifetimes_at_or_before catalog position head bounded beforeHead⟩

theorem catalog_fold_det (start : TableCat) (earlier suffix : List (Pos × Record)) :
    resumeCatalog (checkpoint (foldCatalog start earlier)) suffix =
      foldCatalog start (earlier ++ suffix) := by
  rw [resumeCatalog, checkpoint_roundtrip, foldCatalog, foldCatalog, foldCatalog,
    Logkeeper.Fold.machine_checkpoint]

theorem retirement_closes_lifetimes (catalog : TableCat) (position : Pos) (entry : Life)
    (openTable : catalog.retired = none) (openLife : entry.removed = none)
    (held : entry ∈ catalog.life) :
    { entry with removed := some position } ∈ (retire catalog position).life := by
  simp only [retire, openTable, Option.isSome_none, Bool.false_eq_true, ite_false, List.mem_map]
  exact ⟨entry, held, by simp [openLife]⟩

theorem publication_has_every_output {catalog next : TableCat} {position : Pos} {pub : Publication}
    (applied : publish catalog position pub = (next, .applied))
    (file : File) (output : file ∈ pub.outputs) : file ∈ next.live :=
  (applied_live_membership applied file).2 (.inr output)

theorem live_commutes_for_applied_publications (catalog : TableCat) (first second : Publication)
    (firstPosition secondPosition : Pos) (left right leftThenRight rightThenLeft : TableCat)
    (leftApplied : publish catalog firstPosition first = (left, .applied))
    (rightApplied : publish catalog firstPosition second = (right, .applied))
    (nextRight : publish left secondPosition second = (leftThenRight, .applied))
    (nextLeft : publish right secondPosition first = (rightThenLeft, .applied))
    (leftDistinct : ∀ file ∈ first.outputs, file.name ∉ second.inputs)
    (rightDistinct : ∀ file ∈ second.outputs, file.name ∉ first.inputs) :
    ∀ file, file ∈ leftThenRight.live ↔ file ∈ rightThenLeft.live := by
  intro file
  rw [applied_live_membership nextRight file, applied_live_membership leftApplied file,
    applied_live_membership nextLeft file, applied_live_membership rightApplied file]
  constructor
  · rintro (⟨⟨held, notFirst⟩ | born, notSecond⟩ | born)
    · exact Or.inl ⟨Or.inl ⟨held, notSecond⟩, notFirst⟩
    · exact Or.inr born
    · exact Or.inl ⟨Or.inr born, rightDistinct file born⟩
  · rintro (⟨⟨held, notSecond⟩ | born, notFirst⟩ | born)
    · exact Or.inl ⟨Or.inl ⟨held, notFirst⟩, notSecond⟩
    · exact Or.inr born
    · exact Or.inl ⟨Or.inr born, leftDistinct file born⟩

theorem live_survives_when_not_an_input (catalog : TableCat) (position : Pos)
    (pub : Publication) (name : Name) (live : name ∈ catalog.liveNames)
    (unaffected : name ∉ pub.inputs) : name ∈ (publish catalog position pub).1.liveNames := by
  rw [publish_spec]
  split
  · obtain ⟨file, present, rfl⟩ := List.mem_map.mp live
    apply List.mem_map.mpr
    refine ⟨file, ?_, rfl⟩
    simp [applyPublication, present, unaffected]
  · exact live

theorem losing_a_live_name_needs_a_removal (catalog : TableCat) (position : Pos)
    (record : Record) (name : Name) (live : name ∈ catalog.liveNames)
    (removed : name ∉ (step catalog position record).1.liveNames) :
    ∃ pub, record = .publication pub ∧ name ∈ pub.inputs ∧ decide catalog position pub = .applied := by
  cases record with
  | noteErase => exact False.elim (removed live)
  | noteFloor _ => exact False.elim (removed live)
  | publication pub =>
    have input : name ∈ pub.inputs := by
      apply Classical.byContradiction
      intro notInput
      exact removed (live_survives_when_not_an_input catalog position pub name live notInput)
    have applied : decide catalog position pub = .applied := by
      apply Classical.byContradiction
      intro refused
      exact removed (by simpa only [step, publish_spec, refused, ite_false] using live)
    exact ⟨pub, rfl, input, applied⟩

theorem stale_has_witness (start : TableCat) (history : List (Pos × Record)) (name : Name)
    (initiallyLive : name ∈ start.liveNames) (missing : name ∉ (foldCatalog start history).liveNames) :
    ∃ earlier position record suffix,
      history = earlier ++ (position, record) :: suffix ∧
      name ∈ (foldCatalog start earlier).liveNames ∧
      ∃ pub, record = .publication pub ∧ name ∈ pub.inputs ∧
        decide (foldCatalog start earlier) position pub = .applied := by
  induction history generalizing start with
  | nil => exact False.elim (missing initiallyLive)
  | cons entry rest ih =>
    rcases entry with ⟨position, record⟩
    let next := (step start position record).1
    by_cases stillLive : name ∈ next.liveNames
    · obtain ⟨earlier, atCut, cause, suffix, historySplit, priorLive, removed⟩ :=
        ih next stillLive missing
      refine ⟨(position, record) :: earlier, atCut, cause, suffix, ?_, priorLive, removed⟩
      simp [historySplit]
    · exact ⟨[], position, record, rest, rfl, initiallyLive,
        losing_a_live_name_needs_a_removal start position record name initiallyLive stillLive⟩

namespace Cold

/-- A decoded replacement projects both its input names and its nonempty read dependencies
from one manifest. The descriptor identifies data, metadata, overlays and custody. -/
structure Replacement where
  database : Nat
  table : Nat
  root : Nat
  base : Pos
  erase : Pos
  ledger : List (Nat × Pos)
  key : Name
  first : File
  rest : List File
  deriving DecidableEq

def Replacement.runs (r : Replacement) := r.first :: r.rest

def Replacement.hot (r : Replacement) : Publication :=
  ⟨r.base, r.runs.map File.name, none, [], none, none⟩

/-- Digest identity is abstracted by equality of canonical descriptor lists under X-1. -/
abbrev Summary := Name × List File

structure Head where
  hot : TableCat
  archive : List Summary
  deriving DecidableEq

structure Basis where
  database : Nat
  table : Nat
  root : Nat
  erase : Pos
  ledger : List (Nat × Pos)

abbrev Objects := Name → Option (List File)

/-- The ordered payload determines its own summary. Only predecessor facts are
    replayed. A later ledger or object lookup cannot re-elect a winner. -/
def replayCold (database table : Nat) (h : Head) (atPos : Pos)
    (r : Replacement) : Option Head :=
  if r.database = database ∧ r.table = table ∧
      r.erase = h.hot.erased.headD 0 ∧ r.key ∉ h.archive.map Prod.fst ∧
      r.runs.all (fun file => h.hot.live.contains file) = true ∧
      decide h.hot atPos r.hot = .applied then
    some ⟨applyPublication h.hot atPos r.hot, (r.key, r.runs) :: h.archive⟩
  else none

def stepCold (basis : Basis) (objects : Objects) (h : Head) (atPos : Pos)
    (r : Replacement) : Option Head :=
  if r.root = basis.root ∧ r.erase = basis.erase ∧ r.ledger = basis.ledger ∧
      objects r.key = some r.runs then
    replayCold basis.database basis.table h atPos r
  else none

def «seal» (h : Head) : Checkpoint × List Summary := (checkpoint h.hot, h.archive)
def reopen (image : Checkpoint × List Summary) : Head := ⟨restore image.1, image.2⟩

theorem reopen_seal (h : Head) : reopen («seal» h) = h := by
  cases h
  simp [«seal», reopen, checkpoint_roundtrip]

theorem replay_and_reopen (b : Basis) (o : Objects) (h : Head) (p : Pos) (r : Replacement)
    (next : Head) (applied : stepCold b o h p r = some next) :
    replayCold b.database b.table (reopen («seal» h)) p r = some (reopen («seal» next)) ∧
    (r.key, r.runs) ∈ (reopen («seal» next)).archive ∧
    o r.key = some r.runs ∧ r.first ∉ next.hot.live := by
  rw [reopen_seal, reopen_seal]
  unfold stepCold at applied
  split at applied
  · rename_i guard
    refine ⟨applied, ?_⟩
    unfold replayCold at applied
    split at applied
    · cases applied
      exact ⟨by simp, guard.2.2.2, by simp [applyPublication, Replacement.hot, Replacement.runs]⟩
    · contradiction
  · contradiction

/-- A hot file is directly reachable. A cold read also needs the matching stored object. -/
def reachable (o : Objects) (h : Head) (file : File) : Prop :=
  file ∈ h.hot.live ∨ ∃ key runs, (key, runs) ∈ h.archive ∧ o key = some runs ∧ file ∈ runs

/-- The catalog map has a single descriptor at each live name. Under that representation
invariant, offload preserves every reachable descriptor, including the non-offloaded files. -/
theorem preserves_reachable_files (b : Basis) (o : Objects) (h : Head) (p : Pos)
    (r : Replacement) (next : Head) (file : File)
    (unique : ∀ a ∈ h.hot.live, ∀ b ∈ h.hot.live, a.name = b.name → a = b)
    (applied : stepCold b o h p r = some next) :
    reachable o (reopen («seal» next)) file ↔ reachable o h file := by
  rw [reopen_seal]
  obtain ⟨replayed, _, stored, _⟩ := replay_and_reopen b o h p r next applied
  rw [reopen_seal, reopen_seal] at replayed
  unfold replayCold at replayed
  split at replayed
  · rename_i checked
    cases replayed
    obtain ⟨_, _, _, _, exactRuns, _⟩ := checked
    have live : ∀ f ∈ r.runs, f ∈ h.hot.live := fun f member =>
      List.contains_iff_mem.mp (List.all_eq_true.mp exactRuns f member)
    have remaining : ∀ f, f ∈ (applyPublication h.hot p r.hot).live ↔
        f ∈ h.hot.live ∧ f.name ∉ r.runs.map File.name := by
      intro f
      simp [applyPublication, Replacement.hot]
    constructor
    · rintro (hot | ⟨key, runs, member, loaded, found⟩)
      · exact Or.inl ((remaining file).mp hot).1
      · rcases List.mem_cons.mp member with first | prior
        · obtain ⟨_, sameRuns⟩ := Prod.mk.inj first
          exact Or.inl (live file (sameRuns ▸ found))
        · exact Or.inr ⟨key, runs, prior, loaded, found⟩
    · rintro (hot | ⟨key, runs, prior, loaded, found⟩)
      · by_cases retired : file.name ∈ r.runs.map File.name
        · obtain ⟨other, member, equal⟩ := List.mem_map.mp retired
          have same := unique other (live other member) file hot equal
          exact Or.inr ⟨r.key, r.runs, by simp, stored, same ▸ member⟩
        · exact Or.inl ((remaining file).mpr ⟨hot, retired⟩)
      · exact Or.inr ⟨key, runs, List.mem_cons_of_mem _ prior, loaded, found⟩
  · contradiction

theorem cannot_replace_twice (b : Basis) (o : Objects) (h : Head) (p q : Pos)
    (winner rival : Replacement) (next : Head)
    (applied : stepCold b o h p winner = some next)
    (same : rival.first = winner.first) : stepCold b o next q rival = none := by
  have gone := (replay_and_reopen b o h p winner next applied).2.2.2
  simp [stepCold, replayCold, Replacement.runs, same, gone]

theorem missing_manifest (b : Basis) (o : Objects) (h : Head) (p : Pos) (r : Replacement)
    (missing : o r.key = none) : stepCold b o h p r = none := by
  simp [stepCold, missing]

theorem replay_rejects_rival (b : Basis) (o : Objects) (h : Head) (p q : Pos)
    (winner rival : Replacement) (next : Head)
    (applied : stepCold b o h p winner = some next) (same : rival.first = winner.first) :
    replayCold b.database b.table next q rival = none := by
  have gone := (replay_and_reopen b o h p winner next applied).2.2.2
  simp [replayCold, Replacement.runs, same, gone]

inductive Access where
  | manifestMissing | manifestMismatch | metadataMissing | metadataMismatch
  | patchMissing | denied | chainLimit | clipped | opened (file : File)
  deriving DecidableEq

/-- A scoped pointer selects an immutable patch. Each link supplies the next
    metadata and data identities. A missing patch cannot fall back to its input. -/
structure Storage where
  manifests : Objects
  successor : Nat → Name → Option Name
  patch : Name → Option File
  metadata : Name → Option Nat
  permitted : Name → Bool

def terminal (store : Storage) (file : File) : Access :=
  match store.metadata file.name with
  | none => .metadataMissing
  | some digest => if digest = file.descriptor then .opened file else .metadataMismatch

def follow (store : Storage) (scope : Nat) : Nat → File → Access
  | 0, file =>
    if !store.permitted file.name then .denied else
    if (store.successor scope file.name).isSome then .chainLimit else terminal store file
  | n + 1, file =>
    if !store.permitted file.name then .denied else
    match store.successor scope file.name with
    | none => terminal store file
    | some key =>
      match store.patch key with
      | none => .patchMissing
      | some next => follow store scope n next

def readRun (store : Storage) (scope cap fuel : Nat) (summary : Summary) (file : File) : Access :=
  match store.manifests summary.1 with
  | none => .manifestMissing
  | some runs =>
    if runs ≠ summary.2 ∨ file ∉ runs then .manifestMismatch
    else if cap < file.first then .clipped
    else follow store scope fuel file

theorem two_links (s : Storage) (scope p q fuel : Nat) (a b c : File)
    (allowA : s.permitted a.name = true) (allowB : s.permitted b.name = true)
    (first : s.successor scope a.name = some p) (patchA : s.patch p = some b)
    (second : s.successor scope b.name = some q) (patchB : s.patch q = some c) :
    follow s scope (fuel + 2) a = follow s scope fuel c := by
  simp [follow, allowA, allowB, first, second, patchA, patchB]

private def run : File := ⟨7, 101, 202, 1, 2, true⟩
private def winner : Replacement := ⟨1, 9, 41, 2, 0, [(1, 0)], 71, run, []⟩
private def initial : Head := ⟨{ live := [run], life := [⟨run, 2, none⟩] }, []⟩
private def basis : Basis := ⟨1, 9, 41, 0, [(1, 0)]⟩
private def uploads : Objects := fun k => if k = 71 ∨ k = 72 then some [run] else none

example : (stepCold basis uploads initial 3 winner).map (fun h => (reopen («seal» h)).archive) =
    some [(71, [run])] := by decide

example : stepCold basis uploads initial 3 { winner with erase := 1 } = none := by decide

example : (stepCold basis uploads initial 3 winner).bind
    (fun h => stepCold basis uploads h 4 { winner with key := 72 }) = none := by decide

private def rewritten : Storage where
  manifests := fun k => if k = winner.key then some [run] else none
  successor := fun scope k => if scope = 1 ∧ (k = 7 ∨ k = 8) then some (k + 1) else none
  patch := fun k => some { run with name := k, descriptor := 200 + k }
  metadata := fun k => if k = 7 then some 202 else if k = 9 then some 209 else none
  permitted := fun _ => true

private def selected (s : Storage) (scope : Nat) : Option Access := do
  let next ← replayCold 1 9 (reopen («seal» initial)) 3 winner
  let summary ← (reopen («seal» next)).archive.head?
  return readRun s scope 2 2 summary run

theorem cold_reopen_selects_rewrite : stepCold { basis with ledger := [(1, 1)] } uploads initial 3 winner = none ∧
    selected rewritten 1 = some (.opened { run with name := 9, descriptor := 209 }) ∧
    selected rewritten 2 = some (.opened run) := by decide

theorem cold_faults_refused : selected { rewritten with manifests := fun _ => none } 1 = some .manifestMissing ∧
    selected { rewritten with manifests := fun _ => some [] } 1 = some .manifestMismatch ∧
    selected { rewritten with metadata := fun _ => none } 1 = some .metadataMissing ∧
    selected { rewritten with metadata := fun _ => some 202 } 1 = some .metadataMismatch ∧
    selected { rewritten with patch := fun _ => none } 1 = some .patchMissing ∧
    selected { rewritten with permitted := fun k => k != 9 } 1 = some .denied := by decide

#print axioms two_links
#print axioms replay_rejects_rival
#print axioms preserves_reachable_files
#print axioms replay_and_reopen
#print axioms cannot_replace_twice
#print axioms missing_manifest

end Cold

#print axioms publish_fn_sound
#print axioms applied_requires_held_input
#print axioms applied_has_no_stale_erase
#print axioms applied_requires_erasure_cover
#print axioms applied_requires_marker_floor
#print axioms applied_requires_adjacent_tail
#print axioms applied_has_no_incomplete_file
#print axioms applied_marker_floor_covers_lower_files
#print axioms publish_spec
#print axioms applied_live_membership
#print axioms publish_retired
#print axioms retry_idempotent
#print axioms retire_preserves_applied_receipt
#print axioms retire_table
#print axioms retirement_preserves_prior_cut
#print axioms checkpoint_roundtrip
#print axioms publication_preserves_open_life
#print axioms retire_preserves_open_life
#print axioms step_preserves_open_life
#print axioms fold_preserves_open_life
#print axioms step_keeps_lifetimes_at_or_before
#print axioms fold_keeps_lifetimes_at_or_before
#print axioms catalog_fold_det
#print axioms retirement_closes_lifetimes
#print axioms publication_has_every_output
#print axioms live_commutes_for_applied_publications
#print axioms live_survives_when_not_an_input
#print axioms losing_a_live_name_needs_a_removal
#print axioms stale_has_witness

end RTDB.Repr.Catalog
