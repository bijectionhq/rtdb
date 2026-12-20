import Std

set_option autoImplicit false
set_option linter.unusedVariables false
set_option linter.unusedSimpArgs false

/-!
Fork birth evidence survives disposal and pool moves (RTDB 681517affd).

One database whose head says forked or SucceedsLoss keeps its signed birth in its genesis segment until a durable
copy exists: the scoped head's birth slot when its heads are scoped, the seal Archive's birth pack otherwise.

Production correspondence (`shells/inherited-restore.json`, `shells/terminal-successor.json`):
- `rust/crates/writer/src/pipeline/cut_evidence.rs`: `keep_segment_evidence` runs `ensure_durable_fork_birth`
  (`keepBirth`), and `puncture_segment_records` runs `require_durable_fork_birth` before any prefix disposal
  (`Step.dispose`), covering `drop_covered_segments`, `drop_parked_segment` and the cold restore's undropped
  segments.
- `rust/crates/log/src/scoped_head.rs`: the matching-tag CAS keeps the scoped envelope's birth slot in the single head register (`Step.move`).
  `HeadObservation::verify_move_evidence` checks the same parked source and the seal's move scope binds its version.
- `rust/crates/writer/src/pipeline/restore.rs`: `ForkHistory::fork_birth_proof -> Result<SealedBirth>` (`floor`): the
  observed slot, else a refusal when scoped, else the Archive's birth, else the genesis batch on the log, else a
  refusal with `rtdb/birth-evidence-missing`.

`Guards.code` holds every guard; each control drops one and breaks the law named beside it.
-/

namespace RTDB.Serve.ForkBirthRetention

structure Evidence where
  /-- `log.scoped_heads` is present. -/
  «scoped» : Bool
  /-- `is_forked_genesis_segment`: the head says forked or SucceedsLoss. -/
  forked : Bool
  /-- The genesis segment holding the signed birth is not yet disposed. -/
  genesis : Bool
  /-- The scoped head's birth slot holds the signed birth. -/
  slot : Bool
  /-- The seal Archive holds the birth pack. -/
  archive : Bool
  deriving DecidableEq

/-- The durable copy `require_durable_fork_birth` reads. -/
def durable (e : Evidence) : Bool := if e.«scoped» then e.slot else e.archive

/-- The birth is readable from the log or from its durable copy. -/
def retained (e : Evidence) : Bool := !e.forked || e.genesis || durable e

structure Guards where
  /-- `puncture_segment_records` calls `require_durable_fork_birth`. -/
  require : Bool
  /-- The rehome CAS preserves the scoped birth slot. -/
  carry : Bool
  /-- `fork_birth_proof` refuses rather than answering no birth when the log fallback finds nothing. -/
  refuse : Bool

def Guards.code : Guards := ⟨true, true, true⟩

/-- `ensure_durable_fork_birth`: a forked genesis still on the log is copied to its durable place. -/
def keepBirth (e : Evidence) : Evidence :=
  if e.forked && e.genesis then
    (if e.«scoped» then { e with slot := true } else { e with archive := true })
  else e

inductive Floor where
  | found
  | missing
  | noBirth
  deriving DecidableEq

/-- `fork_birth_proof` for a forked or SucceedsLoss head. -/
def floor (g : Guards) (e : Evidence) : Floor :=
  if e.slot then .found
  else if e.«scoped» then .missing
  else if e.archive then .found
  else if e.genesis then .found
  else if g.refuse then .missing
  else .noBirth

inductive Step (g : Guards) : Evidence → Evidence → Prop where
  | keep {e : Evidence} : Step g e (keepBirth e)
  | dispose {e : Evidence} (allowed : g.require = false ∨ e.forked = false ∨ durable e = true) :
      Step g e { e with genesis := false }
  | move {e : Evidence} (scopedHead : e.«scoped» = true) : Step g e { e with slot := e.slot && g.carry }

inductive Reach (g : Guards) (e0 : Evidence) : Evidence → Prop where
  | refl : Reach g e0 e0
  | step {e e' : Evidence} : Reach g e0 e → Step g e e' → Reach g e0 e'

/-- Under the code's guards every step keeps the birth readable from the log or from its durable copy. -/
theorem a_step_keeps_the_birth_retained {e e' : Evidence} (step : Step Guards.code e e')
    (kept : retained e = true) : retained e' = true := by
  cases step with
  | keep =>
    revert kept
    cases e with
    | mk «scoped» forked genesis slot archive =>
      cases «scoped» <;> cases forked <;> cases genesis <;> cases slot <;> cases archive <;> decide
  | dispose allowed =>
    revert kept allowed
    cases e with
    | mk «scoped» forked genesis slot archive =>
      cases «scoped» <;> cases forked <;> cases genesis <;> cases slot <;> cases archive <;> decide
  | move scopedHead =>
    revert kept scopedHead
    cases e with
    | mk «scoped» forked genesis slot archive =>
      cases «scoped» <;> cases forked <;> cases genesis <;> cases slot <;> cases archive <;> decide

theorem reach_retained {e0 e : Evidence} (born : e0.genesis = true) (reach : Reach Guards.code e0 e) :
    retained e = true := by
  induction reach with
  | refl => simp [retained, born]
  | step _ last ih => exact a_step_keeps_the_birth_retained last ih

/-- A forked genesis is disposed only once its durable copy exists. -/
theorem disposal_of_a_forked_genesis_needs_its_durable_copy {e : Evidence}
    (allowed : Guards.code.require = false ∨ e.forked = false ∨ durable e = true) (forked : e.forked = true) :
    durable e = true := by
  rcases allowed with never | unforked | copied
  · simp [Guards.code] at never
  · rw [forked] at unforked
    cases unforked
  · exact copied

/-- A pool move keeps the birth slot. -/
theorem a_pool_move_keeps_the_birth_slot (e : Evidence) :
    ({ e with slot := e.slot && Guards.code.carry }).slot = e.slot := by
  simp [Guards.code]

/-- The floor of a forked head never answers that there is no birth. -/
theorem the_floor_never_reports_no_birth (e : Evidence) : floor Guards.code e ≠ .noBirth := by
  cases e with
  | mk «scoped» forked genesis slot archive =>
    cases «scoped» <;> cases forked <;> cases genesis <;> cases slot <;> cases archive <;> decide

theorem a_retained_disposed_birth_is_found (e : Evidence) (kept : retained e = true) (forked : e.forked = true)
    (disposed : e.genesis = false) : floor Guards.code e = .found := by
  revert kept forked disposed
  cases e with
  | mk «scoped» forked genesis slot archive =>
    cases «scoped» <;> cases forked <;> cases genesis <;> cases slot <;> cases archive <;> decide

/-- From a birth still on its genesis segment, through any keeping, disposals and pool moves, a forked database
whose genesis is gone still finds its birth. -/
theorem a_disposed_forked_database_still_finds_its_birth {e0 e : Evidence} (born : e0.genesis = true)
    (reach : Reach Guards.code e0 e) (forked : e.forked = true) (disposed : e.genesis = false) :
    floor Guards.code e = .found :=
  a_retained_disposed_birth_is_found e (reach_retained born reach) forked disposed

/-! Negative controls: a scoped forked database (`forkedGenesis`) and an unscoped one whose log fallback finds
nothing. -/

namespace Controls

private def forkedGenesis : Evidence := ⟨true, true, true, false, false⟩

/-- Disposal without `require_durable_fork_birth` (`a_disposed_forked_database_still_finds_its_birth`). -/
def disposeUnchecked : Guards := { Guards.code with require := false }

theorem disposing_without_the_durable_check_loses_the_birth :
    ∃ e, Reach disposeUnchecked forkedGenesis e ∧ e.forked = true ∧ e.genesis = false ∧
      floor disposeUnchecked e = .missing :=
  ⟨_, Reach.step Reach.refl (Step.dispose (by decide)), by decide, by decide, by decide⟩

/-- Adoption dropping the birth slot (`a_pool_move_keeps_the_birth_slot`,
`a_disposed_forked_database_still_finds_its_birth`). -/
def dropSlot : Guards := { Guards.code with carry := false }

theorem a_move_that_drops_the_slot_loses_the_birth :
    ∃ e, Reach dropSlot forkedGenesis e ∧ e.forked = true ∧ e.genesis = false ∧ floor dropSlot e = .missing :=
  ⟨_,
    Reach.step (Reach.step (Reach.step Reach.refl
      Step.keep)
      (Step.dispose (by decide)))
      (Step.move (by decide)),
    by decide, by decide, by decide⟩

/-- The log fallback answering `Ok(None)` (`the_floor_never_reports_no_birth`). -/
def fallbackNone : Guards := { Guards.code with refuse := false }

theorem a_fallback_without_its_refusal_reports_no_birth :
    floor fallbackNone ⟨false, true, false, false, false⟩ = .noBirth ∧
      floor Guards.code ⟨false, true, false, false, false⟩ = .missing := by
  decide

end Controls

/-- The ordered manifests read by lineage::birth_path, ending at the catalog source. -/
structure Hop where
  child : Nat
  parent : Nat
  through : Nat
  loss : Bool

def birthPath (source cut : Nat) : Nat → List Hop → Option (List Nat)
  | _, [] => none
  | child, hop :: rest =>
    if hop.child ≠ child ∨ hop.through ≠ cut then none
    else if hop.parent = source then some []
    else if hop.loss then (birthPath source cut hop.parent rest).map (hop.parent :: ·)
    else none

theorem birthPath_reaches_source {source cut child : Nat} {path : List Hop} {losses : List Nat}
    (opened : birthPath source cut child path = some losses) :
    ∃ hop ∈ path, hop.parent = source ∧ hop.through = cut := by
  induction path generalizing child losses with
  | nil => simp [birthPath] at opened
  | cons hop rest ih =>
    simp only [birthPath] at opened
    split at opened
    · contradiction
    next valid =>
      simp at valid
      split at opened
      next terminal => exact ⟨hop, by simp, terminal, valid.2⟩
      split at opened
      · cases tail : birthPath source cut hop.parent rest with
        | none => simp [tail] at opened
        | some more =>
          obtain ⟨last, mem, bound⟩ := ih tail
          exact ⟨last, List.mem_cons_of_mem _ mem, bound⟩
      · contradiction

theorem a_missing_or_shifted_loss_cannot_reach_the_catalog :
    birthPath 1 7 3 [⟨3, 2, 7, true⟩] = none ∧
    birthPath 1 7 3 [⟨3, 2, 7, true⟩, ⟨2, 1, 8, false⟩] = none ∧
    birthPath 1 7 3 [⟨3, 2, 7, true⟩, ⟨2, 1, 7, false⟩] = some [2] := by
  decide

/-- The observed cold image must be the one whose retained manifests the writer opened. -/
def unwokenPath {Image : Type} [DecidableEq Image] (observed registered : Image)
    (source cut child : Nat) (path : List Hop) : Option (List Nat) :=
  if observed = registered then birthPath source cut child path else none

theorem unwoken_reaches_observed_source {Image : Type} [DecidableEq Image] {observed registered : Image}
    {source cut child : Nat} {path : List Hop} {losses : List Nat}
    (opened : unwokenPath observed registered source cut child path = some losses) :
    observed = registered ∧ ∃ hop ∈ path, hop.parent = source ∧ hop.through = cut := by
  unfold unwokenPath at opened
  split at opened
  · exact ⟨by assumption, birthPath_reaches_source opened⟩
  · contradiction

theorem same_version_another_image_refused :
    unwokenPath 1 2 3 7 4 [⟨4, 3, 7, false⟩] = none := by decide

end RTDB.Serve.ForkBirthRetention
