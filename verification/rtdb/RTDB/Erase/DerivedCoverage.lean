import Std

namespace RTDB.Erase.DerivedCoverage

/-- A missing mark supplies no evidence that a worker saw an issuer's erase. -/
def plannedBefore (mark : Option Nat) (position : Nat) : Bool :=
  match mark with
  | none => true
  | some through => decide (through < position)

structure Artefact where
  object : Nat
  mark : Option Nat
  deriving DecidableEq

def stamp (writerMark : Option Nat) (file : Artefact) : Artefact := { file with mark := writerMark }

def admitted (observed : List (Option Nat × Nat)) : Bool :=
  !observed.any (fun (mark, latest) => plannedBefore mark latest)

theorem a_publish_overtaken_at_its_final_check_is_refused {observed : List (Option Nat × Nat)}
    {mark : Option Nat} {position : Nat} (ledger : (mark, position) ∈ observed)
    (overtaken : plannedBefore mark position = true) : admitted observed = false := by
  have seen : observed.any (fun (mark, latest) => plannedBefore mark latest) = true :=
    List.any_eq_true.mpr ⟨(mark, position), ledger, overtaken⟩
  simp [admitted, seen]

def mustPatch (reached readClean : Bool) (file : Artefact) (position : Nat) : Bool :=
  reached && (!readClean || plannedBefore file.mark position)

theorem an_erase_after_the_final_check_still_requires_a_patch {writerMark : Option Nat}
    {position : Nat} (older : plannedBefore writerMark position = true) (file : Artefact) (readClean : Bool) :
    mustPatch true readClean (stamp writerMark file) position = true := by
  simp [mustPatch, stamp, older]

def dropped (views : List (List Artefact)) : List Artefact := views.flatMap id

def follow (patch : List Artefact) (view : List Artefact) : List Artefact :=
  view.filter fun artefact => decide (artefact ∉ patch)

theorem an_artefact_carried_by_a_subtree_view_is_listed_by_the_patch
    {views : List (List Artefact)} {view : List Artefact} {file : Artefact}
    (subtree : view ∈ views) (carried : file ∈ view) : file ∈ dropped views := by
  exact List.mem_flatMap.mpr ⟨view, subtree, carried⟩

theorem the_overlay_removes_exactly_the_artefacts_listed_by_its_patch
    (patch view : List Artefact) (file : Artefact) :
    file ∈ follow patch view ↔ file ∈ view ∧ file ∉ patch := by
  simp [follow]

def held (position : Nat) (view : List Artefact) : Bool :=
  view.any (fun artefact => plannedBefore artefact.mark position)

theorem an_audit_cannot_pass_while_a_stale_artefact_is_visible
    {position : Nat} {view : List Artefact} {file : Artefact}
    (visible : file ∈ view) (old : plannedBefore file.mark position = true) : held position view = true :=
  List.any_eq_true.mpr ⟨file, visible, old⟩

structure Block where
  digest : Nat
  statistics : List Nat

structure Metadata where
  directory : Nat → Block
  sketches : List Nat

def rebuildMetadata (old : Metadata) (patched : Nat → Option Block) : Metadata :=
  ⟨fun page => (patched page).getD (old.directory page), []⟩

theorem metadata_uses_the_replacement_block_and_clears_sketches
    (old : Metadata) (patched : Nat → Option Block) (page : Nat) (replacement : Block)
    (changed : patched page = some replacement) :
    (rebuildMetadata old patched).directory page = replacement ∧
      (rebuildMetadata old patched).sketches = [] := by
  simp [rebuildMetadata, changed]

theorem metadata_keeps_the_block_when_no_patch_replaces_it
    (old : Metadata) (patched : Nat → Option Block) (page : Nat) (untouched : patched page = none) :
    (rebuildMetadata old patched).directory page = old.directory page := by
  simp [rebuildMetadata, untouched]

inductive Failure where
  | contended | incident | other
  deriving DecidableEq

inductive Page where
  | contended | failed
  deriving DecidableEq

def pageFailure (failure : Failure) (near owed : Bool) : Option Page :=
  if near && owed then
    match failure with
    | .contended => some .contended
    | .other => some .failed
    | .incident => none
  else none

theorem contended_pages_exactly_when_near_and_owed (near owed : Bool) :
    pageFailure .contended near owed = some .contended ↔ near = true ∧ owed = true := by
  cases near <;> cases owed <;> decide

theorem an_incident_failure_does_not_raise_a_second_page (near owed : Bool) :
    pageFailure .incident near owed = none := by
  cases near <;> cases owed <;> rfl

theorem widening_the_upper_bound_cannot_delay_a_puncture_incident {thenNow upper deadline : Int}
    (widened : thenNow ≤ upper) (late : deadline < thenNow) : deadline < upper := by omega

end RTDB.Erase.DerivedCoverage
