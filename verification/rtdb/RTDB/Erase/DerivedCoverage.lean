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

def stillOwed (unresolved : List (Nat × Int)) (unread : List Nat) : List (Nat × Option Int) :=
  unresolved.map (fun (position, deadline) => (position, some deadline)) ++
    unread.map (fun position => (position, none))

theorem known_deadline_stays_owed {unresolved : List (Nat × Int)} {unread : List Nat}
    {position : Nat} {deadline : Int} (owed : (position, deadline) ∈ unresolved) :
    (position, some deadline) ∈ stillOwed unresolved unread :=
  List.mem_append.mpr (Or.inl (List.mem_map.mpr ⟨(position, deadline), owed, rfl⟩))

theorem unread_position_stays_owed {unresolved : List (Nat × Int)} {unread : List Nat}
    {position : Nat} (owed : position ∈ unread) : (position, none) ∈ stillOwed unresolved unread :=
  List.mem_append.mpr (Or.inr (List.mem_map.mpr ⟨position, owed, rfl⟩))

theorem loaded_current_stays_owed (unresolved : List (Nat × Int)) (unread : List Nat)
    (position : Nat) (deadline : Int) :
    (position, some deadline) ∈ stillOwed (unresolved ++ [(position, deadline)]) unread :=
  known_deadline_stays_owed (by simp)

theorem owed_position_is_unresolved_or_unread {unresolved : List (Nat × Int)} {unread : List Nat}
    {position : Nat} {deadline : Option Int} (owed : (position, deadline) ∈ stillOwed unresolved unread) :
    (∃ known, (position, known) ∈ unresolved) ∨ position ∈ unread := by
  rcases List.mem_append.mp owed with known | pending
  · obtain ⟨⟨p, deadline⟩, included, same⟩ := List.mem_map.mp known
    cases same
    exact Or.inl ⟨deadline, included⟩
  · obtain ⟨p, included, same⟩ := List.mem_map.mp pending
    cases same
    exact Or.inr included

def knownDeadline (held reread : Option Int) : Option Int := held.orElse (fun () => reread)

def pageFailure (failure : Failure) (withinMargin : Int → Bool) (deadline : Option Int) : Option Page :=
  if deadline.all withinMargin then
    match failure with
    | .contended => some .contended
    | .other => some .failed
    | .incident => none
  else none

def pages (failure : Failure) (withinMargin : Int → Bool) (reread : Nat → Option Int)
    (owed : List (Nat × Option Int)) : List (Nat × Page) :=
  owed.filterMap fun (position, held) =>
    (pageFailure failure withinMargin (knownDeadline held (reread position))).map (position, ·)

theorem page_names_an_owed_position {failure : Failure} {withinMargin : Int → Bool}
    {reread : Nat → Option Int} {owed : List (Nat × Option Int)} {position : Nat} {page : Page}
    (paged : (position, page) ∈ pages failure withinMargin reread owed) :
    ∃ held, (position, held) ∈ owed := by
  obtain ⟨⟨p, held⟩, included, selected⟩ := List.mem_filterMap.mp paged
  cases judged : pageFailure failure withinMargin (knownDeadline held (reread p)) with
  | none => simp [judged] at selected
  | some incident =>
    simp only [judged, Option.map_some, Option.some.injEq] at selected
    cases selected
    exact ⟨held, included⟩

theorem contended_pages_exactly_when_near_or_unknown (withinMargin : Int → Bool)
    (deadline : Option Int) :
    pageFailure .contended withinMargin deadline = some .contended ↔ deadline.all withinMargin = true := by
  cases judged : deadline.all withinMargin <;> simp [pageFailure, judged]

theorem other_failures_page_exactly_when_near_or_unknown (withinMargin : Int → Bool)
    (deadline : Option Int) :
    pageFailure .other withinMargin deadline = some .failed ↔ deadline.all withinMargin = true := by
  cases judged : deadline.all withinMargin <;> simp [pageFailure, judged]

theorem an_unreadable_deadline_pages (withinMargin : Int → Bool) :
    pageFailure .contended withinMargin (knownDeadline none none) = some .contended ∧
      pageFailure .other withinMargin (knownDeadline none none) = some .failed := by
  exact ⟨rfl, rfl⟩

theorem an_incident_failure_does_not_raise_a_second_page (withinMargin : Int → Bool)
    (deadline : Option Int) : pageFailure .incident withinMargin deadline = none := by
  cases judged : deadline.all withinMargin <;> simp [pageFailure, judged]

theorem widening_the_upper_bound_cannot_delay_a_puncture_incident {thenNow upper deadline : Int}
    (widened : thenNow ≤ upper) (late : deadline < thenNow) : deadline < upper := by omega

end RTDB.Erase.DerivedCoverage
