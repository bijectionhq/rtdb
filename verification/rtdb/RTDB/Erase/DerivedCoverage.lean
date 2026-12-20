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

/-- Observations for one slot, independent of the listing.
Only the last two cuts reach finish. A stop before the final publish remains loaded. -/
inductive Visit where
  | unread
  | loaded (deadline : Int)
  | archived (deadline : Int) (reviewed : Bool)
  | published (deadline : Int) (auditFailed unfinished behind staging waitingDisposal : Bool)

def Visit.deadline : Visit → Option Int
  | .unread => none
  | .loaded d | .archived d _ | .published d _ _ _ _ _ => some d

def Visit.pending : Visit → Bool
  | .unread | .loaded _ => true
  | .archived _ reviewed => !reviewed
  | .published _ failed unfinished behind staged departed =>
      failed || unfinished || behind || staged || departed

/-- Raw stored entry keys at a stable retirement frontier, before the pass loads any subjects.
The hosted mark is read before listing. Missing or unstable inventory is a refused input. -/
def outstanding (stored : List Nat) (retired mark : Option Nat) (visit : Nat → Visit) :=
  (stored.eraseDups.filter fun p =>
    retired.all (fun r => decide (r < p)) && mark.any (fun m => decide (p ≤ m)) &&
    (visit p).pending).map fun p => (p, (visit p).deadline)

theorem outstanding_exact (stored : List Nat) (retired mark : Option Nat) (visit : Nat → Visit)
    (p : Nat) (d : Option Int) :
    (p, d) ∈ outstanding stored retired mark visit ↔
      p ∈ stored ∧ (∀ r, retired = some r → r < p) ∧ (∃ m, mark = some m ∧ p ≤ m) ∧
        (visit p).pending = true ∧ (visit p).deadline = d := by
  unfold outstanding
  constructor
  · intro found
    obtain ⟨q, selected, eq⟩ := List.mem_map.mp found
    cases eq
    cases retired <;> cases mark <;>
      simp [List.mem_filter, List.mem_eraseDups, and_assoc] at selected ⊢
    all_goals exact selected
  · rintro ⟨storedAt, live, committed, pending, rfl⟩
    obtain ⟨m, rfl, bound⟩ := committed
    refine List.mem_map.mpr ⟨p, ?_, rfl⟩
    have active : retired.all (fun r => decide (r < p)) = true := by
      cases retired with
      | none => rfl
      | some r => exact decide_eq_true (live r rfl)
    exact List.mem_filter.mpr ⟨List.mem_eraseDups.mpr storedAt,
      Bool.and_eq_true_iff.mpr ⟨Bool.and_eq_true_iff.mpr ⟨active, decide_eq_true bound⟩, pending⟩⟩

theorem interrupted_prefix (stored : List Nat) (retired : Option Nat) (mark p : Nat)
    (visit : Nat → Visit) (listed : p ∈ stored) (live : ∀ r, retired = some r → r < p)
    (committed : p ≤ mark) (stop : visit p = .unread ∨ ∃ d, visit p = .loaded d) :
    (p, (visit p).deadline) ∈ outstanding stored retired (some mark) visit := by
  apply (outstanding_exact ..).mpr
  refine ⟨listed, live, ⟨mark, rfl, committed⟩, ?_, rfl⟩
  rcases stop with h | ⟨d, h⟩ <;> simp [h, Visit.pending]

theorem overlapping_holds_page_one_slot :
    outstanding [2, 4, 6, 8, 10, 12] (some 2) (some 10)
      (fun p => match p with
        | 4 => .archived 40 true
        | 6 => .published 60 false false true true false
        | 8 => .loaded 80
        | _ => .unread) = [(6, some 60), (8, some 80), (10, none)] := by decide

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

theorem unread_failure_pages (stored : List Nat) (retired : Option Nat) (mark p : Nat)
    (visit : Nat → Visit) (listed : p ∈ stored) (live : ∀ r, retired = some r → r < p)
    (committed : p ≤ mark) (unread : visit p = .unread)
    (margin : Int → Bool) (reread : Nat → Option Int) (missing : reread p = none) :
    (p, Page.failed) ∈ pages .other margin reread (outstanding stored retired (some mark) visit) := by
  have owed := interrupted_prefix stored retired mark p visit listed live committed (.inl unread)
  rw [unread] at owed
  exact List.mem_filterMap.mpr ⟨(p, none), owed, by simp [missing, knownDeadline, pageFailure]⟩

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
