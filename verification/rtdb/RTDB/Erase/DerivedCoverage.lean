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
  | published (deadline : Int) (auditFailed unfinished behind staging waitingDisposal lost : Bool)

def Visit.deadline : Visit → Option Int
  | .unread => none
  | .loaded d | .archived d _ | .published d _ _ _ _ _ _ => some d

def Visit.pending : Visit → Bool
  | .unread | .loaded _ => true
  | .archived _ reviewed => !reviewed
  | .published _ failed unfinished behind staged departed lost =>
      lost || failed || unfinished || behind || staged || departed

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
        | 6 => .published 60 false false true true false false
        | 8 => .loaded 80
        | _ => .unread) = [(6, some 60), (8, some 80), (10, none)] := by decide

/-- The selected effects of each committed record produce either no notice or
the exact erase position and deadline. Controls do not clear a prior notice. -/
def foldedNotice (records : List (Option (Nat × Int))) :=
  records.foldl (fun prior next => next.orElse (fun () => prior)) (none : Option (Nat × Int))

def publicationDebt (records : List (Option (Nat × Int))) (mark : Option Nat) :=
  (foldedNotice records).filter fun notice => plannedBefore mark notice.1

theorem commit_survives_repeated_stops (prior : List (Option (Nat × Int))) (p : Nat) (d : Int)
    (mark : Option Nat) (behind : plannedBefore mark p = true) (interruptions : Nat) :
    publicationDebt (prior ++ [some (p, d)] ++ List.replicate interruptions none) mark =
      some (p, d) := by
  have unchanged : (List.replicate interruptions (none : Option (Nat × Int))).foldl
      (fun old next => next.orElse (fun () => old)) (some (p, d)) = some (p, d) := by
    induction interruptions with
    | zero => rfl
    | succ n ih => simpa [List.replicate_succ] using ih
  unfold publicationDebt foldedNotice
  rw [List.foldl_append, List.foldl_append]
  change ((List.replicate interruptions (none : Option (Nat × Int))).foldl
    (fun old next => next.orElse (fun () => old)) (some (p, d))).filter
      (fun notice => plannedBefore mark notice.1) = _
  rw [unchanged]
  simp [behind]

/-- At the pre-entry cut both issuers present the empty listing and no mark.
No function of these inputs can decide whether to reconstruct the notice. -/
theorem listing_cannot_recover_the_fold
    (recover : List Nat → Option Nat → Option (Nat × Int)) :
    ¬ (recover [] none = publicationDebt [] none ∧
       recover [] none = publicationDebt [some (7, 40)] none) := by
  rintro ⟨empty, committed⟩
  have same := empty.symm.trans committed
  change (none : Option (Nat × Int)) = some (7, 40) at same
  cases same

/-- Only archived work can finish behind an interrupted rewrite.
An ordinary close or a failed review keeps the loaded deadline. -/
def resumeUnread (header : Option Int) (archive : Option Bool) : Visit :=
  match header, archive with
  | none, _ => .unread
  | some d, none => .loaded d
  | some d, some reviewed => .archived d reviewed

theorem unread_recovery_exact (header : Option Int) (archive : Option Bool) :
    (resumeUnread header archive).pending = false ↔
      header.isSome = true ∧ archive = some true := by
  cases header <;> cases archive <;> simp [resumeUnread, Visit.pending]

/-- A service prefix counts returned calls, including errors. A failed
predecessor consumes one visit and cannot consume the tail's visits. -/
def recoveryOffers (stored : List Nat) (retired mark : Option Nat)
    (visit : Nat → Visit) (budget : Nat) :=
  ((outstanding stored retired mark visit).filter (fun row => row.2.isNone)).take budget

theorem full_pass_offers_every_unread (stored : List Nat) (retired : Option Nat)
    (mark p : Nat) (visit : Nat → Visit) (listed : p ∈ stored)
    (live : ∀ r, retired = some r → r < p) (committed : p ≤ mark)
    (unread : visit p = .unread) (budget : Nat)
    (enough : (outstanding stored retired (some mark) visit).length ≤ budget) :
    (p, none) ∈ recoveryOffers stored retired (some mark) visit budget := by
  have owed := interrupted_prefix stored retired mark p visit listed live committed (.inl unread)
  rw [unread] at owed
  unfold recoveryOffers
  have bound : ((outstanding stored retired (some mark) visit).filter
      (fun row => row.2.isNone)).length ≤ budget :=
    Nat.le_trans (List.length_filter_le ..) enough
  rw [List.take_of_length_le bound]
  exact List.mem_filter.mpr ⟨owed, rfl⟩

/-- If every attempt stops before the second header, even repeated
enumeration of a complete stable inventory cannot offer it. -/
theorem repeated_short_visits_miss_the_tail (attempts : Nat) :
    ∀ n < attempts, (8, none) ∉ recoveryOffers [4, 8] none (some 8) (fun _ => .unread) 1 := by
  intro _ _
  decide

/-- A nonempty work count can coexist with a lost page. Every matching
claim must check that pass's loss observation before using its work. -/
def sweptLoss (changed claimed lost : Bool) : Option Bool :=
  if changed || (claimed && !lost) then some lost else none

def dischargeClaim (work : Option Bool) (staged : Bool) : Bool :=
  work == some false && !staged

theorem claim_discharge_exact (changed lost staged : Bool) :
    dischargeClaim (sweptLoss changed true lost) staged = true ↔
      lost = false ∧ staged = false := by
  cases changed <;> cases lost <;> cases staged <;> decide

theorem partial_work_is_not_settlement :
    (sweptLoss true true true).isSome = true ∧
    dischargeClaim (sweptLoss true true true) false = false ∧
    (Visit.published 60 false false false false false true).pending = true := by decide

def pageFailure (failure : Failure) (withinMargin : Int → Bool) (deadline : Option Int) : Option Page :=
  if deadline.all withinMargin then
    match failure with
    | .contended => some .contended
    | .other => some .failed
    | .incident => none
  else none

def pages (failure : Failure) (withinMargin : Int → Bool)
    (owed : List (Nat × Option Int)) : List (Nat × Page) :=
  owed.filterMap fun (position, held) =>
    (pageFailure failure withinMargin held).map (position, ·)

theorem page_names_an_owed_position {failure : Failure} {withinMargin : Int → Bool}
    {owed : List (Nat × Option Int)} {position : Nat} {page : Page}
    (paged : (position, page) ∈ pages failure withinMargin owed) :
    ∃ held, (position, held) ∈ owed := by
  obtain ⟨⟨p, held⟩, included, selected⟩ := List.mem_filterMap.mp paged
  cases judged : pageFailure failure withinMargin held with
  | none => simp [judged] at selected
  | some incident =>
    simp only [judged, Option.map_some, Option.some.injEq] at selected
    cases selected
    exact ⟨held, included⟩

theorem unread_failure_pages (stored : List Nat) (retired : Option Nat) (mark p : Nat)
    (visit : Nat → Visit) (listed : p ∈ stored) (live : ∀ r, retired = some r → r < p)
    (committed : p ≤ mark) (unread : visit p = .unread)
    (margin : Int → Bool) :
    (p, Page.failed) ∈ pages .other margin (outstanding stored retired (some mark) visit) := by
  have owed := interrupted_prefix stored retired mark p visit listed live committed (.inl unread)
  rw [unread] at owed
  exact List.mem_filterMap.mpr ⟨(p, none), owed, by simp [pageFailure]⟩

theorem contended_pages_exactly_when_near_or_unknown (withinMargin : Int → Bool)
    (deadline : Option Int) :
    pageFailure .contended withinMargin deadline = some .contended ↔ deadline.all withinMargin = true := by
  cases judged : deadline.all withinMargin <;> simp [pageFailure, judged]

theorem other_failures_page_exactly_when_near_or_unknown (withinMargin : Int → Bool)
    (deadline : Option Int) :
    pageFailure .other withinMargin deadline = some .failed ↔ deadline.all withinMargin = true := by
  cases judged : deadline.all withinMargin <;> simp [pageFailure, judged]

theorem an_unreadable_deadline_pages (withinMargin : Int → Bool) :
    pageFailure .contended withinMargin none = some .contended ∧
      pageFailure .other withinMargin none = some .failed := by
  exact ⟨rfl, rfl⟩

theorem an_incident_failure_does_not_raise_a_second_page (withinMargin : Int → Bool)
    (deadline : Option Int) : pageFailure .incident withinMargin deadline = none := by
  cases judged : deadline.all withinMargin <;> simp [pageFailure, judged]

theorem widening_the_upper_bound_cannot_delay_a_puncture_incident {thenNow upper deadline : Int}
    (widened : thenNow ≤ upper) (late : deadline < thenNow) : deadline < upper := by omega

end RTDB.Erase.DerivedCoverage
