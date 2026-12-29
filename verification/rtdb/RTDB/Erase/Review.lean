import RTDB.Erase.FrameBound
import RTDB.Erase.Images
import RTDB.Erase.Live

/-!
# What a finished review proves

`Live.Archive.Ready` asks that every member of the cohort be in the review's `frames` and `images`. By itself that says
only that two lists hold a name. This file says what production records before it adds one: `FramesReviewed` is the
evidence behind a `FramesDestroyed` record and `ImagesReviewed` the evidence behind an `ImagesRetired` record.
`ready_cohort_holds_nothing` then concludes that no member keeps a readable frame or a stored object the erase covers.

`settled_window_is_complete` is the same for the family receipt, whose decision is `receipt::window::discharge`.
-/

namespace RTDB.Erase.Review

inductive CatalogWalk where
  | current
  | birth
  | own

def PageGone (missing punctured : Bool) : Prop :=
  missing = true ∨ punctured = true

def pageGap (walk : CatalogWalk) (damaged went : Bool) : Prop :=
  match walk with
  | .current => False
  | .birth => went = true
  | .own => damaged = true ∨ went = true

theorem a_birth_gap_requires_loss_of_bytes_or_key (damaged missing punctured : Bool) :
    pageGap .birth damaged (missing || punctured) ↔ PageGone missing punctured := by
  simp [pageGap, PageGone]

theorem a_current_page_failure_never_becomes_a_gap (damaged went : Bool) :
    ¬ pageGap .current damaged went := by
  simp [pageGap]

theorem only_the_original_names_pass_damage_alone (walk : CatalogWalk) :
    pageGap walk true false ↔ walk = .own := by
  cases walk <;> simp [pageGap]

/-- What a member holds: its log, which frames are destroyed, its objects, and where each came from. -/
structure Member (Object : Type) where
  log : List FrameBound.Frame
  destroyed : FrameBound.Frame → Prop
  stored : Object → Prop
  source : Object → Images.Source
  covered : Object → Prop

/-- The evidence of `FramesDestroyed`. An open log is bounded by a published root that reflects the erase
(`BoundingRoot::judge`), a closed one by its end. The drop journal then reaches the bound. -/
inductive FramesReviewed {Object : Type} (erased : Int) (m : Member Object) : Prop where
  | open_ (root : FrameBound.Root) (first : Nat) (bounds : root.Bounds erased) (order : root.Precedes m.log)
      (refuses : root.Refuses m.log) (dropped : ∀ f ∈ m.log, f.position ≤ max root.through first → m.destroyed f)
  | closed (ends : Nat) (later : ∀ f ∈ m.log, ends < f.position → erased < f.time ∧ f.carries = false)
      (dropped : ∀ f ∈ m.log, f.position ≤ ends → m.destroyed f)

/-- The evidence of `ImagesRetired`: bounds from roots that all reflect the erase, and every stored object accepted
under them. -/
structure ImagesReviewed {Object : Type} (m : Member Object) : Prop where
  review : ∃ roots resolved bounds, Images.Sound roots resolved bounds ∧
    Images.Writes m.source m.covered roots resolved ∧ ∀ o, m.stored o → Images.Accepts roots bounds (m.source o)

theorem reviewed_frames_are_destroyed {Object : Type} {erased : Int} {m : Member Object}
    (reviewed : FramesReviewed erased m) : ∀ f ∈ m.log, FrameBound.Covered erased f → m.destroyed f := by
  cases reviewed with
  | open_ root first bounds order refuses dropped =>
    exact FrameBound.destroyed_below_bound bounds order refuses dropped
  | closed ends later dropped =>
    intro f inLog covered
    exact dropped f inLog (FrameBound.closed_log_bounds later f inLog covered)

theorem reviewed_images_hold_nothing {Object : Type} {m : Member Object} (reviewed : ImagesReviewed m) :
    ∀ o, m.stored o → ¬ m.covered o := by
  obtain ⟨roots, resolved, bounds, sound, writes, accepted⟩ := reviewed.review
  exact Images.accepted_review_holds_nothing sound writes m.stored accepted

/-- **A ready cohort holds nothing the erase covers.** -/
theorem ready_cohort_holds_nothing {Object : Type} {erased : Int} (members : Nat → Member Object)
    {current : Live.Archive.Cohort} {work : Live.Archive.Review} (ready : Live.Archive.Ready current work)
    (frames : ∀ db ∈ work.frames, FramesReviewed erased (members db))
    (images : ∀ db ∈ work.images, ImagesReviewed (members db)) :
    ∀ db ∈ current.members,
      (∀ f ∈ (members db).log, FrameBound.Covered erased f → (members db).destroyed f) ∧
      ∀ o, (members db).stored o → ¬ (members db).covered o := by
  intro db inCohort
  obtain ⟨framed, imaged⟩ := ready.2.2.2 db inCohort
  exact ⟨reviewed_frames_are_destroyed (frames db framed), reviewed_images_hold_nothing (images db imaged)⟩

def CoversAudit (knewRoots answered : Bool) : Prop :=
  knewRoots = true ∧ answered = true

def RepeatWalk (reached answered : Bool) : Prop :=
  reached = false ∧ answered = false

/-- Two incomplete walks cannot substitute for one that witnessed both sets of obligations. -/
theorem a_missing_witness_prevents_reuse {Walk : Type} (walks : List Walk)
    (knows answers : Walk → Bool)
    (missing : ∀ w ∈ walks, knows w = false ∨ answers w = false) :
    ¬ ∃ w ∈ walks, CoversAudit (knows w) (answers w) := by
  rintro ⟨w, present, roots, passes⟩
  simpa [roots, passes] using missing w present

theorem a_later_failure_requires_a_fresh_record (roots : Bool) :
    ¬ CoversAudit roots false ∧ RepeatWalk false false ∧ ¬ RepeatWalk true false := by
  simp [CoversAudit, RepeatWalk]

/-- Every issuer's links are followed, but only the issuer under review owns a replacement. -/
def OwnPatch (issuer : Nat) (author : Option Nat) : Prop := author = some issuer

def overlayAfter {PageMap : Type} (previous patch : Option PageMap) (writesData : Bool) : Option PageMap :=
  match writesData, patch with
  | true, _ => none
  | false, some updated => some updated
  | false, none => previous

def replacementData {Data : Type} (previous patch : Option Data) : Option Data :=
  match patch with
  | none => previous
  | some data => some data

def KeepArtefact (ownerMatches : Option Bool) : Prop := ownerMatches = some true

theorem replacement_severs_prior_pages {Data PageMap : Type}
    (prior : Option Data) (next : Data) (pages patch : Option PageMap) :
    replacementData prior (some next) = some next ∧ overlayAfter pages patch true = none := by
  exact ⟨rfl, rfl⟩

theorem a_metadata_only_patch_keeps_data_but_requires_its_own_artefacts {Data : Type}
    (prior : Option Data) :
    replacementData prior none = prior ∧ KeepArtefact (some true) ∧
      ¬ KeepArtefact (some false) ∧ ¬ KeepArtefact none := by
  simp [replacementData, KeepArtefact]

#print axioms replacement_severs_prior_pages
#print axioms a_metadata_only_patch_keeps_data_but_requires_its_own_artefacts

def RefreshView (followed leased : Bool) : Prop := followed = true ∧ leased = true

theorem a_leased_replacement_forgets_the_old_overlay {PageMap : Type}
    (previous patch later : Option PageMap) :
    RefreshView true true ∧ overlayAfter (overlayAfter previous patch true) later false = later := by
  refine ⟨⟨rfl, rfl⟩, ?_⟩
  cases later <;> rfl

#print axioms a_leased_replacement_forgets_the_old_overlay

def priorData {Key : Type} (writes : Bool) (prior : Option Key) : Except Unit (Option Key) :=
  match writes, prior with
  | false, _ => .ok none
  | true, none => .error ()
  | true, some key => .ok (some key)

theorem a_data_replacement_identifies_both_ends {Key : Type} {issuer : Nat} {author : Option Nat}
    {prior : Option Key} {removed : Option Key} (ours : OwnPatch issuer author)
    (accounted : priorData true prior = .ok removed) :
    author = some issuer ∧ ∃ key, prior = some key ∧ removed = some key := by
  refine ⟨ours, ?_⟩
  cases prior with
  | none => cases accounted
  | some key =>
    have same : some key = removed := Except.ok.inj accounted
    exact ⟨key, rfl, same.symm⟩

#print axioms a_data_replacement_identifies_both_ends

/-- A failed metadata lookup can lead to a footer read only for a lost key. -/
def footerPermission {E : Type} (lost : Bool) (reason : E) : Except E Unit :=
  if lost then .ok () else .error reason

theorem footer_requires_key_loss {E : Type} (lost : Bool) (reason : E) :
    (footerPermission lost reason = .ok () ↔ lost = true) ∧
      (lost = false → footerPermission lost reason = .error reason) := by
  cases lost <;> simp [footerPermission]

/-- A row version belongs to a shared commit only through the last common ancestor cut. -/
def SharedCommit (shared : Option Nat) (version : Nat) : Prop :=
  ∃ cut, shared = some cut ∧ version ≤ cut

def sliceStart (slice : Option Int) : Int := slice.getD (-9223372036854775808)

def sectionFailure {E : Type} (punctured : Bool) (reason : E) : Except E Unit :=
  if punctured then .ok () else .error reason

theorem a_later_commit_is_distinct {cut version : Nat} (later : cut < version) :
    ¬ SharedCommit (some cut) version := by
  simp [SharedCommit, Nat.not_le.mpr later]

theorem only_a_later_slice_is_hidden (slice : Option Int) (cap : Int)
    (valid : -9223372036854775808 ≤ cap) :
    cap < sliceStart slice ↔ ∃ start, slice = some start ∧ cap < start := by
  cases slice <;> simp [sliceStart, Int.not_lt.mpr valid]

theorem a_refused_section_stops_review {E : Type} (reason : E) :
    sectionFailure false reason = .error reason ∧ sectionFailure true reason = .ok () := by
  exact ⟨rfl, rfl⟩

/-- A row with unreadable units may belong to the erase unless its slot is already named. -/
def NeedsReading (whole before named : Bool) : Prop :=
  (whole = true ∨ before = true) ∧ named = false

/-- A clean reading is reusable for this role on the same object and source cut. -/
inductive ReadRole where
  | subjects
  | attachment
  | below (limit : Nat)
  | whole

def readRole (attached : Bool) (unnamed : Option Nat) : ReadRole :=
  if unnamed = some 18446744073709551615 then .whole
  else if attached then .attachment
  else match unnamed with
    | none => .subjects
    | some limit => .below limit

theorem a_local_read_cannot_settle_undone_history (attached : Bool) :
    readRole attached (some 18446744073709551615) ≠ readRole true none ∧
      NeedsReading true false false ∧ ¬ NeedsReading false false false := by
  simp [readRole, NeedsReading]

theorem a_bounded_read_remembers_its_limit {left right : Nat}
    (first : left < 18446744073709551615) (second : right < 18446744073709551615)
    (same : readRole false (some left) = readRole false (some right)) : left = right := by
  simpa [readRole, Nat.ne_of_lt first, Nat.ne_of_lt second] using same

/-- A positive finding fails immediately. Otherwise the search waits for all relevant rows. -/
def LeftOpen (found judged : Bool) : Prop := found = false ∧ judged = false

inductive Reading where
  | clean
  | unread
  | holds

def NeedsLedger (versions unread : Nat) : Prop := versions ≠ 0 ∨ unread ≠ 0

def OutOfReach (units reached : Bool) : Prop := units = false ∧ reached = false

def verdict (holds : Bool) : Reading := if holds then .holds else .clean

def cached (clean unread held : Bool) : Option Reading :=
  if clean then some .clean else if unread then some .unread else if held then some .holds else none

def combine : Reading → Reading → Reading
  | .holds, _ | _, .holds => .holds
  | .unread, _ | _, .unread => .unread
  | .clean, .clean => .clean

theorem clean_join_requires_both (left right : Reading) :
    combine left right = .clean ↔ left = .clean ∧ right = .clean := by
  cases left <;> cases right <;> simp [combine]

theorem only_a_judged_miss_caches_clean (found judged : Bool) :
    cached (judged && !found) (!judged && !found) found = some .clean ↔
      judged = true ∧ verdict found = .clean := by
  cases found <;> cases judged <;> simp [cached, verdict]

theorem unread_candidates_require_the_ledger {versions unread : Nat} (waiting : 0 < unread)
    (other : Reading) :
    NeedsLedger versions unread ∧ combine other .unread ≠ .clean := by
  exact ⟨Or.inr (Nat.ne_of_gt waiting), fun h => by cases ((clean_join_requires_both _ _).mp h).2⟩

#print axioms clean_join_requires_both
#print axioms only_a_judged_miss_caches_clean
#print axioms unread_candidates_require_the_ledger

theorem an_unread_candidate_prevents_a_clean_answer {whole before named judged : Bool}
    (candidate : NeedsReading whole before named)
    (complete : judged = true → ¬ NeedsReading whole before named) :
    LeftOpen false judged := by
  refine ⟨rfl, ?_⟩
  cases h : judged with
  | false => rfl
  | true => exact False.elim (complete h candidate)

/-- A missing ledger or an undecodable key gives no exclusion. -/
def AsksLiveEnd (taken : Option Bool) : Prop :=
  taken ≠ some false

theorem a_skipped_live_end_was_excluded {taken : Option Bool} (skipped : ¬ AsksLiveEnd taken) :
    taken = some false := by
  by_cases excluded : taken = some false
  · exact excluded
  · exact False.elim (skipped excluded)

#print axioms a_skipped_live_end_was_excluded

/-- A missing image or unresolved erase supplies no turn reading. -/
def RootNeedsWriter (turn : Option Bool) : Prop :=
  turn ≠ some false

theorem a_quiet_review_has_a_clear_reading_for_every_root {Root : Type} (roots : List Root)
    (turn : Root → Option Bool) (quiet : ∀ root ∈ roots, ¬ RootNeedsWriter (turn root)) :
    ∀ root ∈ roots, turn root = some false := by
  intro root kept
  simpa [RootNeedsWriter] using quiet root kept

def NoResolution (units : Nat) (resolves : Bool) : Prop := units = 0 ∨ resolves = true

def NeedsEvidence (ended unposted owing : Bool) : Prop :=
  ended = false ∧ unposted = false ∧ owing = false

inductive PostingRead where
  | retired
  | current (shown : Bool)

def ResolutionShown (reading : PostingRead) : Prop :=
  reading ≠ .current false

def AllShown (remaining : Option Nat) : Prop :=
  remaining = some 0

/-- Every successful step spends one named obligation against the same image. -/
inductive PostingReview : Nat → List PostingRead → Nat → Prop where
  | empty (left : Nat) : PostingReview left [] left
  | step {before left : Nat} {reading : PostingRead} {rest : List PostingRead}
      (seen : ResolutionShown reading) (more : PostingReview before rest left) :
      PostingReview (before + 1) (reading :: rest) left

theorem a_completed_posting_review_accounts_for_every_entry {count left : Nat} {readings : List PostingRead}
    (review : PostingReview count readings left) (complete : AllShown (some left)) :
    count = readings.length ∧ ∀ reading ∈ readings, ResolutionShown reading := by
  revert complete
  induction review with
  | empty => simp [AllShown]
  | step seen _ ih =>
    intro complete
    obtain ⟨length, covered⟩ := ih complete
    exact ⟨by simp [length], List.forall_mem_cons.mpr ⟨seen, covered⟩⟩

inductive LogReading where
  | «open» (owed : Bool)
  | parked (accounted named : Bool)

def PruneLog : LogReading → Prop
  | .«open» owed => owed = true
  | .parked accounted named => accounted = false ∨ named = false

/-- A parked log needs no writer exactly when any node can retire it. -/
theorem a_quiet_log_owes_nothing_or_goes_without_a_writer (owed accounted named : Bool) :
    (¬ PruneLog (.«open» owed) ↔ owed = false) ∧
      (¬ PruneLog (.parked accounted named) ↔ accounted = true ∧ named = true) := by
  cases owed <;> cases accounted <;> cases named <;> simp [PruneLog]

def CanReviewHistory (pending : Nat) (forkEdge : Bool) : Prop :=
  pending = 0 ∧ forkEdge = false

inductive HistoryCopy where
  | selected
  | empty
  | birth
  | unconfirmed
  | pruned (archiveBelow : Bool)

/-- The selected root already passed its own floor and archive checks. -/
def HistoryBlocked (copy : HistoryCopy) : Prop :=
  copy ≠ .selected ∧ copy ≠ .empty ∧ copy ≠ .pruned false

theorem a_history_review_requires_every_other_catalog_pruned
    {pending : Nat} {forkEdge : Bool} {copies : List HistoryCopy}
    (ready : CanReviewHistory pending forkEdge)
    (clear : ∀ copy ∈ copies, ¬ HistoryBlocked copy) :
    pending = 0 ∧ forkEdge = false ∧
      ∀ copy ∈ copies, copy ≠ .selected → copy ≠ .empty → copy = .pruned false := by
  refine ⟨ready.1, ready.2, ?_⟩
  intro copy retained other catalog
  by_cases pruned : copy = .pruned false
  · exact pruned
  · exact False.elim (clear copy retained ⟨other, catalog, pruned⟩)

def RecheckPostings (leaves : Bool) (edits : Nat) : Prop := leaves = false ∧ 0 < edits

def ClearToWrite (waiting : Nat) : Prop := waiting = 0

def RootWait (ended unposted owing shown : Bool) : Prop :=
  ended = false ∧ unposted = false ∧ ¬ (NeedsEvidence ended unposted owing ∧ shown = true)

/-- A unit erase includes itself in the wait.
    For a live member with postings, skipping the image check because it owes work leaves a waiter. -/
theorem an_owing_member_blocks_a_posting_swap {Db : Type} {member : Db} {waiting : List Db}
    {units edits : Nat} (shown : Bool) (hasUnits : 0 < units) (writes : 0 < edits)
    (counted : ¬ NoResolution units false → RootWait false false true shown → member ∈ waiting) :
    RecheckPostings false edits ∧ ¬ ClearToWrite waiting.length := by
  have owes : ¬ NoResolution units false := by simp [NoResolution, Nat.ne_of_gt hasUnits]
  have blocked := counted owes (by simp [RootWait, NeedsEvidence])
  refine ⟨⟨rfl, writes⟩, ?_⟩
  simpa [ClearToWrite] using List.ne_nil_of_mem blocked

def AnswersForRows (units : Nat) (deferred : Bool) : Prop :=
  0 < units ∧ deferred = false

def Asked (covers erased : Nat) : Prop := erased ≤ covers

def searchCredit (passed : Bool) (read : Option Nat) : Option Nat :=
  if passed then read else none

def SearchOwed (units : Nat) (deferred : Bool) (erased : Nat) (searched : Option Nat) (gone : Bool) : Prop :=
  AnswersForRows units deferred ∧ gone = false ∧
    ¬ ∃ through, searched = some through ∧ Asked through erased

/-- Without prior credit or disposal, a live erase gets its search only from a passed audit
that reached a root at or beyond this erase. -/
theorem live_search_requires_pass {units erased : Nat} {deferred passed : Bool} {read : Option Nat}
    (answers : AnswersForRows units deferred) :
    ¬ SearchOwed units deferred erased (searchCredit passed read) false ↔
      passed = true ∧ ∃ through, read = some through ∧ erased ≤ through := by
  cases passed <;> cases read <;> simp [SearchOwed, answers, searchCredit, Asked]

/-- Only a complete reading can certify that a relative has no unnamed files. -/
def sharedFindings (missed : Nat) (unfinished : Bool) : Option Nat :=
  if missed = 0 then (if unfinished then none else some 0) else some missed

theorem incomplete_search_preserves_findings (missed : Nat) :
    sharedFindings missed true ≠ some 0 ∧
    (0 < missed → sharedFindings missed true = some missed) := by
  cases missed <;> simp [sharedFindings]

/-- Each register and the independent listing can witness a surviving root. -/
def HasRoot (live pending : Nat) (birth : Bool) (listed : Nat) : Prop :=
  0 < live ∨ 0 < pending ∨ birth = true ∨ 0 < listed

/-- Only an unadmitted fork or an admitted disposal explains a missing birth record. -/
def MayLackBirth (fork disposal : Option Bool) : Prop :=
  fork = some false ∨ disposal = some true

theorem a_missing_birth_after_admission_requires_a_disposal {fork disposal : Option Bool}
    (born : fork ≠ some false) (released : MayLackBirth fork disposal) :
    disposal = some true := by
  exact Or.resolve_left released born

/-- A relative still owes a search until its disposal settles or its final reading rules out every root. -/
def RelativeGone (settled : Bool) (endedRoots : Option Bool) : Prop :=
  settled = true ∨ endedRoots = some false

theorem a_relative_with_a_root_needs_a_search {live pending listed : Nat} {birth roots : Bool}
    (seen : roots = true ↔ HasRoot live pending birth listed)
    (held : HasRoot live pending birth listed) : ¬ RelativeGone false (some roots) := by
  simp [RelativeGone, seen.mpr held]

def IssuerOver (ended closed uploading roots : Bool) : Prop :=
  ended = true ∧ closed = true ∧ uploading = false ∧ roots = false

theorem ended_search_has_no_root {live pending listed : Nat} {birth ended closed uploading roots : Bool}
    (seen : roots = true ↔ HasRoot live pending birth listed)
    (over : IssuerOver ended closed uploading roots) :
    live + pending + listed = 0 ∧ birth = false ∧ closed = true ∧ uploading = false := by
  obtain ⟨_, fenced, quiet, empty⟩ := over
  have absent : ¬ HasRoot live pending birth listed := fun h => Bool.noConfusion (empty.symm.trans (seen.mpr h))
  unfold HasRoot at absent
  refine ⟨by omega, ?_, fenced, quiet⟩
  cases h : birth with
  | false => rfl
  | true => exact False.elim (absent (.inr (.inr (.inl h))))

/-- Each finding is counted separately. A pass with no findings still needs a complete reading. -/
def AuditPassed (files held replaced sketches sections records unnamed : Nat) (unfinished : Bool) : Prop :=
  files = 0 ∧ held = 0 ∧ replaced = 0 ∧ sketches = 0 ∧ sections = 0 ∧ records = 0 ∧ unnamed = 0 ∧ unfinished = false

/-- Every object the audit was required to read has been judged, provided the walk reports every
omitted read and counts every positive finding in one of the seven categories. -/
theorem passed_audit_clears_every_obligation {Object : Type} (required : Object → Prop)
    (judged holds : Object → Bool) {files held replaced sketches sections records unnamed : Nat} {unfinished : Bool}
    (passed : AuditPassed files held replaced sketches sections records unnamed unfinished)
    (unread : ∀ o, required o → LeftOpen (holds o) (judged o) → unfinished = true)
    (counted : ∀ o, required o → holds o = true →
      0 < files + held + replaced + sketches + sections + records + unnamed) :
    ∀ o, required o → judged o = true ∧ holds o = false := by
  intro o needed
  obtain ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, finished⟩ := passed
  have clean : holds o = false := by
    cases h : holds o with
    | false => rfl
    | true => exact False.elim (by simpa using counted o needed h)
  refine ⟨?_, clean⟩
  cases h : judged o with
  | true => rfl
  | false => exact Bool.noConfusion (finished.symm.trans (unread o needed ⟨clean, h⟩))

def RecordSweep (patched punctured sketches sections : Nat) (claimed lost : Bool) : Prop :=
  patched > 0 ∨ punctured > 0 ∨ sketches > 0 ∨ sections > 0 ∨ (claimed = true ∧ lost = false)

def StagingHit (covered intersects : Bool) : Prop := covered = false ∧ intersects = true

theorem an_empty_sweep_requires_a_lossless_claim (claimed lost : Bool) :
    RecordSweep 0 0 0 0 claimed lost ↔ claimed = true ∧ lost = false := by
  simp [RecordSweep]

theorem an_intersecting_key_requires_root_protection {covered : Bool}
    (clear : ¬ StagingHit covered true) : covered = true := by
  cases covered <;> simp [StagingHit] at *

#print axioms an_empty_sweep_requires_a_lossless_claim
#print axioms an_intersecting_key_requires_root_protection

/-- Earlier claimants missing from both sets of live images need a disposal record. -/
def Departed (holding clear : Bool) : Prop := holding = false ∧ clear = false

def CanRetire (admitted settled : Bool) : Prop := admitted = true ∨ settled = true

def disposalCredit {Db : Type} (database : Db) (through : Nat) (cleared : Option Bool) : Option (Db × Nat) :=
  match cleared with
  | some true => some (database, through)
  | _ => none

theorem a_missing_image_without_disposal_stops_the_claim :
    Departed false false ∧ ¬ CanRetire false false := by
  simp [Departed, CanRetire]

theorem a_disposal_credits_only_the_cleared_member {Db : Type} {database : Db} {through : Nat}
    {cleared : Option Bool} {credit : Db × Nat} (paid : disposalCredit database through cleared = some credit) :
    cleared = some true ∧ credit = (database, through) := by
  cases cleared with
  | none => cases paid
  | some complete =>
    cases complete with
    | false => cases paid
    | true => exact ⟨rfl, (Option.some.inj paid).symm⟩

#print axioms a_missing_image_without_disposal_stops_the_claim
#print axioms a_disposal_credits_only_the_cleared_member

/-- Confirm the cohort only after all closures arrive without a failed read. -/
def closureBarrier {E : Type} (required received : Nat) (failure : Option E) : Except E Bool :=
  match failure with
  | some error => .error error
  | none => if received = required then .ok true else .ok false

theorem confirmation_requires_every_receipt {E : Type} {required received : Nat} {failure : Option E}
    (ready : closureBarrier required received failure = .ok true) :
    received = required ∧ failure = none := by
  cases failure with
  | some error => simp [closureBarrier] at ready
  | none =>
    by_cases h : received = required
    · exact ⟨h, rfl⟩
    · simp [closureBarrier, h] at ready

#print axioms confirmation_requires_every_receipt

/-- Another position can settle this erase only by covering all its named units. -/
def Attributed (erase source : Nat) (named covers : Bool) : Prop :=
  source = erase ∨ (erase < source ∧ named = true ∧ covers = true)

theorem a_borrowed_claim_covers_a_nonempty_erase {erase source : Nat} {named covers : Bool}
    (used : Attributed erase source named covers) (other : source ≠ erase) :
    erase < source ∧ named = true ∧ covers = true :=
  Or.resolve_left used other

#print axioms a_borrowed_claim_covers_a_nonempty_erase

/-- The pass named by a claim finished without loss and held no staging for this database. -/
def ClaimReady (loss : Option Bool) (staged : Bool) : Prop :=
  loss = some false ∧ staged = false

theorem a_claim_requires_recorded_work {loss : Option Bool} {staged : Bool}
    (ready : ClaimReady loss staged) : loss ≠ none ∧ staged = false := by
  exact ⟨by simp [ready.1], ready.2⟩

/-- `receipt::window::Member`. -/
structure Entry where
  retired : Bool
  claimed : Bool
  disposed : Bool

/-- `receipt::window::dischargeable`. -/
def Entry.Discharged (e : Entry) : Prop := e.disposed = true ∨ (e.claimed = true ∧ e.retired = false)

/-- **A settled window is complete.** A completed claim leaves the database clean, and so does a settled disposal. A claim
on a database with no live root says nothing, so a retired one needs its disposal. -/
theorem settled_window_is_complete {Db : Type} (window : List Db) (entry : Db → Entry) (clean : Db → Prop)
    (settled : ∀ db ∈ window, (entry db).Discharged)
    (rewritten : ∀ db ∈ window, (entry db).claimed = true → (entry db).retired = false → clean db)
    (gone : ∀ db ∈ window, (entry db).disposed = true → clean db) : ∀ db ∈ window, clean db := by
  intro db inWindow
  rcases settled db inWindow with disposed | ⟨claimed, live⟩
  · exact gone db inWindow disposed
  · exact rewritten db inWindow claimed live

/-- A claim alone does not discharge a retired database. -/
theorem a_claim_does_not_discharge_a_retired_database : ¬ (⟨true, true, false⟩ : Entry).Discharged := by
  rintro (disposed | ⟨_, live⟩)
  · exact Bool.noConfusion disposed
  · exact Bool.noConfusion live

def PostingRelative (issuer below : Bool) : Prop :=
  issuer = false ∧ below = true

def WarnCustody (late waiting released : Bool) : Prop :=
  late = true ∧ waiting = true ∧ released = false

def AttachOverlay (pages : Nat) : Prop := pages ≠ 0

def ArchiveBarrier (recovered same_step expired stable audited cleared : Bool) : Prop :=
  recovered = true ∧ same_step = true ∧ expired = true ∧ stable = true ∧ audited = true ∧ cleared = true

def MemberCleared (frames images : Bool) : Prop :=
  frames = true ∧ images = true

def PassContended (blocked moved : Bool) : Prop :=
  blocked = false ∧ moved = true

def PatchLost (missing lost unavailable : Bool) : Prop :=
  missing = true ∨ lost = true ∨ unavailable = true

def SkipDamagedPatch (disposal corrupt : Bool) : Prop :=
  disposal = true ∧ corrupt = true

end RTDB.Erase.Review
