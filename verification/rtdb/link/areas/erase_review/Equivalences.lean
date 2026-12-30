import RTDB.Link.Generated
import RTDB.Erase.Deadline
import RTDB.Erase.ForkScope
import RTDB.Erase.Review

/-! The pure decisions of an erase's review, tied to the models `RTDB.Erase.Review` and `RTDB.Erase.ForkScope` are
stated over. -/

namespace RTDB.Link.erase_review

open RTDB.Erase

def namesOf : Review.CatalogWalk → Names
  | .current => .Current
  | .birth => .Birth
  | .own => .Own

theorem link_page_gone (missing punctured : Bool) :
    page_gone missing punctured ↔ Review.PageGone missing punctured := by
  cases missing <;> cases punctured <;> simp [page_gone, Review.PageGone]

#print axioms link_page_gone
#print axioms Review.a_birth_gap_requires_loss_of_bytes_or_key

theorem link_page_gap_spec (walk : Review.CatalogWalk) (damaged went : Bool) :
    page_gap_spec (namesOf walk) damaged went ↔ Review.pageGap walk damaged went := by
  cases walk <;> cases damaged <;> cases went <;> simp [namesOf, page_gap_spec, Review.pageGap]

#print axioms link_page_gap_spec
#print axioms Review.a_current_page_failure_never_becomes_a_gap
#print axioms Review.only_the_original_names_pass_damage_alone

def evidenceOf : BirthEvidence → ForkScope.Evidence
  | .Unknown => .unknown
  | .Empty => .empty
  | .Audited clean => .audited clean
  | .Descendant pos first => .descendant pos first

theorem link_joins_clean_spec (evidence : BirthEvidence) :
    joins_clean_spec evidence ↔ ForkScope.JoinsClean (evidenceOf evidence) := by
  cases evidence with
  | Unknown | Empty => simp [joins_clean_spec, evidenceOf, ForkScope.JoinsClean]
  | Audited clean => cases clean <;> simp [joins_clean_spec, evidenceOf, ForkScope.JoinsClean]
  | Descendant pos first => cases first <;> simp [joins_clean_spec, evidenceOf, ForkScope.JoinsClean]

#print axioms link_joins_clean_spec
#print axioms ForkScope.first_debt_replaces_an_empty_walk

theorem link_is_masked (cut : Option Nat) (position : Nat) :
    is_masked cut position ↔ ForkScope.Masked cut position := by
  cases cut <;> simp [is_masked, masks, ForkScope.Masked]

theorem link_is_settled (owed : Nat) :
    is_settled owed ↔ ForkScope.Settled owed := by
  simp [is_settled, ForkScope.Settled]

theorem link_needs_listing (resolved published : Bool) :
    needs_listing resolved published ↔ ForkScope.NeedsListing resolved published := by
  cases resolved <;> cases published <;> simp [needs_listing, ForkScope.NeedsListing]

theorem link_opens_listed (pos opened : Nat) (same readable : Bool) :
    opens_listed pos opened same readable ↔ ForkScope.Reopen pos opened same readable := by
  cases same <;> cases readable <;> simp [opens_listed, is_opened, ForkScope.Reopen]

theorem link_debt_spec {T R E : Type} [Nonempty T] [Nonempty R] [Nonempty E]
    (position : Nat) (root : T) (reading : Except E (Option R)) :
    debt_spec position root reading = ForkScope.debt position root reading := by
  cases reading with
  | error => rfl
  | ok record => cases record <;> rfl

#print axioms link_is_masked
#print axioms link_is_settled
#print axioms link_needs_listing
#print axioms ForkScope.skipped_listing_requires_debt_coverage
#print axioms link_opens_listed
#print axioms link_debt_spec
#print axioms ForkScope.omission_requires_a_mask_or_receipt
#print axioms ForkScope.debt_preserves_the_root
#print axioms ForkScope.a_digest_change_requires_opening

theorem link_reflected (version : Nat) (ordered : Option Nat) :
    reflected version ordered = FrameBound.reflectedAt version ordered := by
  cases ordered <;> simp [reflected, FrameBound.reflectedAt]

theorem link_ordered (shared : Bool) (position : Nat) (mask : Option Nat) (byUnit : Bool) (resolution : Option Nat) :
    ordered shared position mask byUnit resolution = FrameBound.orderedAt shared position mask byUnit resolution := by
  cases shared <;> cases byUnit <;> cases mask <;> cases resolution <;>
    simp [ordered, FrameBound.orderedAt, Nat.max_def]

theorem link_bounds_covered (time erased : Int) (version : Nat) (ordered : Option Nat) (through : Nat) :
    bounds_covered time erased version ordered ↔ FrameBound.Root.Bounds erased ⟨through, time, version, ordered⟩ := by
  cases ordered <;> simp [bounds_covered, FrameBound.Root.Bounds]

def modelTurn (turn : EraseTurn) : FrameBound.Turn := ⟨turn.mask, turn.distance, turn.position⟩

theorem link_takes_before (other erase : EraseTurn) :
    takes_before other erase ↔ FrameBound.takesBefore (modelTurn other) (modelTurn erase) = true := by
  unfold FrameBound.takesBefore
  rw [decide_eq_true_eq]
  simp [takes_before, modelTurn]

theorem link_retired_after (oldest : Option Nat) (at_ : Nat) (roots : List Images.Root) (reflectedAt : Option Nat)
    (dropped : Images.Root) :
    retired_after oldest at_ ↔ Images.Accepts roots ⟨reflectedAt, oldest⟩ (.retired at_ dropped) := by
  cases oldest <;> simp [retired_after, Images.Accepts]

theorem link_audit_judged (opened : Bool) (at_ : Nat) (newest : Option Nat) :
    audit_judged opened at_ newest ↔ ForkScope.auditJudged opened at_ newest = true := by
  cases opened <;> cases newest <;> simp [audit_judged, ForkScope.auditJudged]

theorem link_starts_clean (walked : Bool) (newest : Option Nat) (held : Bool) (at_ : Nat) :
    starts_clean walked newest held at_ ↔ ForkScope.startsClean walked newest held at_ = true := by
  cases walked <;> cases newest <;> cases held <;> simp [starts_clean, ForkScope.startsClean]

theorem link_proves_birth_spec (newest : Option Nat) (held : Bool) (at_ : Nat) (knew : Bool) :
    proves_birth_spec newest held at_ knew ↔ ForkScope.provesBirth newest held at_ knew = true := by
  cases newest <;> cases held <;> cases knew <;>
    simp [proves_birth_spec, ForkScope.provesBirth, ForkScope.startsClean]

theorem link_pages (start upper : Option Int) :
    pages start upper ↔ Deadline.pages start upper = true := by
  cases start <;> cases upper <;> simp [pages, Deadline.pages]

theorem link_next_stop (driven : Bool) (start paging : Int) :
    next_stop driven start paging = Deadline.nextStop driven start paging := by
  cases driven <;> simp [next_stop, Deadline.nextStop]

/-- The model's entry has no staging flag: it only names what an undischarged database owes. -/
def modelEntry (member : Member) : Review.Entry := ⟨member.retired, member.claimed, member.disposed⟩

theorem link_covers_audit (roots passes : Bool) :
    covers_audit roots passes ↔ Review.CoversAudit roots passes := by
  simp [covers_audit, Review.CoversAudit]

theorem link_stands_again (reached answered : Bool) :
    stands_again reached answered ↔ Review.RepeatWalk reached answered := by
  cases reached <;> cases answered <;> simp [stands_again, Review.RepeatWalk]

theorem link_require_lost_route {E : Type} [Nonempty E] (lost : Bool) (reason : E) :
    require_lost_route lost reason = Review.footerPermission lost reason := by
  cases lost <;> rfl

theorem link_own_patch (issuer : Nat) (author : Option Nat) :
    own_patch issuer author ↔ Review.OwnPatch issuer author := by
  cases author <;> simp [own_patch, Review.OwnPatch]

theorem link_replacement_data_spec {Data : Type} [Nonempty Data] (previous patch : Option Data) :
    replacement_data_spec previous patch = Review.replacementData previous patch := by
  cases patch <;> rfl

theorem link_keep_artefact (ownerMatches : Option Bool) :
    keep_artefact ownerMatches ↔ Review.KeepArtefact ownerMatches := by
  cases ownerMatches with
  | none => simp [keep_artefact, Review.KeepArtefact]
  | some same => cases same <;> simp [keep_artefact, Review.KeepArtefact]

#print axioms link_replacement_data_spec
#print axioms link_keep_artefact

theorem link_overlay_after_spec {PageMap : Type} [Nonempty PageMap] (previous patch : Option PageMap) (writesData : Bool) :
    overlay_after_spec previous patch writesData = Review.overlayAfter previous patch writesData := by
  cases writesData <;> cases patch <;> rfl

theorem link_should_reread_fresh (followed leased : Bool) :
    should_reread_fresh followed leased ↔ Review.RefreshView followed leased := by
  cases followed <;> cases leased <;> simp [should_reread_fresh, Review.RefreshView]

#print axioms link_overlay_after_spec
#print axioms link_should_reread_fresh

theorem link_prior_data_spec {Key : Type} [Nonempty Key] (writes : Bool) (prior : Option Key) :
    prior_data_spec writes prior = Review.priorData writes prior := by
  cases writes <;> cases prior <;> rfl

#print axioms link_own_patch
#print axioms link_prior_data_spec

theorem link_means_one_commit (shared : Option Nat) (version : Nat) :
    means_one_commit shared version ↔ Review.SharedCommit shared version := by
  cases shared <;> simp [means_one_commit, alike, Review.SharedCommit]

theorem link_starts_at (slice : Option Int) :
    starts_at slice = Review.sliceStart slice := by
  cases slice <;> rfl

theorem link_section_error {E : Type} [Nonempty E] (punctured : Bool) (reason : E) :
    section_error punctured reason = Review.sectionFailure punctured reason := by
  cases punctured <;> rfl

#print axioms link_means_one_commit
#print axioms link_starts_at
#print axioms link_section_error
#print axioms Review.a_later_commit_is_distinct
#print axioms Review.only_a_later_slice_is_hidden
#print axioms Review.a_refused_section_stops_review

def contentOf : Read → Review.Reading
  | .Clean => .clean
  | .Unread => .unread
  | .Holds => .holds

def roleOf : ReadRole → Review.ReadRole
  | .Subjects => .subjects
  | .Attachment => .attachment
  | .Below limit => .below limit
  | .Whole => .whole

theorem link_read_role_spec (attached : Bool) (unnamed : Option Nat) :
    roleOf (read_role_spec attached unnamed) = Review.readRole attached unnamed := by
  cases unnamed with
  | none => cases attached <;> simp [roleOf, read_role_spec, Review.readRole]
  | some limit =>
    by_cases h : limit = 18446744073709551615 <;>
      cases attached <;> simp [roleOf, read_role_spec, Review.readRole, h]

#print axioms link_read_role_spec
#print axioms Review.a_local_read_cannot_settle_undone_history
#print axioms Review.a_bounded_read_remembers_its_limit

theorem link_joined_spec (left right : Read) :
    contentOf (joined_spec left right) = Review.combine (contentOf left) (contentOf right) := by
  cases left <;> cases right <;> rfl

theorem link_remembered_spec (clean unread held : Bool) :
    (remembered_spec clean unread held).map contentOf = Review.cached clean unread held := by
  cases clean <;> cases unread <;> cases held <;> simp [remembered_spec, contentOf, Review.cached]

theorem link_needs_ledger (versions unread : Nat) :
    needs_ledger versions unread ↔ Review.NeedsLedger versions unread := by
  unfold needs_ledger Review.NeedsLedger
  omega

theorem link_verdict (holds : Bool) :
    contentOf (verdict holds) = Review.verdict holds := by
  cases holds <;> simp [verdict, contentOf, Review.verdict]

theorem link_out_of_reach (units reached : Bool) :
    out_of_reach units reached ↔ Review.OutOfReach units reached := by
  cases units <;> cases reached <;> simp [out_of_reach, Review.OutOfReach]

#print axioms link_joined_spec
#print axioms link_remembered_spec
#print axioms link_needs_ledger
#print axioms link_verdict
#print axioms link_out_of_reach
#print axioms Review.clean_join_requires_both
#print axioms Review.only_a_judged_miss_caches_clean
#print axioms Review.unread_candidates_require_the_ledger

theorem link_leave_open_spec (found judged : Bool) :
    leave_open_spec found judged ↔ Review.LeftOpen found judged := by
  cases found <;> cases judged <;> simp [leave_open_spec, Review.LeftOpen]

theorem link_owes_reading_spec (whole before named : Bool) :
    owes_reading_spec whole before named ↔ Review.NeedsReading whole before named := by
  cases whole <;> cases before <;> cases named <;> simp [owes_reading_spec, Review.NeedsReading]

theorem link_answers_for_rows (units : Nat) (deferred : Bool) :
    answers_for_rows units deferred ↔ Review.AnswersForRows units deferred := by
  cases deferred <;> simp [answers_for_rows, Review.AnswersForRows]

theorem link_asks_live_end (taken : Option Bool) :
    asks_live_end taken ↔ Review.AsksLiveEnd taken := by
  cases taken with
  | none => simp [asks_live_end, Review.AsksLiveEnd]
  | some present => cases present <;> simp [asks_live_end, Review.AsksLiveEnd]

theorem link_needs_writer (turn : Option Bool) :
    needs_writer turn ↔ Review.RootNeedsWriter turn := by
  cases turn with
  | none => simp [needs_writer, Review.RootNeedsWriter]
  | some held => cases held <;> simp [needs_writer, Review.RootNeedsWriter]

theorem link_owes_no_resolution (units : Nat) (resolves : Bool) :
    owes_no_resolution units resolves ↔ Review.NoResolution units resolves := by
  cases resolves <;> simp [owes_no_resolution, Review.NoResolution]

theorem link_needs_evidence (ended unposted owing : Bool) :
    needs_evidence ended unposted owing ↔ Review.NeedsEvidence ended unposted owing := by
  cases ended <;> cases unposted <;> cases owing <;> simp [needs_evidence, Review.NeedsEvidence]

def modelResolution : ResolutionReading → Review.PostingRead
  | .Retired => .retired
  | .Current shown => .current shown

theorem link_resolution_shown (reading : ResolutionReading) :
    resolution_shown reading ↔ Review.ResolutionShown (modelResolution reading) := by
  cases reading with
  | Retired => simp [resolution_shown, Review.ResolutionShown, modelResolution]
  | Current shown => cases shown <;> simp [resolution_shown, Review.ResolutionShown, modelResolution]

theorem link_all_shown (remaining : Option Nat) :
    all_shown remaining ↔ Review.AllShown remaining := by
  cases remaining <;> simp [all_shown, Review.AllShown]

def modelLog : LogCheck → Review.LogReading
  | .Open owed => .«open» owed
  | .Parked accounted named => .parked accounted named

theorem link_prune_log_spec (check : LogCheck) :
    prune_log_spec check ↔ Review.PruneLog (modelLog check) := by
  cases check with
  | Open owed => cases owed <;> simp [prune_log_spec, modelLog, Review.PruneLog]
  | Parked accounted named =>
    cases accounted <;> cases named <;> simp [prune_log_spec, modelLog, Review.PruneLog]

def modelCopy : RetainedCopy → Review.HistoryCopy
  | .Selected => .selected
  | .Empty => .empty
  | .Birth => .birth
  | .Unconfirmed => .unconfirmed
  | .Pruned below => .pruned below

theorem link_can_review_history_spec (pending : Nat) (forkEdge : Bool) :
    can_review_history_spec pending forkEdge ↔ Review.CanReviewHistory pending forkEdge := by
  cases forkEdge <;> simp [can_review_history_spec, Review.CanReviewHistory]

theorem link_retained_blocks_spec (copy : RetainedCopy) :
    retained_blocks_spec copy ↔ Review.HistoryBlocked (modelCopy copy) := by
  cases copy with
  | Pruned below => cases below <;> simp [retained_blocks_spec, modelCopy, Review.HistoryBlocked]
  | _ => simp [retained_blocks_spec, modelCopy, Review.HistoryBlocked]

theorem link_recheck_postings (leaves : Bool) (edits : Nat) :
    recheck_postings leaves edits ↔ Review.RecheckPostings leaves edits := by
  cases leaves <;> simp [recheck_postings, Review.RecheckPostings]

theorem link_clear_to_write (waiting : Nat) :
    clear_to_write waiting ↔ Review.ClearToWrite waiting := by
  simp [clear_to_write, Review.ClearToWrite]

theorem link_record_sweep (patched punctured sketches sections : Nat) (claimed lost : Bool) :
    record_sweep patched punctured sketches sections claimed lost ↔
      Review.RecordSweep patched punctured sketches sections claimed lost := by
  cases claimed <;> cases lost <;> simp [record_sweep, Review.RecordSweep, or_assoc]

theorem link_staging_hit (covered intersects : Bool) :
    staging_hit covered intersects ↔ Review.StagingHit covered intersects := by
  cases covered <;> cases intersects <;> simp [staging_hit, Review.StagingHit]

#print axioms link_record_sweep
#print axioms link_staging_hit

theorem link_departed (holding clear : Bool) :
    departed holding clear ↔ Review.Departed holding clear := by
  cases holding <;> cases clear <;> simp [departed, Review.Departed]

theorem link_can_retire (admitted settled : Bool) :
    can_retire admitted settled ↔ Review.CanRetire admitted settled := by
  cases admitted <;> cases settled <;> simp [can_retire, Review.CanRetire]

theorem link_disposal_credit_spec {Db : Type} [Nonempty Db] (database : Db) (through : Nat) (cleared : Option Bool) :
    disposal_credit_spec database through cleared = Review.disposalCredit database through cleared := by
  cases cleared with
  | none => rfl
  | some complete => cases complete <;> rfl

#print axioms link_departed
#print axioms link_can_retire
#print axioms link_disposal_credit_spec

theorem link_is_asked (covers erased : Nat) :
    is_asked covers erased ↔ Review.Asked covers erased := by
  simp [is_asked, Review.Asked]

theorem link_search_credit (passed : Bool) (read : Option Nat) :
    search_credit passed read = Review.searchCredit passed read := by
  cases passed <;> simp [search_credit, Review.searchCredit]

theorem link_search_owed (units : Nat) (deferred : Bool) (erased : Nat) (searched : Option Nat) (gone : Bool) :
    search_owed units deferred erased searched gone ↔ Review.SearchOwed units deferred erased searched gone := by
  cases deferred <;> cases searched <;> cases gone <;>
    simp [search_owed, Review.SearchOwed, Review.AnswersForRows, Review.Asked]

theorem link_shared_findings (missed : Nat) (unfinished : Bool) :
    shared_findings missed unfinished = Review.sharedFindings missed unfinished := by
  cases missed <;> cases unfinished <;> simp [shared_findings, Review.sharedFindings]

theorem link_roots_remain (live pending : Nat) (birth : Bool) (listed : Nat) :
    roots_remain live pending birth listed ↔ Review.HasRoot live pending birth listed := by
  simp [roots_remain, Review.HasRoot, or_assoc]

theorem link_may_lack_birth (fork disposal : Option Bool) :
    may_lack_birth fork disposal ↔ Review.MayLackBirth fork disposal := by
  cases fork with
  | none =>
    cases disposal with
    | none => simp [may_lack_birth, Review.MayLackBirth]
    | some admitted => cases admitted <;> simp [may_lack_birth, Review.MayLackBirth]
  | some born =>
    cases disposal with
    | none => cases born <;> simp [may_lack_birth, Review.MayLackBirth]
    | some admitted => cases born <;> cases admitted <;> simp [may_lack_birth, Review.MayLackBirth]

theorem link_relative_gone (settled : Bool) (endedRoots : Option Bool) :
    relative_gone settled endedRoots ↔ Review.RelativeGone settled endedRoots := by
  cases endedRoots with
  | none => simp [relative_gone, Review.RelativeGone]
  | some held => cases held <;> simp [relative_gone, Review.RelativeGone]

theorem link_issuer_is_over (ended closed uploading roots : Bool) :
    issuer_is_over ended closed uploading roots ↔ Review.IssuerOver ended closed uploading roots := by
  cases ended <;> cases closed <;> cases uploading <;> cases roots <;>
    simp [issuer_is_over, Review.IssuerOver]

theorem link_passed_spec (files held replaced sketches sections records unnamed : Nat) (unfinished : Bool) :
    passed_spec files held replaced sketches sections records unnamed unfinished ↔
      Review.AuditPassed files held replaced sketches sections records unnamed unfinished := by
  cases unfinished <;> simp [passed_spec, Review.AuditPassed, and_assoc]

theorem link_closure_barrier_spec {E : Type} [Nonempty E]
    (required received : Nat) (failure : Option E) :
    closure_barrier_spec required received failure = Review.closureBarrier required received failure := by
  cases failure with
  | some error => rfl
  | none =>
    by_cases h : received = required <;>
      simp [closure_barrier_spec, Review.closureBarrier, h]

#print axioms link_closure_barrier_spec

theorem link_attributed_spec (erase source : Nat) (named covers : Bool) :
    attributed_spec erase source named covers ↔ Review.Attributed erase source named covers := by
  simp [attributed_spec, Review.Attributed, and_assoc]

#print axioms link_attributed_spec

theorem link_claim_ready_spec (loss : Option Bool) (staged : Bool) :
    claim_ready_spec loss staged ↔ Review.ClaimReady loss staged := by
  cases loss with
  | none => simp [claim_ready_spec, Review.ClaimReady]
  | some lost => cases lost <;> cases staged <;> simp [claim_ready_spec, Review.ClaimReady]

theorem link_dischargeable (member : Member) :
    dischargeable member ↔ Review.Entry.Discharged (modelEntry member) := by
  obtain ⟨retired, claimed, disposed, staged⟩ := member
  cases retired <;> cases claimed <;> cases disposed <;>
    simp [dischargeable, modelEntry, Review.Entry.Discharged]

/-- The pointwise conclusion of the Verus window law suffices for the family guarantee.
The evidence for each completed claim or disposal remains a premise. -/
theorem discharged_window_is_clean {Db : Type} (window : List Db) (entry : Db → Member) (clean : Db → Prop)
    (accepted : ∀ db ∈ window, dischargeable (entry db))
    (rewritten : ∀ db ∈ window, (entry db).claimed = true → (entry db).retired = false → clean db)
    (gone : ∀ db ∈ window, (entry db).disposed = true → clean db) :
    ∀ db ∈ window, clean db := by
  apply Review.settled_window_is_complete window (fun db => modelEntry (entry db)) clean
  · intro db present
    exact (link_dischargeable (entry db)).mp (accepted db present)
  · exact rewritten
  · exact gone

#print axioms discharged_window_is_clean
#print axioms link_reflected
#print axioms link_ordered
#print axioms link_bounds_covered
#print axioms link_takes_before
#print axioms link_retired_after
#print axioms link_audit_judged
#print axioms link_starts_clean
#print axioms link_proves_birth_spec
#print axioms link_pages
#print axioms link_next_stop
#print axioms link_covers_audit
#print axioms link_stands_again
#print axioms link_require_lost_route
#print axioms link_leave_open_spec
#print axioms link_owes_reading_spec
#print axioms link_passed_spec
#print axioms link_answers_for_rows
#print axioms link_asks_live_end
#print axioms link_needs_writer
#print axioms link_owes_no_resolution
#print axioms link_needs_evidence
#print axioms link_resolution_shown
#print axioms link_all_shown
#print axioms link_prune_log_spec
#print axioms Review.a_quiet_log_owes_nothing_or_goes_without_a_writer
#print axioms link_can_review_history_spec
#print axioms link_retained_blocks_spec
#print axioms link_recheck_postings
#print axioms link_clear_to_write
#print axioms link_is_asked
#print axioms link_search_credit
#print axioms link_search_owed
#print axioms link_shared_findings
#print axioms link_roots_remain
#print axioms link_may_lack_birth
#print axioms link_relative_gone
#print axioms link_issuer_is_over
#print axioms link_claim_ready_spec
#print axioms link_dischargeable

theorem link_posting_relative (issuer below : Bool) :
    posting_relative issuer below ↔ RTDB.Erase.Review.PostingRelative issuer below := by
  cases issuer <;> cases below <;> simp [posting_relative, RTDB.Erase.Review.PostingRelative]

#print axioms link_posting_relative

theorem link_warn_custody (late waiting released : Bool) :
    warn_custody late waiting released ↔ Review.WarnCustody late waiting released := by
  cases late <;> cases waiting <;> cases released <;> simp [warn_custody, Review.WarnCustody]

#print axioms link_warn_custody

theorem link_attach_overlay (pages : Nat) :
    attach_overlay pages ↔ Review.AttachOverlay pages := by
  unfold attach_overlay Review.AttachOverlay
  omega

#print axioms link_attach_overlay

theorem link_archive_barrier (recovered same_step expired stable audited cleared : Bool) :
    archive_barrier recovered same_step expired stable audited cleared ↔ Review.ArchiveBarrier recovered same_step expired stable audited cleared := by
  simp [archive_barrier, Review.ArchiveBarrier, and_assoc]

#print axioms link_archive_barrier

theorem link_member_cleared (frames images : Bool) :
    member_cleared frames images ↔ Review.MemberCleared frames images := by
  simp [member_cleared, Review.MemberCleared]

#print axioms link_member_cleared

theorem link_pass_contended (blocked moved : Bool) :
    pass_contended blocked moved ↔ Review.PassContended blocked moved := by
  simp [pass_contended, Review.PassContended]

#print axioms link_pass_contended

theorem link_patch_lost (missing lost unavailable : Bool) :
    patch_lost missing lost unavailable ↔ Review.PatchLost missing lost unavailable := by
  simp [patch_lost, Review.PatchLost, or_assoc]

#print axioms link_patch_lost

theorem link_skip_damaged_patch (disposal corrupt : Bool) :
    skip_damaged_patch disposal corrupt ↔ Review.SkipDamagedPatch disposal corrupt := by
  simp [skip_damaged_patch, Review.SkipDamagedPatch]

#print axioms link_skip_damaged_patch

end RTDB.Link.erase_review
