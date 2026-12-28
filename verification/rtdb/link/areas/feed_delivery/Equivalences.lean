import RTDB.Link.Generated
import RTDB.Read.FeedPage
import RTDB.Read.FeedReplaced

/-! Which deliveries lie after a feed cursor, and where a page may end beside a restore. `is_owed` is the contract of
`rtdb_typed_model::changes::owed`, and `stays_clear` is what `restore_step` ensures of each end it leaves.
`is_expired` is the contract of `rtdb_typed_model::changes::expired`, by which every feed refuses a cursor. -/

namespace RTDB.Link.feed_delivery

open RTDB.Read

theorem link_has_told (position : Nat) (inside : Bool) (observed : Nat) :
    has_told position inside observed ↔ FeedPage.Assembly.toldThrough position inside observed := by
  cases inside <;> simp [has_told, FeedPage.Assembly.toldThrough, FeedPage.needsDrain] <;> omega

private def coveredBy (cursor : Option (Nat × Bool)) (observed : Nat) : Bool :=
  match cursor with
  | none => false
  | some (position, inside) => decide (observed < position ∨ (observed = position ∧ inside = false))

theorem link_notice_admitted (sameDatabase timed : Bool) (since observed : Nat)
    (drains : Bool) (cursor : Option (Nat × Bool)) :
    notice_admitted sameDatabase timed since observed drains (coveredBy cursor observed) ↔
      FeedPage.Assembly.admitInvalidation sameDatabase timed (some since) (some observed) (some drains) cursor := by
  have covered : coveredBy cursor observed = true ↔ FeedPage.Assembly.cursorCovers cursor observed := by
    cases cursor with
    | none => simp [coveredBy, FeedPage.Assembly.cursorCovers]
    | some pair =>
      obtain ⟨position, inside⟩ := pair
      simp only [FeedPage.Assembly.cursorCovers, ← link_has_told]
      cases inside <;> simp [coveredBy, has_told]
  cases drains <;> simp [notice_admitted, FeedPage.Assembly.admitInvalidation, covered, and_assoc]

#print axioms link_notice_admitted

#print axioms link_has_told
#print axioms FeedPage.Assembly.captured_rows_exact
#print axioms FeedPage.Assembly.resolution_distinguishes_empty
#print axioms FeedPage.Assembly.told_iff_no_delivery_owed
#print axioms FeedPage.Assembly.invalidating_group
#print axioms FeedPage.Assembly.admission_exact
#print axioms FeedPage.Assembly.posted_notice
#print axioms FeedPage.Assembly.notice_requires_evidence
#print axioms FeedPage.Assembly.same_group_notice

theorem link_range_union (prior offered : Nat) (sameEnd : Bool) :
    range_union prior offered sameEnd = FeedPage.Assembly.rangeUnion prior offered sameEnd := by
  cases sameEnd <;> simp [range_union, FeedPage.Assembly.rangeUnion, Nat.max_def] <;> grind

#print axioms link_range_union
#print axioms FeedPage.Assembly.range_coverage

theorem link_schema_before (schema schemaIndex key keyIndex : Nat) :
    schema_before schema schemaIndex key keyIndex ↔ FeedPage.Assembly.schemaFirst schema schemaIndex key keyIndex := by
  simp [schema_before, FeedPage.Assembly.schemaFirst]

theorem link_resume_skip (commit after ordinal : Nat) :
    resume_skip commit after ordinal = FeedPage.Assembly.resumeSkip commit after ordinal := by
  simp [resume_skip, FeedPage.Assembly.resumeSkip]

theorem link_same_group (previous : Option Nat) (incoming : Nat) :
    same_group previous incoming ↔ FeedPage.Assembly.sameGroup previous incoming := by
  simp [same_group, FeedPage.Assembly.sameGroup]

#print axioms link_schema_before
#print axioms link_resume_skip
#print axioms link_same_group
#print axioms FeedPage.Assembly.keyed_first
#print axioms FeedPage.Assembly.resume_owed
#print axioms FeedPage.Assembly.transition_after_resume
#print axioms FeedPage.Assembly.stopped_prefix
#print axioms FeedPage.Assembly.stopped_transition

theorem link_open_window (after through head count : Nat) :
    open_window after through head count ↔ FeedPage.Assembly.openWindow after through head count := by
  simp [open_window, FeedPage.Assembly.openWindow, and_assoc]

theorem link_restore_here (cap after marker head : Nat) :
    restore_here cap after marker head ↔ FeedPage.Assembly.restoreHere cap after marker head := by
  simp [restore_here, FeedPage.Assembly.restoreHere, and_assoc]

theorem link_witness_bound (after invalidated upper : Nat) :
    witness_bound after invalidated upper = FeedPage.Assembly.witnessEnd after invalidated upper := by
  simp only [witness_bound, FeedPage.Assembly.witnessEnd, Nat.min_def, Nat.max_def] <;> grind

#print axioms link_open_window
#print axioms link_restore_here
#print axioms link_witness_bound
#print axioms FeedPage.Assembly.witness_prefix
#print axioms FeedPage.marker_excludes_clear_page

theorem link_known_without_definition (dropped : Option Bool) :
    known_without_definition dropped ↔ FeedPage.knownWithoutDefinition dropped := by
  simp [known_without_definition, FeedPage.knownWithoutDefinition]

theorem link_same_declaration_spec (prior current : Option (Nat × Bool)) (sameVisibility : Bool) :
    same_declaration_spec prior current sameVisibility ↔ FeedPage.sameDeclaration prior current sameVisibility := by
  cases prior <;> cases current <;> simp [same_declaration_spec, FeedPage.sameDeclaration]

#print axioms link_known_without_definition
#print axioms link_same_declaration_spec
#print axioms FeedPage.a_recreation_is_announced

theorem link_scoped_window (raw floor projected after upper : Nat) :
    scoped_window raw floor projected after upper ↔ FeedPage.scopedWindow raw floor projected after upper := by
  simp [scoped_window, FeedPage.scopedWindow, FeedPage.within, and_assoc]

private def eraseOf : FeedPage.ScopedErase → ScopedErase
  | .later => .Beyond
  | .stop batch => .Stop batch
  | .expired => .Expired

theorem link_erase_at_spec (raw projected upper : Nat) (descending : Bool) :
    erase_at_spec raw projected upper descending = eraseOf (FeedPage.eraseAt raw projected upper descending) := by
  by_cases inside : projected ≤ upper
  · cases descending <;> simp [erase_at_spec, FeedPage.eraseAt, eraseOf, inside, Nat.not_lt.mpr inside]
  · cases descending <;> simp [erase_at_spec, FeedPage.eraseAt, eraseOf, inside, Nat.not_le.mp inside]

#print axioms link_scoped_window
#print axioms link_erase_at_spec

theorem link_splits_generation (after : Nat) (inside : Bool) (at_ generation through : Nat) :
    splits_generation after inside at_ generation through ↔
      FeedPage.splitsGeneration after inside at_ generation through := by
  cases inside <;> simp [splits_generation, FeedPage.splitsGeneration] <;> omega

theorem link_schema_touch_spec (agreement : Option Bool) :
    schema_touch_spec agreement ↔ FeedPage.schemaTouch agreement := by
  cases agreement with
  | none => simp [schema_touch_spec, FeedPage.schemaTouch]
  | some same => cases same <;> simp [schema_touch_spec, FeedPage.schemaTouch]

#print axioms link_splits_generation
#print axioms link_schema_touch_spec

theorem link_charged (used limit : Nat) (fragment accepted : Bool) (next : Nat) :
    charged used limit fragment accepted next ↔ FeedPage.charge used limit fragment accepted next := by
  have one : (next : Int) = (used : Int) + 1 ↔ next = used + 1 := by omega
  cases fragment <;> cases accepted <;> by_cases room : used < limit <;>
    simp [charged, FeedPage.charge, room, one]

theorem link_common_bound (current offered : Nat) :
    common_bound current offered = FeedPage.Assembly.intersectSource current offered := by
  simp [common_bound, FeedPage.Assembly.intersectSource]

theorem link_closed_prefix (through : Nat) (omitted : Option Nat) (last : Nat) :
    closed_prefix through omitted last = FeedPage.Assembly.coverageEnd through omitted last := by
  cases omitted <;> simp [closed_prefix, FeedPage.Assembly.coverageEnd]

theorem link_page_due (queued : Bool) (count : Nat) :
    page_due queued count ↔ FeedPage.Assembly.pageDue queued count := by
  cases queued <;> simp [page_due, FeedPage.Assembly.pageDue]

#print axioms link_page_due
#print axioms FeedPage.Assembly.page_due_iff

theorem link_covered_commit (commit through : Nat) :
    covered_commit commit through ↔ FeedPage.Assembly.coveredCommit commit through := by
  simp [covered_commit, FeedPage.Assembly.coveredCommit]

#print axioms link_covered_commit
#print axioms FeedPage.Assembly.shared_commit
#print axioms link_common_bound
#print axioms link_closed_prefix
#print axioms FeedPage.Assembly.source_intersection
#print axioms FeedPage.Assembly.quiet_suffix

theorem link_native_fits (used limit groups cap bytes ceiling hard : Nat) :
    native_fits used limit groups cap bytes ceiling hard ↔ FeedPage.nativeFits used limit groups cap bytes ceiling hard := by
  simp [native_fits, FeedPage.nativeFits, and_assoc]

theorem link_within_limits (deliveries limit bytes ceiling : Nat) :
    within_limits deliveries limit bytes ceiling ↔ FeedPage.wireFits deliveries limit bytes ceiling := by
  simp [within_limits, FeedPage.wireFits]

theorem link_needs_drain (through : Nat) (inside : Bool) (upper : Nat) :
    needs_drain through inside upper ↔ FeedPage.needsDrain through inside upper := by
  cases inside <;> simp [needs_drain, FeedPage.needsDrain]

theorem link_shorter_source (current : Option Nat) (offered : Nat) :
    shorter_source current offered ↔ FeedPage.shortens current offered := by
  cases current <;> simp [shorter_source, FeedPage.shortens]

theorem link_would_truncate (kept limit : Nat) :
    would_truncate kept limit ↔ FeedPage.wouldTruncate kept limit := by
  simp [would_truncate, FeedPage.wouldTruncate]

#print axioms link_needs_drain
#print axioms link_shorter_source
#print axioms link_would_truncate

theorem link_moves_on (after through : Nat) (inside same : Bool) :
    moves_on after through inside same ↔ FeedPage.movesOn after through inside same := by
  cases inside <;> cases same <;> simp [moves_on, FeedPage.movesOn]

private def keyModeOf : FeedPage.KeyMode → EventKey
  | .bare => .Bare
  | .split => .Split
  | .refuse => .Refuse

theorem link_event_key_mode_spec (redacted schema empty : Bool) :
    event_key_mode_spec redacted schema empty = keyModeOf (FeedPage.eventKey redacted schema empty) := by
  cases redacted <;> cases schema <;> cases empty <;> simp [event_key_mode_spec, keyModeOf, FeedPage.eventKey]

#print axioms link_event_key_mode_spec
#print axioms FeedPage.redacted_address_carries_no_key

theorem link_event_evidence (table pointErase : Bool) (idBytes : Nat) (transition replacement naming : Bool) :
    event_evidence table pointErase idBytes transition replacement naming ↔
      FeedPage.eventEvidence table pointErase idBytes transition replacement naming := by
  cases pointErase <;> simp [event_evidence, FeedPage.eventEvidence, and_assoc]

theorem link_range_agrees (marked complete : Nat) :
    range_agrees marked complete ↔ FeedPage.rangeAgrees marked complete := by
  simp [range_agrees, FeedPage.rangeAgrees]

#print axioms link_event_evidence
#print axioms link_range_agrees
#print axioms FeedPage.point_erase_names_row
#print axioms FeedPage.partial_range_excludes_endpoint

theorem link_receipt_admitted (afterCursor backwards : Bool) :
    receipt_admitted afterCursor backwards ↔ FeedPage.receiptAdmitted afterCursor backwards := by
  cases afterCursor <;> cases backwards <;> simp [receipt_admitted, FeedPage.receiptAdmitted]

#print axioms link_receipt_admitted
#print axioms FeedPage.receipt_after_cursor

theorem link_is_owed (position after : Nat) (past : Option Bool) :
    is_owed position after past ↔ FeedPage.owed position after past := by
  cases past with
  | none => simp [is_owed, FeedPage.owed]
  | some later => cases later <;> simp [is_owed, FeedPage.owed]

theorem link_is_within (position after through : Nat) (resumes : Bool) :
    is_within position after through resumes ↔ FeedPage.within position after through resumes := by
  cases resumes <;> simp [is_within, FeedPage.within]

theorem link_stays_clear (after through cap marker : Nat) :
    stays_clear after through cap marker ↔ FeedPage.clear after through cap marker := by
  constructor <;> intro held <;> simpa [stays_clear, FeedPage.clear] using held

theorem link_is_expired (after floor : Nat) (after_time floor_time : Int) (dropped : Bool) :
    is_expired after floor after_time floor_time dropped ↔
      FeedPage.expired after floor after_time floor_time dropped := by
  cases dropped <;> simp [is_expired, FeedPage.expired]

theorem link_selection_omitted (held selected live : Nat)
    (withinSelection : live ≤ selected) (withinHistory : selected ≤ held) :
    selection_omitted held selected live ↔
      FeedReplaced.says (.written false) held selected live = .unselected := by
  by_cases expired : live < selected
  · have ne : live ≠ selected := by omega
    simp [selection_omitted, FeedReplaced.says, expired, ne]
  have same : live = selected := by omega
  by_cases omitted : selected < held
  · simp [selection_omitted, FeedReplaced.says, same, omitted]
  have allSelected : selected = held := by omega
  cases held <;> simp_all [selection_omitted, FeedReplaced.says]

theorem link_selection_expired (held selected live : Nat) :
    selection_expired selected live ↔
      FeedReplaced.says (.written false) held selected live = .expired := by
  by_cases expired : live < selected
  · simp [selection_expired, FeedReplaced.says, expired] <;> omega
  by_cases omitted : selected < held
  · simp [selection_expired, FeedReplaced.says, expired, omitted] <;> omega
  by_cases empty : held = 0 <;>
    simp [selection_expired, FeedReplaced.says, expired, omitted, empty] <;> omega

theorem link_replacement_empty (held selected live : Nat)
    (withinSelection : live ≤ selected) (withinHistory : selected ≤ held) :
    replacement_empty held ↔
      FeedReplaced.says (.written false) held selected live = .nothing := by
  by_cases expired : live < selected
  · simp [replacement_empty, FeedReplaced.says, expired] <;> omega
  by_cases omitted : selected < held
  · simp [replacement_empty, FeedReplaced.says, expired, omitted] <;> omega
  by_cases empty : held = 0 <;>
    simp [replacement_empty, FeedReplaced.says, expired, omitted, empty] <;> omega

theorem link_replacement_complete (held selected live : Nat)
    (withinSelection : live ≤ selected) (withinHistory : selected ≤ held) :
    replacement_complete held live ↔
      FeedReplaced.says (.written false) held selected live = .shown := by
  by_cases expired : live < selected
  · simp [replacement_complete, FeedReplaced.says, expired] <;> omega
  by_cases omitted : selected < held
  · simp [replacement_complete, FeedReplaced.says, expired, omitted] <;> omega
  by_cases empty : held = 0 <;>
    simp [replacement_complete, FeedReplaced.says, expired, omitted, empty] <;> omega

#print axioms link_selection_expired
#print axioms link_replacement_empty
#print axioms link_replacement_complete
#print axioms link_selection_omitted
#print axioms link_charged
#print axioms link_native_fits
#print axioms FeedPage.first_native_delivery
#print axioms FeedPage.native_reservation_funds_wire_count
#print axioms link_within_limits
#print axioms link_moves_on
#print axioms link_is_owed
#print axioms link_is_within
#print axioms link_stays_clear
#print axioms link_is_expired

end RTDB.Link.feed_delivery
