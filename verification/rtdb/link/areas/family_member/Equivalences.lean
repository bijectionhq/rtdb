import RTDB.Link.Generated
import RTDB.Read.FamilyIntake

namespace RTDB.Link.family_member

theorem link_subject_position (routes : Bool) (table part limit : Nat) :
    subject_position routes table part limit ↔ RTDB.Read.FamilyIntake.subjectPosition routes table part limit := by
  simp [subject_position, RTDB.Read.FamilyIntake.subjectPosition, and_assoc]

theorem link_resume_table (start current : Nat) :
    resume_table start current ↔ RTDB.Read.FamilyIntake.resumeTable start current := by
  simp [resume_table, RTDB.Read.FamilyIntake.resumeTable]

theorem link_scan_mask (opened observed : Nat) :
    scan_mask opened observed ↔ RTDB.Read.FamilyIntake.scanMask opened observed := by
  simp [scan_mask, RTDB.Read.FamilyIntake.scanMask]

#print axioms link_subject_position
#print axioms link_resume_table
#print axioms link_scan_mask
#print axioms RTDB.Read.FamilyIntake.subject_scan_boundaries

theorem link_journal_roster (supplied distinct : Nat) (sameIds : Bool) :
    journal_roster supplied distinct sameIds ↔ RTDB.Read.FamilyIntake.journalRoster supplied distinct sameIds := by
  simp [journal_roster, RTDB.Read.FamilyIntake.journalRoster]

theorem link_record_named (actual expected : Nat) :
    record_named actual expected ↔ RTDB.Read.FamilyIntake.recordNamed actual expected := by
  simp [record_named, RTDB.Read.FamilyIntake.recordNamed]

theorem link_image_consumed (bytes records : Nat) :
    image_consumed bytes records ↔ RTDB.Read.FamilyIntake.imageConsumed bytes records := by
  simp [image_consumed, RTDB.Read.FamilyIntake.imageConsumed]

#print axioms link_journal_roster
#print axioms link_record_named
#print axioms link_image_consumed
#print axioms RTDB.Read.FamilyIntake.exact_directory

theorem link_names_reservation (id : Nat) :
    names_reservation id ↔ RTDB.Read.FamilyIntake.namedReservation id := by
  simp [names_reservation, RTDB.Read.FamilyIntake.namedReservation]

theorem link_key_conflict (held : Option Nat) (asked : Nat) :
    key_conflict held asked ↔ RTDB.Read.FamilyIntake.keyConflict held asked := by
  simp [key_conflict, RTDB.Read.FamilyIntake.keyConflict]

#print axioms link_key_conflict
#print axioms RTDB.Read.FamilyIntake.retained_key_has_one_child

theorem link_reserved_child (id child : Nat) (root : Option Nat) :
    reserved_child id child root ↔ RTDB.Read.FamilyIntake.reservedChild id child root := by
  simp [reserved_child, RTDB.Read.FamilyIntake.reservedChild]

#print axioms link_names_reservation
#print axioms link_reserved_child

def discardOf : BornDiscard → RTDB.Read.FamilyIntake.BornDiscard
  | .WrongChild => .wrongChild
  | .NoReservation => .noReservation
  | .End => .endChild
  | .KeepAttached => .keepAttached

theorem link_born_discard_spec (id child : Nat) (root : Option Nat) (attached : Option Bool) :
    discardOf (born_discard_spec id child root attached) = RTDB.Read.FamilyIntake.bornDiscard id child root attached := by
  by_cases same : child = id <;> by_cases founder : root = some id <;>
    simp [born_discard_spec, RTDB.Read.FamilyIntake.bornDiscard, same, founder, discardOf]
  cases attached with
  | none => rfl
  | some won => cases won <;> rfl

#print axioms link_born_discard_spec
#print axioms RTDB.Read.FamilyIntake.discard_ends_only_reserved
#print axioms RTDB.Read.FamilyIntake.attach_prevents_discard
#print axioms RTDB.Read.FamilyIntake.discard_excludes_roots_and_substitutions

theorem link_permitted_cut (position : Option Nat) (inherited terminal restores hasDues : Bool) :
    permitted_cut position inherited terminal restores hasDues ↔
      RTDB.Read.FamilyIntake.pendingEvidence position inherited terminal restores hasDues := by
  cases position with
  | none => simp [permitted_cut, RTDB.Read.FamilyIntake.pendingEvidence, and_assoc]
  | some pos => cases pos <;> simp [permitted_cut, RTDB.Read.FamilyIntake.pendingEvidence]

#print axioms link_permitted_cut
#print axioms RTDB.Read.FamilyIntake.pending_evidence_boundaries

theorem link_increasing_heads (earlier first later second : Nat) :
    increasing_heads earlier first later second ↔ RTDB.Read.FamilyIntake.headEdge earlier first later second := by
  rfl

theorem link_retired_head (position floor : Nat) :
    retired_head position floor ↔ RTDB.Read.FamilyIntake.expiredHead position floor := by
  rfl

theorem link_visible_turn (observed intake : Nat) :
    visible_turn observed intake ↔ RTDB.Read.FamilyIntake.visibleTurn observed intake := by
  rfl

#print axioms link_increasing_heads
#print axioms link_retired_head
#print axioms link_visible_turn
#print axioms RTDB.Read.FamilyIntake.intake_and_trim_are_prefixes

theorem link_terminal_held (deadline : Option Int) (now : Int) :
    terminal_held deadline now ↔ RTDB.Read.FamilyIntake.terminalHeld deadline now := by
  cases deadline <;> simp [terminal_held, RTDB.Read.FamilyIntake.terminalHeld]

#print axioms link_terminal_held
#print axioms RTDB.Read.FamilyIntake.terminal_expiry_stable

theorem link_retirement_base (dropped : Int) (hold : Option Int) :
    retirement_base dropped hold = RTDB.Read.FamilyIntake.retirementBase dropped hold := by
  cases hold with
  | none => simp [retirement_base, RTDB.Read.FamilyIntake.retirementBase]
  | some bound =>
    simp only [retirement_base, RTDB.Read.FamilyIntake.retirementBase, Option.getD]
    split <;> omega

#print axioms link_retirement_base
#print axioms RTDB.Read.FamilyIntake.erasure_starts_after_hold

theorem link_scan_peers (members : Nat) :
    scan_peers members ↔ RTDB.Read.FamilyIntake.scanPeers members := by
  simp [scan_peers, RTDB.Read.FamilyIntake.scanPeers]

theorem link_awaiting_member (owners : Option Nat) :
    awaiting_member owners ↔ RTDB.Read.FamilyIntake.awaitingMember owners := by
  simp [awaiting_member, RTDB.Read.FamilyIntake.awaitingMember]

theorem link_erase_status_is_pending (live keys : Bool) :
    erase_status_is_pending live keys ↔ RTDB.Read.FamilyIntake.erasePending live keys := by
  simp [erase_status_is_pending, RTDB.Read.FamilyIntake.erasePending]

theorem link_snapshot_key_matches (issuer : Nat) (target : Option Nat) (published : Bool) :
    snapshot_key_matches issuer target published ↔ RTDB.Read.FamilyIntake.snapshotTarget issuer target published := by
  cases target <;> cases published <;> simp [snapshot_key_matches, RTDB.Read.FamilyIntake.snapshotTarget]

theorem link_latest_key_target (prior next : Nat) :
    latest_key_target prior next = RTDB.Read.FamilyIntake.latestKeyTarget prior next := by
  unfold latest_key_target RTDB.Read.FamilyIntake.latestKeyTarget
  split <;> omega

#print axioms link_scan_peers
#print axioms link_awaiting_member
#print axioms link_erase_status_is_pending
#print axioms link_latest_key_target
#print axioms link_snapshot_key_matches
#print axioms RTDB.Read.FamilyIntake.both_keys_released
#print axioms RTDB.Read.FamilyIntake.live_debt
#print axioms RTDB.Read.FamilyIntake.keys_outlast_settlement

theorem link_history_retained (owners : Nat) :
    history_retained owners ↔ RTDB.Read.FamilyIntake.retainedHistory owners := by
  simp [history_retained, RTDB.Read.FamilyIntake.retainedHistory]

theorem link_registered_root (parent : Option Bool) :
    registered_root parent ↔ RTDB.Read.FamilyIntake.registeredRoot parent := by
  simp [registered_root, RTDB.Read.FamilyIntake.registeredRoot]

theorem link_direct_child (owners : Nat) (sameParent : Bool) (birth : Option Nat) (cut : Nat) :
    direct_child owners sameParent birth cut ↔
      RTDB.Read.FamilyIntake.directChild owners sameParent birth cut := by
  simp [direct_child, RTDB.Read.FamilyIntake.directChild, RTDB.Read.FamilyIntake.retainedHistory, and_assoc]

#print axioms link_history_retained
#print axioms link_registered_root
#print axioms link_direct_child
#print axioms RTDB.Read.FamilyIntake.unique_direct_birth
#print axioms RTDB.Read.FamilyIntake.absent_has_no_root

theorem link_resumes (sameContext : Bool) (issued head : Nat) (inRange : Bool) :
    resumes sameContext issued head inRange ↔
      RTDB.Read.FamilyIntake.pendingResume sameContext issued head inRange := by
  simp [resumes, RTDB.Read.FamilyIntake.pendingResume, and_assoc]

theorem link_head_stands (captured current : Nat) (sameTerminal : Bool) :
    head_stands captured current sameTerminal ↔
      RTDB.Read.FamilyIntake.pendingHead captured current sameTerminal := by
  simp [head_stands, RTDB.Read.FamilyIntake.pendingHead]

theorem link_live (terminal undone : Bool) :
    live terminal undone ↔ RTDB.Read.FamilyIntake.pendingFire terminal undone := by
  cases terminal <;> cases undone <;> simp [live, RTDB.Read.FamilyIntake.pendingFire]

theorem resume_after_write {issued prepared later : Nat}
    (valid : resumes true issued prepared true) (advanced : prepared < later) :
    resumes true issued later true ∧ ¬ head_stands prepared later true := by
  rw [link_resumes, link_head_stands]
  exact RTDB.Read.FamilyIntake.watermark_outlives_preparation ((link_resumes _ _ _ _).mp valid) advanced

#print axioms link_resumes
#print axioms link_head_stands
#print axioms link_live
#print axioms resume_after_write
#print axioms RTDB.Read.FamilyIntake.pending_page_boundary

theorem link_holds_head (found : Option Nat) (head : Nat) :
    holds_head found head ↔ RTDB.Read.FamilyIntake.holdsHead found head := by
  simp [holds_head, RTDB.Read.FamilyIntake.holdsHead]

theorem link_takes_turn (rewind keep : Bool) :
    takes_turn rewind keep ↔ RTDB.Read.FamilyIntake.takesTurn rewind keep := by
  simp [takes_turn, RTDB.Read.FamilyIntake.takesTurn]

#print axioms link_holds_head
#print axioms link_takes_turn
#print axioms RTDB.Read.FamilyIntake.stationary_turn

theorem link_roster_fits (retired live epoch : Nat) :
    roster_fits retired live epoch ↔ RTDB.Read.FamilyIntake.rosterFits retired live epoch := by
  unfold roster_fits RTDB.Read.FamilyIntake.rosterFits
  omega

theorem link_revision_step (prior epoch next : Nat) :
    revision_step prior epoch next ↔ RTDB.Read.FamilyIntake.revisionStep prior epoch next := by
  unfold revision_step RTDB.Read.FamilyIntake.revisionStep
  omega

#print axioms link_roster_fits
#print axioms link_revision_step

theorem link_birth_slot (born epoch : Nat) (unique : Bool) :
    birth_slot born epoch unique ↔ RTDB.Read.FamilyIntake.birthSlot born epoch unique := by
  simp [birth_slot, RTDB.Read.FamilyIntake.birthSlot, and_assoc]

theorem link_observed_at (born observed epoch : Nat) :
    observed_at born observed epoch ↔ RTDB.Read.FamilyIntake.observation born observed epoch := by
  simp [observed_at, RTDB.Read.FamilyIntake.observation]

theorem link_live_ancestor (sameRoot : Bool) (ancestor born : Nat) (inherited : Bool) :
    live_ancestor sameRoot ancestor born inherited ↔
      RTDB.Read.FamilyIntake.liveAncestor sameRoot ancestor born inherited := by
  simp [live_ancestor, RTDB.Read.FamilyIntake.liveAncestor, and_assoc]

theorem link_completes (drained : Bool) (visits rows : Nat) :
    completes drained visits rows ↔ RTDB.Read.FamilyIntake.completed drained visits rows := by
  cases drained <;> simp [completes, RTDB.Read.FamilyIntake.completed]

theorem link_scan_budget (visits rows bytes limit : Nat) :
    scan_budget visits rows bytes limit ↔ RTDB.Read.FamilyIntake.funded visits rows bytes limit := by
  simp [scan_budget, RTDB.Read.FamilyIntake.funded, and_assoc]

theorem link_resume_allowed (sameRequest : Bool) (issued revision intake epoch member : Nat) (positioned : Bool) :
    resume_allowed sameRequest issued revision intake epoch member positioned ↔
      RTDB.Read.FamilyIntake.admitted sameRequest issued revision intake epoch member positioned := by
  cases sameRequest <;> cases positioned <;>
    simp [resume_allowed, RTDB.Read.FamilyIntake.admitted, and_assoc]

#print axioms link_birth_slot
#print axioms link_observed_at
#print axioms link_live_ancestor
#print axioms RTDB.Read.FamilyIntake.ancestor_precedes_observation
#print axioms link_completes
#print axioms RTDB.Read.FamilyIntake.completed_after_work
#print axioms link_scan_budget
#print axioms RTDB.Read.FamilyIntake.funded_after_caps
#print axioms link_resume_allowed
#print axioms RTDB.Read.FamilyIntake.stable_intake

theorem link_needs_lease (active liveParent : Bool) :
    needs_lease active liveParent ↔ RTDB.Read.FamilyIntake.needsLease active liveParent := by
  simp [needs_lease, RTDB.Read.FamilyIntake.needsLease]

theorem link_covers (floor head cut : Nat) :
    covers floor head cut ↔ RTDB.Read.FamilyIntake.retainsCut floor head cut := by
  simp [covers, RTDB.Read.FamilyIntake.retainsCut]

theorem link_linked (cut born : Nat) (inherited : Bool) :
    linked cut born inherited ↔ RTDB.Read.FamilyIntake.inheritedBirth cut born inherited := by
  simp [linked, RTDB.Read.FamilyIntake.inheritedBirth]

theorem link_birth (parent : Option Nat) :
    birth parent = RTDB.Read.FamilyIntake.birthPosition parent := by
  cases parent <;> simp [birth, RTDB.Read.FamilyIntake.birthPosition]

theorem link_full_roster (count : Nat) (sameIds : Bool) :
    full_roster count sameIds ↔ RTDB.Read.FamilyIntake.fullRoster count sameIds := by
  simp [full_roster, RTDB.Read.FamilyIntake.fullRoster]

#print axioms link_needs_lease
#print axioms link_covers
#print axioms link_linked
#print axioms link_birth
#print axioms link_full_roster
#print axioms RTDB.Read.FamilyIntake.reopened_lease
#print axioms RTDB.Read.FamilyIntake.full_image_needs_keys

theorem link_early_witness (fresh present : Bool) :
    early_witness fresh present ↔ RTDB.Read.FamilyIntake.earlyWitness fresh present := by
  cases fresh <;> simp [early_witness, RTDB.Read.FamilyIntake.earlyWitness]

theorem link_names_member (held asked : Nat) :
    names_member held asked ↔ RTDB.Read.FamilyIntake.namesMember held asked := by
  simp [names_member, RTDB.Read.FamilyIntake.namesMember]

theorem link_is_purge_history (held asked : Nat) (sameLedger : Bool) :
    is_purge_history held asked sameLedger ↔ RTDB.Read.FamilyIntake.purgeHistory held asked sameLedger := by
  simp [is_purge_history, RTDB.Read.FamilyIntake.purgeHistory]

theorem link_owes_progress (pending : Bool) (targets : Nat) :
    owes_progress pending targets ↔ RTDB.Read.FamilyIntake.progressNeeded pending targets := by
  simp [owes_progress, RTDB.Read.FamilyIntake.progressNeeded]

theorem link_settled_any (resolved : Nat) :
    settled_any resolved ↔ RTDB.Read.FamilyIntake.settlementChanged resolved := by
  simp [settled_any, RTDB.Read.FamilyIntake.settlementChanged]

theorem link_progressed (before moved retained : Bool) :
    progressed before moved retained ↔ RTDB.Read.FamilyIntake.collectionChanged before moved retained := by
  cases before <;> cases moved <;> cases retained <;>
    simp [progressed, RTDB.Read.FamilyIntake.collectionChanged]

#print axioms link_early_witness
#print axioms link_names_member
#print axioms link_is_purge_history
#print axioms link_owes_progress
#print axioms link_settled_any
#print axioms link_progressed
#print axioms RTDB.Read.FamilyIntake.fresh_keeps_witness_inside
#print axioms RTDB.Read.FamilyIntake.collection_names_one_member
#print axioms RTDB.Read.FamilyIntake.stationary_collection

theorem link_evidence_baseline (floor : Nat) (predecessor : Option Nat) :
    evidence_baseline floor predecessor = RTDB.Read.FamilyIntake.evidenceBaseline floor predecessor := by
  cases predecessor with
  | none => rfl
  | some pos => rfl

theorem link_receipt_evidence (inherits : Bool) (birth head pos : Nat) (expired : Bool) :
    receipt_evidence inherits birth head pos expired ↔
      RTDB.Read.FamilyIntake.receiptEvidence inherits birth head pos expired := by
  cases inherits <;> cases expired <;>
    simp [receipt_evidence, RTDB.Read.FamilyIntake.receiptEvidence, and_assoc]

#print axioms link_evidence_baseline
#print axioms link_receipt_evidence
#print axioms RTDB.Read.FamilyIntake.baseline_keeps_latest
#print axioms RTDB.Read.FamilyIntake.receipt_survives_collection
#print axioms RTDB.Read.FamilyIntake.filtered_excludes_inherited

end RTDB.Link.family_member
