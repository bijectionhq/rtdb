import RTDB.Link.Generated
import RTDB.Erase.Physical
import RTDB.Recovery.EmbeddedWal

namespace RTDB.Link.embedded_wal

open RTDB.Recovery

theorem link_receipt_backed (durable published : Bool) :
    receipt_backed durable published ↔ RTDB.Erase.Physical.receiptBacked durable published := by
  cases durable <;> cases published <;> simp [receipt_backed, RTDB.Erase.Physical.receiptBacked]

theorem link_removal_time (memory barrier : Int) :
    some (removal_time memory barrier) = RTDB.Erase.Physical.localSettlement memory (some barrier) := by
  change some (removal_time memory barrier) = some (if memory < barrier then barrier else memory)
  apply congrArg some
  unfold removal_time
  split <;> split <;> omega

#print axioms link_receipt_backed
#print axioms link_removal_time

theorem link_refused_pin_image (armed remains sameDatabase : Bool) (head proposed : Nat) (sameParent : Bool) :
    refused_pin_image armed remains sameDatabase head proposed sameParent ↔
      EmbeddedWal.refusedPinImage armed remains sameDatabase head proposed sameParent := by
  cases remains <;> simp [refused_pin_image, EmbeddedWal.refusedPinImage, and_assoc]

#print axioms link_refused_pin_image

theorem link_child_stamp_spec (inherited parent : Option Int) (stamp : Int) :
    child_stamp_spec inherited parent stamp ↔ EmbeddedWal.childStamp inherited parent stamp := by
  cases inherited <;> cases parent <;>
    simp [child_stamp_spec, EmbeddedWal.childStamp, EmbeddedWal.laterTime] <;> omega

#print axioms link_child_stamp_spec
#print axioms EmbeddedWal.child_dominates_parent

theorem link_expiry_plan_spec (witness : Int) (ordered : Option Int) (stamp : Int) :
    expiry_plan_spec witness ordered stamp ↔ EmbeddedWal.expiryStamp witness ordered stamp := by
  cases ordered <;> simp [expiry_plan_spec, EmbeddedWal.expiryStamp] <;> omega

#print axioms link_expiry_plan_spec
#print axioms EmbeddedWal.expiry_stamp_is_least

theorem link_certain (stopped : Option Bool) :
    certain stopped ↔ EmbeddedWal.canServe stopped := by
  cases stopped with
  | none => simp [certain, EmbeddedWal.canServe]
  | some failed => cases failed <;> simp [certain, EmbeddedWal.canServe]

theorem local_reply_after_turn (prior failed : Bool) :
    certain (some (prior || failed)) ↔ prior = false ∧ failed = false := by
  rw [link_certain, EmbeddedWal.serve_after_turn]

#print axioms link_certain
#print axioms local_reply_after_turn
#print axioms EmbeddedWal.served_after_switch

theorem link_window_admits (stamp : Int) (opens : Option Int) :
    window_admits stamp opens ↔ EmbeddedWal.windowAdmits stamp opens := by
  cases opens <;> simp [window_admits, EmbeddedWal.windowAdmits]

#print axioms link_window_admits
#print axioms EmbeddedWal.sibling_order_at_opening

theorem link_clock_witness (lower ordered : Option Int) :
    clock_witness lower ordered = EmbeddedWal.clockWitness lower ordered := by
  cases lower <;> rfl

theorem link_group_covers (same : Bool) (start required through : Nat) :
    group_covers same start required through ↔ EmbeddedWal.groupCovers same start required through := by
  simp [group_covers, EmbeddedWal.groupCovers, and_assoc]

theorem link_session_stopped (failed : Bool) (holders : Option Nat) :
    session_stopped failed holders ↔ EmbeddedWal.sessionStopped failed holders := by
  simp [session_stopped, EmbeddedWal.sessionStopped]

def replyPathOf : ReplyPath → EmbeddedWal.ReplyPath
  | .Direct => .direct
  | .Group => .group

theorem link_permits_reply (path : ReplyPath) (grouped stopped : Bool) :
    permits_reply path grouped stopped ↔ EmbeddedWal.permitsReply (replyPathOf path) grouped stopped := by
  cases path <;> cases grouped <;> cases stopped <;> simp [permits_reply, EmbeddedWal.permitsReply, replyPathOf]

theorem link_turn_settled (stopped pending : Bool) :
    turn_settled stopped pending ↔ EmbeddedWal.turnSettled stopped pending := by
  cases stopped <;> cases pending <;> simp [turn_settled, EmbeddedWal.turnSettled]

#print axioms link_session_stopped
#print axioms link_permits_reply
#print axioms link_turn_settled
#print axioms EmbeddedWal.reply_paths_disjoint
#print axioms EmbeddedWal.deferred_only_after_clock

theorem link_receipt_origin (log : Bool) (pos : Nat) (time : Int) (head : Nat) (stamp : Int) :
    receipt_origin log pos time head stamp ↔ EmbeddedWal.receiptOrigin log pos time head stamp := by
  simp [receipt_origin, EmbeddedWal.receiptOrigin, and_assoc]

#print axioms link_group_covers
#print axioms link_receipt_origin

theorem link_submission_advance (same : Bool) (previous : Nat) (time : Int) (next : Nat) (stamp : Int) :
    submission_advance same previous time next stamp ↔ EmbeddedWal.submissionAdvance same previous time next stamp := by
  simp [submission_advance, EmbeddedWal.submissionAdvance, and_assoc]

theorem link_register_advance (register : Bool) (previous next : Nat) :
    register_advance register previous next ↔ EmbeddedWal.registerAdvance register previous next := by
  simp [register_advance, EmbeddedWal.registerAdvance]

#print axioms link_submission_advance
#print axioms link_register_advance
#print axioms EmbeddedWal.prior_receipt_survives
#print axioms EmbeddedWal.no_intervening_register
#print axioms EmbeddedWal.group_covers_iff
#print axioms EmbeddedWal.release_exact

theorem link_window_elapsed (recorded lower : Int) (micros : Nat) :
    window_elapsed recorded lower micros ↔ EmbeddedWal.windowElapsed recorded lower micros := by
  simp [window_elapsed, EmbeddedWal.windowElapsed]

#print axioms link_window_elapsed
#print axioms EmbeddedWal.elapsed_prefix_safe
#print axioms EmbeddedWal.elapsed_prefix_exact
#print axioms EmbeddedWal.elapsed_monotone

theorem link_later_time (prior : Option Int) (offered : Int) :
    later_time prior offered = EmbeddedWal.laterTime prior offered := by
  cases prior with
  | none => rfl
  | some held =>
    simp only [later_time, EmbeddedWal.laterTime]
    split <;> omega

#print axioms link_clock_witness
#print axioms link_later_time
#print axioms EmbeddedWal.physical_witness_after_order
#print axioms EmbeddedWal.logical_witness_at_empty_order

theorem link_journal_generation (base sequence turns : Nat) :
    journal_generation base sequence turns ↔ EmbeddedWal.journalGeneration base sequence turns := by
  simp [journal_generation, EmbeddedWal.journalGeneration, and_assoc]

theorem link_journal_lengths (checkpoint committed frame suffix : Nat) :
    journal_lengths checkpoint committed frame suffix ↔ EmbeddedWal.journalLengths checkpoint committed frame suffix := by
  simp [journal_lengths, EmbeddedWal.journalLengths, and_assoc]

theorem link_file_covers (length committed limit : Nat) :
    file_covers length committed limit ↔ EmbeddedWal.fileCovers length committed limit := by
  simp [file_covers, EmbeddedWal.fileCovers]

theorem link_sealed_size (size limit : Nat) :
    sealed_size size limit ↔ EmbeddedWal.sealedSize size limit := by
  simp [sealed_size, EmbeddedWal.sealedSize]

theorem link_can_extend (rotating : Bool) (base sequence turns : Nat) :
    can_extend rotating base sequence turns ↔ EmbeddedWal.canExtend rotating base sequence turns := by
  cases rotating <;> simp [can_extend, EmbeddedWal.canExtend, EmbeddedWal.journalGeneration, and_assoc]

theorem link_record_fits (payload overhead room : Nat) :
    record_fits payload overhead room ↔ EmbeddedWal.recordFits payload overhead room := by
  simp [record_fits, EmbeddedWal.recordFits]

theorem link_manifest_space_spec (room decoded : Nat) :
    manifest_space_spec room decoded = EmbeddedWal.manifestSpace room decoded := by
  simp [manifest_space_spec, EmbeddedWal.manifestSpace]

theorem link_manifest_extent_spec (low high ceiling : Nat) :
    manifest_extent_spec low high ceiling = EmbeddedWal.manifestExtent low high ceiling := by
  simp only [manifest_extent_spec, EmbeddedWal.manifestExtent, Nat.min_def] <;> (repeat' split) <;> omega

theorem link_manifest_fits_spec (extent : Option Nat) (limit : Nat) :
    manifest_fits_spec extent limit ↔ EmbeddedWal.manifestFits extent limit := by
  cases extent <;> simp [manifest_fits_spec, EmbeddedWal.manifestFits]

theorem link_drops_record (edit : Bool) (encoded : Nat) :
    drops_record edit encoded ↔ EmbeddedWal.dropsRecord edit encoded := by
  cases edit <;> simp [drops_record, EmbeddedWal.dropsRecord]

#print axioms link_manifest_space_spec
#print axioms link_manifest_extent_spec
#print axioms link_manifest_fits_spec
#print axioms EmbeddedWal.manifest_extension
#print axioms link_drops_record
#print axioms EmbeddedWal.manifest_space_exact
#print axioms EmbeddedWal.FamilyJournal.absent_after_edit
#print axioms EmbeddedWal.FamilyJournal.empty_replacement

#print axioms link_can_extend
#print axioms link_record_fits
#print axioms EmbeddedWal.extended_marker

theorem link_checkpoint_end (committed remaining checkpoint : Nat) :
    checkpoint_end committed remaining checkpoint ↔ EmbeddedWal.checkpointEnd committed remaining checkpoint := by
  simp [checkpoint_end, EmbeddedWal.checkpointEnd]

theorem link_replay_complete (remaining : Nat) (sameTail sameImage : Bool) :
    replay_complete remaining sameTail sameImage ↔ EmbeddedWal.replayComplete remaining sameTail sameImage := by
  simp [replay_complete, EmbeddedWal.replayComplete, and_assoc]

#print axioms link_file_covers
#print axioms link_sealed_size
#print axioms link_checkpoint_end
#print axioms link_replay_complete
#print axioms EmbeddedWal.selected_prefix
#print axioms EmbeddedWal.no_extra_committed_byte

theorem link_receipt_due (sequence base : Nat) (dated : Bool) :
    receipt_due sequence base dated ↔ EmbeddedWal.receiptDue sequence base dated := by
  cases dated <;> simp [receipt_due, EmbeddedWal.receiptDue]

theorem link_delta_extent (used count length : Nat) :
    delta_extent used count length ↔ EmbeddedWal.deltaExtent used count length := by
  simp [delta_extent, EmbeddedWal.deltaExtent]

theorem link_literal_marker_spec (count : Nat) :
    literal_marker_spec count = EmbeddedWal.literalMarker count := by
  simp [literal_marker_spec, EmbeddedWal.literalMarker]

theorem link_delta_source_spec (offset count prior remaining : Nat) :
    delta_source_spec offset count prior remaining ↔ EmbeddedWal.deltaSource offset count prior remaining := by
  by_cases literal : offset = 4294967295 <;>
    simp [delta_source_spec, EmbeddedWal.deltaSource, EmbeddedWal.deltaExtent, literal]

#print axioms link_literal_marker_spec
#print axioms link_delta_source_spec
#print axioms EmbeddedWal.literal_source
#print axioms EmbeddedWal.FamilyJournal.checked_span

#print axioms link_journal_generation
#print axioms link_journal_lengths
#print axioms link_receipt_due
#print axioms link_delta_extent
#print axioms EmbeddedWal.journal_receipt_at_base
#print axioms EmbeddedWal.bounded_journal_replay

theorem link_member_head (sameDatabase : Bool) (recorded : Option Nat) (position : Nat) :
    member_head sameDatabase recorded position ↔ EmbeddedWal.memberHead sameDatabase recorded position := by
  simp [member_head, EmbeddedWal.memberHead]

theorem link_member_identity (sameKey : Bool) (born priorBirth : Nat) (sameRoot : Bool) :
    member_identity sameKey born priorBirth sameRoot ↔
      EmbeddedWal.memberIdentity sameKey born priorBirth sameRoot := by
  simp [member_identity, EmbeddedWal.memberIdentity, and_assoc]

theorem link_member_motion (prior position : Nat) (sameCut : Bool) :
    member_motion prior position sameCut ↔ EmbeddedWal.memberMotion prior position sameCut := by
  simp [member_motion, EmbeddedWal.memberMotion]

theorem link_published_issuer (current : Bool) (entry : Option (Bool × Bool)) :
    published_issuer current entry ↔ EmbeddedWal.publishedIssuer current entry := by
  simp [published_issuer, EmbeddedWal.publishedIssuer]

#print axioms link_member_head
#print axioms link_member_identity
#print axioms link_member_motion
#print axioms link_published_issuer
#print axioms EmbeddedWal.stationary_member

theorem link_family_successor (stopped : Bool) (current next : Nat) :
    family_successor stopped current next ↔ EmbeddedWal.familySuccessor stopped current next := by
  cases stopped <;> simp [family_successor, EmbeddedWal.familySuccessor]

theorem link_published (sequence : Nat) :
    published sequence ↔ EmbeddedWal.familyPublished sequence := by
  simp [published, EmbeddedWal.familyPublished]

theorem link_whole (members keys known : Nat) :
    whole members keys known ↔ EmbeddedWal.familyRoster members keys known := by
  rfl

#print axioms link_family_successor
#print axioms link_published
#print axioms link_whole
#print axioms EmbeddedWal.family_checkpoint_bounds
#print axioms EmbeddedWal.fenced_family_cannot_advance

theorem link_register_fits (trailing : Nat) (snapshot prior : Option Int) :
    register_fits trailing snapshot prior ↔ EmbeddedWal.registerPayload trailing snapshot prior := by
  rfl

theorem link_raises_floor (held recorded : Nat) :
    raises_floor held recorded ↔ EmbeddedWal.needsCollection held recorded := by
  rfl

theorem link_floor_agrees (observed recorded : Nat) :
    floor_agrees observed recorded ↔ EmbeddedWal.restoredFloor observed recorded := by
  rfl

#print axioms link_register_fits
#print axioms link_raises_floor
#print axioms link_floor_agrees

def publicationOf : Publication → EmbeddedWal.Publication
  | .Copying => .copying
  | .Uncertain => .uncertain
  | .Settled => .settled

theorem link_capture_ready (floor head capturedFloor capturedHead : Nat) :
    capture_ready floor head capturedFloor capturedHead ↔
      EmbeddedWal.captureReady floor head capturedFloor capturedHead := by
  simp [capture_ready, EmbeddedWal.captureReady]

theorem link_may_install (phase : Publication) :
    may_install phase ↔ EmbeddedWal.mayInstall (publicationOf phase) := by
  cases phase <;> simp [may_install, EmbeddedWal.mayInstall, publicationOf]

theorem link_switches (phase : Publication) :
    switches phase ↔ EmbeddedWal.switches (publicationOf phase) := by
  cases phase <;> simp [switches, EmbeddedWal.switches, publicationOf]

theorem link_must_stop (phase : Publication) (mirrored : Bool) :
    must_stop phase mirrored ↔ EmbeddedWal.mustStop (publicationOf phase) mirrored := by
  cases phase <;> cases mirrored <;> simp [must_stop, EmbeddedWal.mustStop, publicationOf]

theorem local_reply_after_switch {phase : Publication} {mirrored stopped : Bool}
    (switched : switches phase) (fenced : must_stop phase mirrored → stopped = true)
    (served : certain (some stopped)) : publicationOf phase = .settled ∧ mirrored = true := by
  exact EmbeddedWal.served_after_switch ((link_switches phase).mp switched)
    (fun stop => fenced ((link_must_stop phase mirrored).mpr stop)) ((link_certain _).mp served)

#print axioms local_reply_after_switch

theorem link_published_checkpoint (phase : Publication) (previous captured : Nat) :
    published_checkpoint phase previous captured =
      EmbeddedWal.publishedCheckpoint (publicationOf phase) previous captured := by
  cases phase <;> simp [published_checkpoint, EmbeddedWal.publishedCheckpoint, publicationOf]

theorem link_follows (action kind : UInt8) (sameParent sameWitness : Bool) :
    follows action kind sameParent sameWitness ↔
      EmbeddedWal.controlHeader action kind sameParent sameWitness := by
  simp [follows, EmbeddedWal.controlHeader, and_assoc]

theorem link_basis_stands (sameDatabase sameWitness : Bool) (prior current : Nat) :
    basis_stands sameDatabase sameWitness prior current ↔
      EmbeddedWal.registerBasis sameDatabase sameWitness prior current := by
  simp [basis_stands, EmbeddedWal.registerBasis, and_assoc]

theorem link_advanced_entry (expected : Bool) (time : Option Int) :
    advanced_entry expected time = EmbeddedWal.advancedEntry expected time := by
  cases expected <;> simp [advanced_entry, EmbeddedWal.advancedEntry]

theorem link_register_head (current : Nat) (position : Option Nat) :
    register_head current position = EmbeddedWal.registerHead current position := by
  cases position <;> simp [register_head, EmbeddedWal.registerHead]

theorem link_fires (changed trailing : Nat) :
    fires changed trailing ↔ EmbeddedWal.firingPayload changed trailing := by
  simp [fires, EmbeddedWal.firingPayload]

theorem link_collection_admitted (observed recorded : Nat) (sameClamp : Bool) :
    collection_admitted observed recorded sameClamp ↔
      EmbeddedWal.collectionAdmitted observed recorded sameClamp := by
  simp [collection_admitted, EmbeddedWal.collectionAdmitted]

theorem link_advances_clock (prior : Option Int) (offered : Int) :
    advances_clock prior offered ↔ EmbeddedWal.advancesClock prior offered := by
  cases prior <;> simp [advances_clock, EmbeddedWal.advancesClock]

theorem link_clock_move_spec (prior : Option Int) (offered : Int) :
    clock_move_spec prior offered = EmbeddedWal.clockRecord prior offered := by
  cases prior <;> rfl

theorem link_register_of_clock (snapshot : Option Int) (time : Int) :
    register_of_clock snapshot time ↔ EmbeddedWal.clockRegister snapshot time := by
  rfl

#print axioms link_clock_move_spec
#print axioms link_register_of_clock
#print axioms EmbeddedWal.installed_clock_cannot_repeat

theorem link_register_floor (retained recorded through : Nat) :
    register_floor retained recorded through ↔ EmbeddedWal.registerFloor retained recorded through := by
  simp [register_floor, EmbeddedWal.registerFloor]

theorem link_collection_fits (retained recorded requested through trailing : Nat) :
    collection_fits retained recorded requested through trailing ↔
      EmbeddedWal.collectionFits retained recorded requested through trailing := by
  simp [collection_fits, EmbeddedWal.collectionFits, EmbeddedWal.registerFloor, and_assoc, and_left_comm, and_comm]

theorem link_covered (number checkpoint : Nat) :
    covered number checkpoint ↔ EmbeddedWal.covered number checkpoint := by
  simp [covered, EmbeddedWal.covered]

theorem link_follows_frame (previous : Option Nat) (number checkpoint : Nat) :
    follows_frame previous number checkpoint ↔ EmbeddedWal.follows previous number checkpoint := by
  cases previous <;> simp [follows_frame, EmbeddedWal.follows] <;> omega

theorem link_recovered_sequence_spec (previous : Option Nat) (checkpoint : Nat) :
    recovered_sequence_spec previous checkpoint = EmbeddedWal.head previous checkpoint := by
  cases previous <;> simp [recovered_sequence_spec, EmbeddedWal.head] <;> split <;> omega

#print axioms link_capture_ready
#print axioms link_may_install
#print axioms link_switches
#print axioms link_must_stop
#print axioms link_published_checkpoint
#print axioms EmbeddedWal.continued_after_switch
#print axioms EmbeddedWal.newly_covered
#print axioms link_follows
#print axioms link_basis_stands
#print axioms link_advanced_entry
#print axioms link_register_head
#print axioms link_fires
#print axioms link_collection_admitted
#print axioms link_advances_clock
#print axioms EmbeddedWal.firing_cannot_change_kind
#print axioms EmbeddedWal.folded_clock_refuses_older
#print axioms EmbeddedWal.advanced_entry_has_parent
#print axioms EmbeddedWal.stationary_register_replays
#print axioms EmbeddedWal.replay_keeps_recorded_floor
#print axioms link_register_floor
#print axioms link_collection_fits
#print axioms EmbeddedWal.older_checkpoint_replays_collection
#print axioms link_covered
#print axioms link_follows_frame
#print axioms link_recovered_sequence_spec
#print axioms EmbeddedWal.replay_count

end RTDB.Link.embedded_wal
