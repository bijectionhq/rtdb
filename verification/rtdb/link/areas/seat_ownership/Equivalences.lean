import RTDB.Link.Generated
import RTDB.Log.RecordedEpochs
import RTDB.System.Multi.SeatOwnership
import RTDB.System.Multi.Succession
import RTDB.System.PrivateRestore

/-! Seat ownership. `cell/src/lifecycle/tenure.rs` and `cell-membership/src/membership/absence_step.rs` decide which writer
a residency installs, keeps, parks or replaces, and `log/src/scoped_head/ownership.rs` which seat a head names, which epoch
a seal records and which seal passes a quarantined one. `RTDB.System.Multi.SeatOwnership` composes the same decisions with the
register's tenures. -/

namespace RTDB.Link.seat_ownership

open RTDB.System.Multi

theorem link_admits (sealed_at lowest : Nat) (pinned : Bool) :
    admits sealed_at lowest pinned <-> SeatOwnership.admits sealed_at lowest pinned = true := by
  cases pinned <;> simp [admits, SeatOwnership.admits]

theorem link_serves (occupied named : Option Nat) :
    serves occupied named <-> SeatOwnership.serves occupied named = true := by
  cases occupied <;> cases named <;> simp [serves, SeatOwnership.serves]

theorem link_continues (held opened : Nat) (recorded : Bool) :
    continues held opened recorded <-> SeatOwnership.continues held opened recorded = true := by
  cases recorded <;> simp [continues, SeatOwnership.continues]

def basisOf : Basis -> SeatOwnership.Basis (Vector UInt8 32)
  | .Standing digest => .standing digest
  | .Segment id => .segment id

def decisionOf (decision : Decision) : SeatOwnership.Decision (Vector UInt8 32) :=
  ⟨decision.epoch, basisOf decision.basis⟩

theorem link_authorizes (decided current : Decision) :
    authorizes decided current <-> SeatOwnership.authorizes (decisionOf decided) (decisionOf current) = true := by
  obtain ⟨epoch, basis⟩ := decided
  obtain ⟨now, found⟩ := current
  cases basis <;> cases found <;>
    simp [authorizes, SeatOwnership.authorizes, decisionOf, basisOf, Vector.toList_inj]

theorem link_succeeds (predecessor : Nat) (named : Option Nat) :
    succeeds predecessor named <-> SeatOwnership.succeeds predecessor named = true := by
  cases named <;> simp [succeeds, SeatOwnership.succeeds]

/-! `log/src/scoped_head/ownership.rs`. -/

def leaveOf : RTDB.Log.RecordedEpochs.SealCheck → Leave
  | .consumes => .Consumes
  | .resolves => .Resolves
  | .asks => .Asks
  | .refused => .Refused

theorem link_leave_spec (controlled selects ending recovers : Bool) :
    leave_spec controlled selects ending recovers =
      leaveOf (RTDB.Log.RecordedEpochs.sealCheck controlled selects ending recovers) := by
  cases controlled <;> cases selects <;> cases ending <;> cases recovers <;>
    simp [leave_spec, leaveOf, RTDB.Log.RecordedEpochs.sealCheck]

theorem link_held_back (marked ending recovers : Bool) :
    held_back marked ending recovers <-> Succession.refusedByQuarantine marked ending recovers = true := by
  cases marked <;> cases ending <;> cases recovers <;> simp [held_back, Succession.refusedByQuarantine]

theorem link_order_matches_spec (stated shown : Option (Vector UInt8 32)) :
    order_matches_spec stated shown ↔ RTDB.Log.RecordedEpochs.orderMatches stated shown := by
  cases stated <;> cases shown <;>
    simp [order_matches_spec, RTDB.Log.RecordedEpochs.orderMatches, Vector.toList_inj]

theorem link_install_order (ended : Bool) (stated shown : Option (Vector UInt8 32)) :
    install_order ended stated shown ↔ RTDB.Log.RecordedEpochs.installOrder ended stated shown := by
  cases ended <;> simp [install_order, RTDB.Log.RecordedEpochs.installOrder, link_order_matches_spec]

#print axioms link_order_matches_spec
#print axioms link_install_order

theorem link_resume_basis (cold samePool : Bool) :
    resume_basis cold samePool ↔ RTDB.Log.RecordedEpochs.resumeBasis cold samePool := by
  rfl

theorem link_prepares_resume (cold samePool plain explicitAnnex : Bool) :
    prepares_resume cold samePool plain explicitAnnex ↔
      RTDB.Log.RecordedEpochs.prepareResume cold samePool plain explicitAnnex := by
  simp [prepares_resume, RTDB.Log.RecordedEpochs.prepareResume, RTDB.Log.RecordedEpochs.resumeBasis, and_assoc]

theorem link_wakes (sameDatabase sameAnnex plain setsAnnex : Bool) :
    wakes sameDatabase sameAnnex plain setsAnnex ↔
      RTDB.Log.RecordedEpochs.installResume sameDatabase sameAnnex plain setsAnnex := by
  simp [wakes, RTDB.Log.RecordedEpochs.installResume, and_assoc]

theorem link_is_this_wake (epoch installed : Nat) (samePool landed : Bool) :
    is_this_wake epoch installed samePool landed ↔ RTDB.Log.RecordedEpochs.replayWake epoch installed samePool landed := by
  simp [is_this_wake, RTDB.Log.RecordedEpochs.replayWake, and_assoc]

#print axioms link_resume_basis
#print axioms link_prepares_resume
#print axioms link_wakes
#print axioms link_is_this_wake

theorem link_sealed_epoch (rolls : Option Bool) (held opened : Nat) :
    sealed_epoch rolls held opened = RTDB.Log.RecordedEpochs.sealedEpoch rolls held opened := by
  cases rolls with
  | none => simp [sealed_epoch, RTDB.Log.RecordedEpochs.sealedEpoch]
  | some own => cases own <;> simp [sealed_epoch, RTDB.Log.RecordedEpochs.sealedEpoch]

theorem link_unsealed (before next : Nat × Nat) (same_head was_private still_private : Bool) :
    unsealed before next same_head was_private still_private <->
      RTDB.Log.RecordedEpochs.unsealed before next same_head was_private still_private = true := by
  cases same_head <;> cases was_private <;> cases still_private <;>
    simp [unsealed, RTDB.Log.RecordedEpochs.unsealed]

/-! `log/src/scoped_head/restore.rs`. -/

theorem link_next_writer (base : Nat) :
    next_writer base = RTDB.Log.RecordedEpochs.nextWriter base := by
  unfold next_writer RTDB.Log.RecordedEpochs.nextWriter
  have cast : ((base : Int) + 1) = ((base + 1 : Nat) : Int) := by omega
  rw [cast]
  split
  · rw [clipUnsigned_nat 64 _ (by omega)]
  · rfl

theorem link_restored_past (last : Option Nat) (marker : Nat) :
    restored_past last marker ↔ RTDB.System.PrivateRestore.coveredMarker last marker := by
  cases last <;> simp [restored_past, RTDB.System.PrivateRestore.coveredMarker]

#print axioms link_restored_past

theorem link_checks_seal (ending : Option Bool) (observed expected : Nat) :
    checks_seal ending observed expected ↔ RTDB.System.PrivateRestore.checksSeal ending observed expected := by
  simp [checks_seal, RTDB.System.PrivateRestore.checksSeal]

theorem link_selected_image (held retry : Vector UInt8 32) (working expected : Nat)
    (samePool sameHead sameAnnex : Bool) :
    selected_image held retry working expected samePool sameHead sameAnnex ↔
      RTDB.System.PrivateRestore.selectedImage held retry working expected samePool sameHead sameAnnex := by
  simp [selected_image, RTDB.System.PrivateRestore.selectedImage, Vector.toList_inj, and_assoc]

theorem link_cancels (held fenced : Nat × Nat) (stop : Nat) (same_genesis same_writer : Bool) :
    cancels held fenced stop same_genesis same_writer <->
      RTDB.System.PrivateRestore.cancels held fenced stop same_genesis same_writer = true := by
  obtain ⟨segment, first⟩ := held
  obtain ⟨named, start⟩ := fenced
  have cast : (stop : Int) + 1 = (first : Int) <-> stop + 1 = first := by omega
  cases same_genesis <;> cases same_writer <;>
    simp [cancels, RTDB.System.PrivateRestore.cancels, cast, and_assoc]

abbrev hotOf (hot : HotHead) : SeatOwnership.HotHead (Vector UInt8 32) :=
  ⟨hot.segment, hot.writer, hot.opened_segment, hot.opened_writer, hot.opened_node⟩

abbrev seatOf : SeatName -> SeatOwnership.SeatName (Vector UInt8 32)
  | .Segment segment genesis => .segment segment genesis
  | .Tenure writer node database opened => .tenure writer node database opened

theorem link_binds_spec (hot : HotHead) (seat : SeatName) :
    binds_spec hot seat <-> SeatOwnership.binds (hotOf hot) (seatOf seat) = true := by
  cases seat <;>
    simp [binds_spec, SeatOwnership.binds, Vector.toList_inj, and_assoc]

theorem link_names_spec (in_pool scoped_ : Bool) (recorded epoch : Nat) (hot : Option HotHead) (seat : SeatName) :
    names_spec in_pool scoped_ recorded epoch hot seat <->
      SeatOwnership.names in_pool scoped_ recorded epoch (hot.map hotOf) (seatOf seat) = true := by
  cases hot with
  | none => simp [names_spec, SeatOwnership.names]
  | some head => cases scoped_ <;> simp [names_spec, SeatOwnership.names, link_binds_spec, and_assoc]

theorem link_covers (subject version : Nat) (same_writer : Bool) :
    covers subject version same_writer <-> SeatOwnership.covers subject version same_writer = true := by
  cases same_writer <;> simp [covers, SeatOwnership.covers]

/-! `cell/src/lifecycle/succession.rs`. The emitted enums map one to one. -/

def stageOf : Succession.Stage -> Stage
  | .hot => .Hot
  | .cold => .Cold
  | .ended => .End

def standOf : Succession.Stand -> Stand
  | .elsewhere => .Elsewhere
  | .ended => .Ended
  | .other => .Other
  | .here => .Here
  | .parked => .Parked

def endRouteOf : Succession.EndRoute -> EndRoute
  | .parked => .Parked
  | .disputed => .Disputed
  | .lastHot => .LastHot
  | .refused => .Refused

def lossRouteOf : Succession.LossRoute -> LossRoute
  | .declare => .Declare
  | .sealedOnward => .SealedOnward
  | .unproven => .Unproven
  | .declared => .Declared
  | .notLost => .NotLost
  | .notHot => .NotHot

def moveStepOf : Succession.MoveStep -> MoveStep
  | .fenced => .Fenced
  | .adopted => .Adopted

def landingOf : Succession.Landing -> Landing
  | .sealed selected exact => .Seal selected exact
  | .another => .Another
  | .unclear => .Unclear

def adoptionOf : Succession.Adoption -> Adoption
  | .adopted => .Adopted
  | .lost => .Lost
  | .unsettled => .Unsettled

theorem link_stand (in_pool : Bool) (stage : Succession.Stage) (mine : Bool) :
    stand in_pool (stageOf stage) mine = standOf (Succession.stand in_pool stage mine) := by
  cases in_pool <;> cases stage <;> cases mine <;> simp [stand, Succession.stand, stageOf, standOf]

theorem link_end_route (stage : Succession.Stage) (quarantined last : Bool) :
    end_route (stageOf stage) quarantined last = endRouteOf (Succession.endRoute stage quarantined last) := by
  cases stage <;> cases quarantined <;> cases last <;> simp [end_route, Succession.endRoute, stageOf, endRouteOf]

theorem link_ends_unplaced (quarantined placed_elsewhere routed : Bool) :
    ends_unplaced quarantined placed_elsewhere routed <->
      Succession.endsUnplaced quarantined placed_elsewhere routed = true := by
  cases quarantined <;> cases placed_elsewhere <;> cases routed <;> simp [ends_unplaced, Succession.endsUnplaced]

theorem link_loss_route (stage : Succession.Stage) (covered onward declared : Bool) :
    loss_route (stageOf stage) covered onward declared =
      lossRouteOf (Succession.lossRoute stage covered onward declared) := by
  cases stage <;> cases covered <;> cases onward <;> cases declared <;>
    simp [loss_route, Succession.lossRoute, stageOf, lossRouteOf]

def lossRecordOf : Succession.LossRecord -> LossRecord
  | .absent => .Absent
  | .other => .Other
  | .unplanned => .Unplanned
  | .planned successor version => .Planned successor version

def lostHeadOf : Succession.LostHead -> LostHead
  | .unread => .Unread
  | .open_ version => .Open version
  | .lost successor sameOrder => .Lost successor sameOrder
  | .ended => .Ended

def lossCallOf : Succession.LossCall -> LossCall
  | .record => .Record
  | .dispatch successor version => .Dispatch successor version
  | .act => .Act
  | .answer => .Answer
  | .superseded => .Superseded
  | .conflict => .Conflict
  | .unsettled => .Unsettled
  | .ended => .Ended

theorem link_loss_call (record : Succession.LossRecord) (head : Succession.LostHead) :
    loss_call (lossRecordOf record) (lostHeadOf head) = lossCallOf (Succession.lossCall record head) := by
  cases record with
  | absent => simp [loss_call, Succession.lossCall, lossRecordOf, lossCallOf]
  | other => simp [loss_call, Succession.lossCall, lossRecordOf, lossCallOf]
  | unplanned => simp [loss_call, Succession.lossCall, lossRecordOf, lossCallOf]
  | planned successor version =>
    cases head with
    | unread => simp [loss_call, Succession.lossCall, lossRecordOf, lostHeadOf, lossCallOf]
    | open_ found =>
      by_cases same : found = version <;>
        simp [loss_call, Succession.lossCall, lossRecordOf, lostHeadOf, lossCallOf, same]
    | lost named sameOrder =>
      by_cases same : named = successor <;> cases sameOrder <;>
        simp [loss_call, Succession.lossCall, lossRecordOf, lostHeadOf, lossCallOf, same]
    | ended => simp [loss_call, Succession.lossCall, lossRecordOf, lostHeadOf, lossCallOf]

theorem link_loss_can_land (stage : Succession.Stage) (version : Nat) (sealsAt : Option Nat) :
    loss_can_land (stageOf stage) version sealsAt <-> Succession.lossCanLand stage version sealsAt = true := by
  cases stage <;> cases sealsAt <;> simp [loss_can_land, Succession.lossCanLand, stageOf]

theorem link_loss_waits_fit (wait call : Nat) :
    loss_waits_fit wait call <-> Succession.lossWaitsFit wait call = true := by
  unfold loss_waits_fit Succession.lossWaitsFit
  rw [decide_eq_true_iff]
  omega

theorem link_has_quiet_interval (quiet : Nat) :
    has_quiet_interval quiet <-> Succession.hasQuietInterval quiet = true := by
  unfold has_quiet_interval Succession.hasQuietInterval
  rw [decide_eq_true_iff]
  omega

theorem link_loss_budget_fits (wait call : Nat) :
    loss_budget_fits wait call <-> Succession.lossBudgetFits wait call = true := by
  simp only [loss_budget_fits, Succession.lossBudgetFits, Succession.lossWaitsFit, decide_eq_true_iff, Nat.le_min] <;> omega

def keyQuestionOf : Succession.KeyQuestion -> KeyQuestion
  | .idle since => .Idle since
  | .answered proved age => .Answered proved age

def keyActOf : Succession.KeyAct -> KeyAct
  | .keep => .Keep
  | .ask => .Ask
  | .move => .Move
  | .alarm => .Alarm

theorem link_key_act (unread : Option Nat) (question : Succession.KeyQuestion) (wait good : Nat) :
    key_act unread (keyQuestionOf question) wait good = keyActOf (Succession.keyAct unread question wait good) := by
  cases unread with
  | none => simp [key_act, Succession.keyAct, keyActOf]
  | some unread =>
    by_cases early : unread < wait
    · simp [key_act, Succession.keyAct, keyActOf, early]
    · cases question with
      | idle since =>
        cases since with
        | none => simp [key_act, Succession.keyAct, keyQuestionOf, keyActOf, early]
        | some since =>
          by_cases soon : since < wait <;>
            simp [key_act, Succession.keyAct, keyQuestionOf, keyActOf, early, soon]
      | answered proved age =>
        cases proved <;> by_cases fresh : age ≤ good <;>
          simp [key_act, Succession.keyAct, keyQuestionOf, keyActOf, early, fresh]

theorem link_move_step (source destination : Bool) (version last_seal cut : Nat) :
    move_step source destination version last_seal cut =
      (Succession.moveStep source destination version last_seal cut).map moveStepOf := by
  have cast : (last_seal : Int) = (cut : Int) + 1 <-> last_seal = cut + 1 := by omega
  by_cases fenced : version = cut <;> by_cases next : last_seal = cut + 1 <;>
    cases source <;> cases destination <;>
    simp [move_step, Succession.moveStep, moveStepOf, cast, fenced, next]

theorem link_adoption (landing : Succession.Landing) (committed : Bool) :
    adoption (landingOf landing) committed = adoptionOf (Succession.adoption landing committed) := by
  cases landing with
  | sealed selected exact =>
    cases committed <;> cases selected <;> cases exact <;>
      simp [adoption, Succession.adoption, landingOf, adoptionOf]
  | another => cases committed <;> simp [adoption, Succession.adoption, landingOf, adoptionOf]
  | unclear => cases committed <;> simp [adoption, Succession.adoption, landingOf, adoptionOf]

def moveRefusalOf : Succession.MoveRefusal -> MoveRefusal
  | .refused => .Refused
  | .retire => .Retire
  | .stands => .Stands

theorem link_move_refusal (ended retired quarantined : Bool) (selected : Option Succession.MoveStep) :
    move_refusal ended retired quarantined (selected.map moveStepOf) =
      moveRefusalOf (Succession.moveRefusal ended retired quarantined selected) := by
  cases selected with
  | none =>
    cases ended <;> cases retired <;> cases quarantined <;> simp [move_refusal, Succession.moveRefusal, moveRefusalOf]
  | some step => cases step <;> simp [move_refusal, Succession.moveRefusal, moveRefusalOf, moveStepOf]

#print axioms link_admits
#print axioms link_serves
#print axioms link_continues
#print axioms link_authorizes
#print axioms link_succeeds
#print axioms link_leave_spec
#print axioms link_held_back
#print axioms link_sealed_epoch
#print axioms link_unsealed
#print axioms link_next_writer
#print axioms link_checks_seal
#print axioms link_selected_image
#print axioms link_cancels
#print axioms link_binds_spec
#print axioms link_names_spec
#print axioms link_covers
#print axioms link_stand
#print axioms link_end_route
#print axioms link_ends_unplaced
#print axioms link_loss_route
#print axioms link_loss_call
#print axioms link_loss_can_land
#print axioms link_loss_waits_fit
#print axioms link_has_quiet_interval
#print axioms link_loss_budget_fits
#print axioms link_key_act
#print axioms link_move_step
#print axioms link_adoption
#print axioms link_move_refusal

end RTDB.Link.seat_ownership
