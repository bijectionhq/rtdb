import RTDB.Link.Generated
import RTDB.System.Multi.SeatOwnership
import RTDB.System.Multi.Succession

/-! Seat ownership. `cell/src/tenure.rs` and `cell-membership/src/membership/absence_step.rs` decide which writer
a residency installs, keeps, parks or replaces. `RTDB.System.Multi.SeatOwnership` composes the same decisions with the register's
tenures. -/

namespace RTDB.Link.seat_ownership

open RTDB.System.Multi

/-- No writer can be told beforehand at which epoch it opens, so the step is the case without a pin. -/
theorem link_admits (opened lowest : Nat) :
    admits opened lowest <-> SeatOwnership.admits opened lowest false = true := by
  simp [admits, SeatOwnership.admits]

theorem link_serves (occupied named : Option Nat) :
    serves occupied named <-> SeatOwnership.serves occupied named = true := by
  cases occupied <;> cases named <;> simp [serves, SeatOwnership.serves]

def decisionOf (decision : Decision) : SeatOwnership.Decision (Vector UInt8 32) :=
  ⟨decision.epoch, .standing decision.standing⟩

theorem link_authorizes (decided current : Decision) :
    authorizes decided current <-> SeatOwnership.authorizes (decisionOf decided) (decisionOf current) = true := by
  obtain ⟨epoch, standing⟩ := decided
  obtain ⟨now, found⟩ := current
  simp [authorizes, SeatOwnership.authorizes, decisionOf, Vector.toList_inj]

theorem link_succeeds (predecessor : Nat) (named : Option Nat) :
    succeeds predecessor named <-> SeatOwnership.succeeds predecessor named = true := by
  cases named <;> simp [succeeds, SeatOwnership.succeeds]

theorem link_covers (subject version : Nat) (same_writer : Bool) :
    covers subject version same_writer <-> SeatOwnership.covers subject version same_writer = true := by
  cases same_writer <;> simp [covers, SeatOwnership.covers]

/-! `cell/src/lifecycle/succession.rs`. The emitted enums map one to one. -/

def stageOf : Succession.Stage -> Stage
  | .hot => .Hot
  | .cold => .Cold
  | .ended => .End

theorem link_head_stage (ended parked : Bool) :
    head_stage ended parked = stageOf (Succession.headStage ended parked) := by
  cases ended <;> cases parked <;> rfl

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

def moveStepOf : Succession.MoveStep -> MoveStep
  | .fenced => .Fenced
  | .adopted => .Adopted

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

theorem link_loss_wait_fits (wait call : Nat) :
    loss_wait_fits wait call <-> Succession.lossWaitFits wait call = true := by
  unfold loss_wait_fits Succession.lossWaitFits
  rw [decide_eq_true_iff]
  omega

theorem link_loss_budget_fits (wait call : Nat) :
    loss_budget_fits wait call <-> Succession.lossBudgetFits wait call = true := by
  simp only [loss_budget_fits, Succession.lossBudgetFits, Succession.lossWaitFits, decide_eq_true_iff, Nat.le_min] <;> omega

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
#print axioms link_authorizes
#print axioms link_succeeds
#print axioms link_covers
#print axioms link_head_stage
#print axioms link_stand
#print axioms link_end_route
#print axioms link_ends_unplaced
#print axioms link_loss_call
#print axioms link_loss_can_land
#print axioms link_loss_wait_fits
#print axioms link_loss_budget_fits
#print axioms link_key_act
#print axioms link_move_refusal

end RTDB.Link.seat_ownership
