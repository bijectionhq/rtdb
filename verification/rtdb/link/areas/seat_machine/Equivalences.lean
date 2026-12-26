import RTDB.Link.Generated
import RTDB.System.SuccessorCut
import RTDB.System.Compose.ProductionSteps

/-! The writer seat machine. `writer/src/pipeline/seat/phase.rs` `seat_step` is the step every production transition
of the seat (`Phase::start`, `vacate`, `take_out`, `put_back`) ensures in Verus area `retained_watch_ack`; it is the
Lean `SuccessorCut.Seat.step` on which `final_acknowledgement` and `Final.ofSeat` rest. The Verus set of taken
credentials is the Lean `held` predicate. `ack_step`, beside it, is `SeatEvent.ackStep`. -/

namespace RTDB.Link.seat_machine
open Classical

/-- The Lean seat as the emitted machine sees it. -/
def modelOf (s : RTDB.System.SuccessorCut.Seat) : SeatEpochs × Option Nat × PredSet Nat :=
  (⟨s.marks.served⟩, s.serving, fun x => s.held x = true)

/-- The Lean event as the emitted machine names it. -/
def eventOf : RTDB.System.SuccessorCut.SeatEvent → SeatEvent
  | .occupy epoch => .Occupy epoch
  | .withdraw => .Withdraw
  | .take => .Take
  | .reoccupy epoch fits => .Reoccupy epoch fits
  | .ack through epoch => .Ack through epoch

theorem link_admits (marks : RTDB.System.SuccessorCut.SeatEpochs) (epoch : Nat) :
    epoch_admits ⟨marks.served⟩ epoch ↔ marks.admits epoch = true := by
  rcases marks with ⟨_ | high⟩ <;>
    simp [epoch_admits, RTDB.System.SuccessorCut.SeatEpochs.admits]

theorem link_seat_step (s : RTDB.System.SuccessorCut.Seat) (ev : RTDB.System.SuccessorCut.SeatEvent) :
    seat_step (modelOf s) (eventOf ev) = modelOf (s.step ev) := by
  rcases s with ⟨⟨served⟩, serving, held⟩
  cases ev with
  | occupy epoch =>
    rcases served with _ | high
    · cases serving
      · unfold seat_step modelOf eventOf RTDB.System.SuccessorCut.Seat.step epoch_occupied
          RTDB.System.SuccessorCut.SeatEpochs.occupied epoch_admits RTDB.System.SuccessorCut.SeatEpochs.admits
        dsimp only
        rw [ite_eq_left (by simp), ite_eq_left rfl, ite_eq_left (by simp), ite_eq_left rfl]
      · unfold seat_step modelOf eventOf RTDB.System.SuccessorCut.Seat.step epoch_admits
          RTDB.System.SuccessorCut.SeatEpochs.admits
        dsimp only
        rw [ite_eq_right (by simp), ite_eq_right (by simp)]
    · by_cases h : high < epoch
      · cases serving
        · unfold seat_step modelOf eventOf RTDB.System.SuccessorCut.Seat.step epoch_occupied
            RTDB.System.SuccessorCut.SeatEpochs.occupied epoch_admits RTDB.System.SuccessorCut.SeatEpochs.admits
          dsimp only
          rw [ite_eq_left (by simp [h]), ite_eq_left h, ite_eq_left (by simp [h]), ite_eq_left (by simp [h])]
        · unfold seat_step modelOf eventOf RTDB.System.SuccessorCut.Seat.step epoch_admits
            RTDB.System.SuccessorCut.SeatEpochs.admits
          dsimp only
          rw [ite_eq_right (by simp), ite_eq_right (by simp)]
      · cases serving
        · unfold seat_step modelOf eventOf RTDB.System.SuccessorCut.Seat.step epoch_admits
            RTDB.System.SuccessorCut.SeatEpochs.admits
          dsimp only
          rw [ite_eq_right (by simp [h]), ite_eq_right (by simp [h])]
        · unfold seat_step modelOf eventOf RTDB.System.SuccessorCut.Seat.step epoch_admits
            RTDB.System.SuccessorCut.SeatEpochs.admits
          dsimp only
          rw [ite_eq_right (by simp), ite_eq_right (by simp)]
  | withdraw => rfl
  | take =>
    cases serving
    · rfl
    · unfold seat_step modelOf eventOf RTDB.System.SuccessorCut.Seat.step setContains; dsimp only [id_eq]
      congr 2; funext x; simp
  | reoccupy epoch fits =>
    by_cases taken : held epoch = true
    · cases fits <;> cases serving
      · unfold seat_step modelOf eventOf RTDB.System.SuccessorCut.Seat.step setContains; dsimp only
        rw [ite_eq_left taken, ite_eq_right (fun x => Bool.false_ne_true x.1), ite_eq_left taken, ite_eq_right (by simp)]
        congr 2; funext x; simp [and_comm]
      · unfold seat_step modelOf eventOf RTDB.System.SuccessorCut.Seat.step setContains; dsimp only
        rw [ite_eq_left taken, ite_eq_right (fun x => Bool.false_ne_true x.1), ite_eq_left taken, ite_eq_right (by simp)]
        congr 2; funext x; simp [and_comm]
      · unfold seat_step modelOf eventOf RTDB.System.SuccessorCut.Seat.step setContains; dsimp only
        rw [ite_eq_left taken, ite_eq_left ⟨rfl, trivial⟩, ite_eq_left taken, ite_eq_left (by simp)]
        congr 2; funext x; simp [and_comm]
      · unfold seat_step modelOf eventOf RTDB.System.SuccessorCut.Seat.step setContains; dsimp only
        rw [ite_eq_left taken, ite_eq_right (fun x => x.2), ite_eq_left taken, ite_eq_right (by simp)]
        congr 2; funext x; simp [and_comm]
    · unfold seat_step modelOf eventOf RTDB.System.SuccessorCut.Seat.step setContains; dsimp only
      rw [ite_eq_right taken, ite_eq_right taken]
  | ack through epoch => rfl

/-- The Lean acknowledgement step as the emitted triple. -/
def stepOf (a : RTDB.System.SuccessorCut.AckStep) : Option Nat × Nat × Nat := (a.serving, a.through, a.epoch)

/-- `ack_step` is `SeatEvent.ackStep`: the step `final_acknowledgement` folds is the one the Verus seat trace takes, so
`Final` is stated over one seat machine and one acknowledgement step on both sides. -/
theorem link_ack_step (s : RTDB.System.SuccessorCut.Seat) (ev : RTDB.System.SuccessorCut.SeatEvent) :
    ack_step (modelOf s) (eventOf ev) = stepOf (ev.ackStep s) := by
  rcases s with ⟨⟨served⟩, serving, held⟩
  cases ev <;> simp [ack_step, modelOf, eventOf, stepOf, RTDB.System.SuccessorCut.SeatEvent.ackStep]

def sentOf : RTDB.System.SuccessorCut.FenceSent → FenceSent
  | .notSent => .NotSent
  | .unconfirmed => .Unconfirmed
  | .confirmed => .Confirmed

/-- `move_keeps_writer` is `moveKeepsWriter`, on which `a_fence_that_may_land_leaves_no_writer` rests. -/
theorem link_move_keeps_writer (sent : RTDB.System.SuccessorCut.FenceSent) (held : Bool) :
    move_keeps_writer (sentOf sent) held ↔ RTDB.System.SuccessorCut.moveKeepsWriter sent held = true := by
  cases sent <;> cases held <;> simp [move_keeps_writer, sentOf, RTDB.System.SuccessorCut.moveKeepsWriter]

#print axioms link_move_keeps_writer

/-- The deployed seat step runs `seat_step`: a production seat move (`Compose.ProductionSteps.Moves.seat`, the arm
that realizes the model's `idle`) leaves the seat where `seat_step` takes it. -/
theorem production_seat_step {Value : Type} {backend : RTDB.System.Compose.Backend Value}
    {d e : RTDB.System.Compose.ProductionSteps.Deployed backend} {node : RTDB.System.Compose.NodeId}
    {db : RTDB.System.Compose.DatabaseId} {ev : RTDB.System.SuccessorCut.SeatEvent}
    (moved : RTDB.System.Compose.ProductionSteps.Moves d (.seat node db ev) e) :
    modelOf (e.seats node db) = seat_step (modelOf (d.seats node db)) (eventOf ev) := by
  cases moved with
  | seat _ => simp [link_seat_step]

#print axioms link_admits
#print axioms link_seat_step
#print axioms link_ack_step
#print axioms production_seat_step

theorem link_fence_follows (applied recovered : Nat) (named : Bool) :
    fence_follows applied recovered named ↔ RTDB.System.SuccessorCut.fenceFollows applied recovered named := by
  cases named <;> simp [fence_follows, RTDB.System.SuccessorCut.fenceFollows]

theorem link_fence_sent (confirmed seen : Bool) :
    fence_sent confirmed seen = sentOf (RTDB.System.SuccessorCut.fenceSent confirmed seen) := by
  cases confirmed <;> cases seen <;> simp [fence_sent, sentOf, RTDB.System.SuccessorCut.fenceSent]

#print axioms link_fence_follows
#print axioms link_fence_sent
#print axioms RTDB.System.SuccessorCut.a_move_preserves_the_applied_prefix
#print axioms RTDB.System.SuccessorCut.a_seen_or_confirmed_fence_withdraws

end RTDB.Link.seat_machine
