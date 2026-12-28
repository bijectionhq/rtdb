import RTDB.Link.Generated
import RTDB.Serve.SimValues

namespace RTDB.Link.sim_values

open RTDB.Serve.SimValues

theorem link_valid_chance (value : Nat) : valid_chance value ↔ admissible value := by
  unfold valid_chance admissible
  omega

theorem link_end_mismatch (common left right : Nat) :
    end_mismatch common left right = endMismatch common left right := by
  unfold end_mismatch endMismatch
  split <;> split <;> first | rfl | omega

theorem link_pin_id_spec (draw : Nat) : pin_id_spec draw = pinId draw := by
  rfl

theorem link_sample_enabled (chance : Nat) : sample_enabled chance ↔ samples chance := by
  rfl

theorem link_injects_spec (chance draw : Nat) :
    injects_spec chance draw ↔ injects chance draw := by
  rfl

theorem link_can_reach (cut running : Bool) :
    can_reach cut running ↔ reachable cut running := by
  cases cut <;> cases running <;> simp [can_reach, reachable]

theorem link_executes_request (connected requestLost : Bool) :
    executes_request connected requestLost ↔ executes connected requestLost := by
  cases connected <;> cases requestLost <;> simp [executes_request, executes]

theorem link_reply_visible (requestLost answerLost : Bool) :
    reply_visible requestLost answerLost ↔ answered requestLost answerLost := by
  cases requestLost <;> cases answerLost <;> simp [reply_visible, answered]

theorem link_caller_answer (delivered ready : Bool) :
    caller_answer delivered ready ↔ callerAnswer delivered ready := by
  cases delivered <;> cases ready <;> simp [caller_answer, callerAnswer]

theorem link_due_spec (now deadline : Nat) :
    due_spec now deadline ↔ due now deadline := by
  rfl

theorem link_wall_range (value : Int) :
    wall_range value = wallRange value := by
  rfl

theorem link_survives_work (running lostPower : Bool) :
    survives_work running lostPower ↔ stillRunning running lostPower := by
  cases running <;> cases lostPower <;> simp [survives_work, stillRunning]

theorem link_live_after_open (running succeeded : Bool) :
    live_after_open running succeeded ↔ liveAfterOpen running succeeded := by
  cases running <;> cases succeeded <;> simp [live_after_open, liveAfterOpen]

theorem link_maintenance_completed (storageOK heldBack : Bool) :
    maintenance_completed storageOK heldBack ↔ maintenanceCompleted storageOK heldBack := by
  cases storageOK <;> cases heldBack <;> simp [maintenance_completed, maintenanceCompleted]

theorem link_wake_through (now target : Nat) :
    wake_through now target = wakeThrough now target := by
  unfold wake_through wakeThrough
  split <;> omega

theorem link_seat_available (next : Nat) :
    seat_available next ↔ allocatable next := by
  unfold seat_available allocatable
  omega

end RTDB.Link.sim_values
