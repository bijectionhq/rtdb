import RTDB.Core.History.Time
import RTDB.System.Sim.Oracle

set_option autoImplicit false

namespace RTDB.System.Sim

open RTDB.Core (Incarnation)
open RTDB.Core.History.Time (TimeRefusal TimeReq assign)

structure RecordedTime where
  incarnation : Incarnation
  request : TimeReq
  assigned : Int

private abbrev LastTimes := List (Incarnation × Int)

private def predecessor (times : LastTimes) (batch : RecordedTime) : Option Int :=
  (times.find? (fun (incarnation, _) => incarnation == batch.incarnation)).map Prod.snd

private def record (times : LastTimes) (batch : RecordedTime) : LastTimes :=
  (batch.incarnation, batch.assigned) :: times.filter (fun (incarnation, _) => incarnation != batch.incarnation)

private def assignmentsHold (lead : Incarnation → Option Nat) (times : LastTimes) :
    List RecordedTime → Prop
  | [] => True
  | batch :: rest =>
    assign (lead batch.incarnation) (predecessor times batch) batch.request = .ok batch.assigned ∧
      assignmentsHold lead (record times batch) rest

private def agrees (assigned : Int) : Except TimeRefusal Int → Bool
  | .ok outcome => outcome == assigned
  | .error _ => false

private theorem agrees_iff (assigned : Int) (outcome : Except TimeRefusal Int) :
    agrees assigned outcome = true ↔ outcome = .ok assigned := by
  cases outcome <;> simp [agrees]

private def checkAssignments (lead : Incarnation → Option Nat) (times : LastTimes) :
    List RecordedTime → Bool
  | [] => true
  | batch :: rest =>
    agrees batch.assigned (assign (lead batch.incarnation) (predecessor times batch) batch.request) &&
      checkAssignments lead (record times batch) rest

private theorem assignments_decide (lead : Incarnation → Option Nat)
    (times : LastTimes) (batches : List RecordedTime) :
    checkAssignments lead times batches = true ↔ assignmentsHold lead times batches := by
  induction batches generalizing times with
  | nil => simp [checkAssignments, assignmentsHold]
  | cons batch rest ih =>
    simp only [checkAssignments, assignmentsHold, Bool.and_eq_true, agrees_iff, ih]

def recordedTimes (lead : Incarnation → Option Nat) : Oracle (List RecordedTime) where
  name := .time
  Holds := assignmentsHold lead []
  check := checkAssignments lead []
  decides := assignments_decide lead []
  antecedent := fun batches => !batches.isEmpty

private def incarnation (byte : UInt8) : Incarnation := ⟨Vector.replicate 32 byte⟩

example : (recordedTimes (fun _ => none)).check
    [⟨incarnation 1, .observed 9, 9⟩, ⟨incarnation 2, .observed 3, 3⟩,
     ⟨incarnation 1, .observed 5, 10⟩] = true := by decide

theorem repeated_time_rejected : (recordedTimes (fun _ => none)).check
    [⟨incarnation 1, .observed 9, 9⟩, ⟨incarnation 2, .observed 3, 3⟩,
     ⟨incarnation 1, .observed 5, 9⟩] = false := by decide

end RTDB.System.Sim
