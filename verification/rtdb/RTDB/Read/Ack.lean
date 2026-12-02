namespace RTDB.Read.Ack

def mayAcknowledge (atPosition durable applied : Nat) (readback : Bool) : Bool :=
  decide (0 < atPosition ∧ atPosition ≤ durable ∧ atPosition ≤ applied ∧ readback = true)

theorem ack_gate (atPosition durable applied : Nat) (readback : Bool) :
    mayAcknowledge atPosition durable applied readback = true ↔
      0 < atPosition ∧ atPosition ≤ durable ∧ atPosition ≤ applied ∧ readback = true := by
  simp [mayAcknowledge]

end RTDB.Read.Ack
