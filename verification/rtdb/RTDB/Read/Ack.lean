namespace RTDB.Read.Ack

def mayAcknowledge (atPosition durable applied : Nat) (readback : Bool) : Bool :=
  decide (0 < atPosition ∧ atPosition ≤ durable ∧ atPosition ≤ applied ∧ readback = true)

theorem ack_gate (atPosition durable applied : Nat) (readback : Bool) :
    mayAcknowledge atPosition durable applied readback = true ↔
      0 < atPosition ∧ atPosition ≤ durable ∧ atPosition ≤ applied ∧ readback = true := by
  simp [mayAcknowledge]

/-- SHARD-v1 F1: every coordinate of `mayAcknowledge` is a log position. The aligned stream map's record of a
version is `stream.lsn(v) = v - offset`, with none below the offset. -/
def alignedLsn (offset version : Nat) : Option Nat :=
  if offset ≤ version then some (version - offset) else none

/-- The version form a receipt reads, `may_acknowledge(stream.lsn(v)?, ..)`: a version with no record is refused. -/
def mayAcknowledgeVersion (offset version durable applied : Nat) (readback : Bool) : Bool :=
  match alignedLsn offset version with
  | some atPosition => mayAcknowledge atPosition durable applied readback
  | none => false

/-- With `d = 0` the version form is the existing acknowledgement. -/
theorem acknowledgement_at_offset_zero_is_the_existing_spec (atPosition durable applied : Nat) (readback : Bool) :
    mayAcknowledgeVersion 0 atPosition durable applied readback = mayAcknowledge atPosition durable applied readback := by
  simp [mayAcknowledgeVersion, alignedLsn]

/-- A version below the offset has no record and is refused. -/
theorem a_version_without_a_record_is_refused {offset version : Nat} (below : version < offset)
    (durable applied : Nat) (readback : Bool) :
    mayAcknowledgeVersion offset version durable applied readback = false := by
  have missing : alignedLsn offset version = none := ite_eq_right (Nat.not_le.mpr below)
  simp [mayAcknowledgeVersion, missing]

/-- Under `d > 0` a durable, applied record is acknowledged by its version, while comparing that version with the
durable log position refuses it. -/
theorem mixing_a_version_with_a_log_position_refuses_a_durable_record {lsn offset : Nat}
    (positive : 0 < lsn) (shifted : 0 < offset) :
    mayAcknowledgeVersion offset (lsn + offset) lsn lsn true = true ∧
      mayAcknowledge (lsn + offset) lsn lsn true = false := by
  have found : alignedLsn offset (lsn + offset) = some lsn := by
    unfold alignedLsn
    rw [ite_eq_left (Nat.le_add_left offset lsn), Nat.add_sub_cancel]
  constructor
  · simp only [mayAcknowledgeVersion, found]
    exact (ack_gate lsn lsn lsn true).mpr ⟨positive, Nat.le_refl _, Nat.le_refl _, rfl⟩
  · unfold mayAcknowledge
    exact decide_eq_false fun held => by omega

end RTDB.Read.Ack
