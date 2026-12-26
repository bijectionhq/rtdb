import RTDB.Cell.ReceiptRace
import RTDB.Link.Generated

namespace RTDB.Link.receipt_step

open RTDB.Cell.ReceiptRace (Receipt AdmitStep FinishStep admitStep finishStep receiptStep)

/-- The receipt read: none, or one of this request (fingerprint 0) or of another (1), with its recorded outcome if
finished. -/
private def held (present same finished : Bool) (recorded : Int) : Option (Receipt Int) :=
  if present then some ⟨if same then 0 else 1, if finished then some recorded else none⟩ else none

private def admitted : AdmitStep Int → Int × Int
  | .dispatch => (0, 0)
  | .expired => (1, 0)
  | .skewed => (2, 0)
  | .conflict => (3, 0)
  | .replay outcome => (4, outcome)

private def answered : FinishStep Int → Int × Int
  | .recorded outcome => (0, outcome)
  | .replayWinner outcome => (1, outcome)
  | .conflict => (2, 0)
  | .unavailable => (3, 0)

theorem link_admission_code (issuedAt now maxSkew watermark : Int) (present same finished : Bool)
    (recorded : Int) :
    admission_code issuedAt now maxSkew watermark present same finished recorded =
      admitted (admitStep issuedAt now maxSkew watermark 0 (held present same finished recorded)) := by
  by_cases expired : issuedAt ≤ watermark <;> by_cases skewed : now + maxSkew < issuedAt <;>
    cases present <;> cases same <;> cases finished <;>
    simp [admission_code, admitStep, receiptStep, admitted, held, expired, skewed]

theorem link_finish_code (dispatched : Int) (applied present same finished : Bool) (recorded : Int) :
    finish_code dispatched applied present same finished recorded =
      answered (finishStep 0 dispatched applied (held present same finished recorded)) := by
  cases applied <;> cases present <;> cases same <;> cases finished <;>
    simp [finish_code, finishStep, answered, held]

theorem link_attach_recovery_spec (receipt : Option (Bool × Bool)) (claim : Option (Option (Bool × Bool))) :
    attach_recovery_spec receipt claim = RTDB.Cell.ReceiptRace.attachRecovery receipt claim := by
  rcases receipt with _ | ⟨(_ | _), (_ | _)⟩ <;>
    rcases claim with _ | (_ | ⟨(_ | _), (_ | _)⟩) <;>
    simp [attach_recovery_spec, RTDB.Cell.ReceiptRace.attachRecovery]

theorem link_attach_abandoned_spec (selected : Bool) (disposition : Option Bool) :
    attach_abandoned_spec selected disposition ↔ RTDB.Cell.ReceiptRace.attachAbandoned selected disposition := by
  simp [attach_abandoned_spec, RTDB.Cell.ReceiptRace.attachAbandoned]

#print axioms link_attach_recovery_spec
#print axioms link_attach_abandoned_spec

end RTDB.Link.receipt_step
