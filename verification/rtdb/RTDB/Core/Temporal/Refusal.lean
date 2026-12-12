import RTDB.Core.Temporal.Laws

namespace RTDB.Core.Temporal

variable {Key Value : Type} [DecidableEq Key] [Ord Key]
variable {events : List (Event Key Value)} {basis : Basis}
variable {meets : Key → Bool} {window : Window}

theorem answer_ne_error (cause : Refusal) : answer events basis meets window ≠ .error cause := by
  simp [answer]

theorem sound (accepted : answer events basis meets window = .ok result) :
    result = capturedAnswer events basis window := by
  simpa [answer] using accepted.symm

omit [DecidableEq Key] [Ord Key] in
theorem at_admission_is_in_cut_when_fresh (fresh : basis.seen = basis.cut)
    (event : Event Key Value) : atAdmission basis event = inCut basis event := by
  unfold atAdmission
  rw [fresh]
  change (inCut basis event && (event.op.isErase || inCut basis event)) = inCut basis event
  cases inCut basis event <;> simp

theorem fresh_never_refuses (fresh : basis.seen = basis.cut) :
    answer events basis meets window = .ok ((rows events basis).filterMap (project window)) := by
  have samePredicate : atAdmission basis = (inCut basis : Event Key Value → Bool) :=
    funext (at_admission_is_in_cut_when_fresh fresh)
  simp only [answer, capturedAnswer, admittedRows, liveAdmitted, samePredicate, rows, liveEvents]

theorem deterministic :
    answer (events.filter (fun event => event.time ≤ basis.seen)) basis meets window =
      answer events basis meets window := by
  have samePrefix : (events.filter (fun event => event.time ≤ basis.seen)).filter (atAdmission basis) =
      events.filter (atAdmission basis) := by
    rw [List.filter_filter]
    congr 1
    funext event
    by_cases observed : event.time ≤ basis.seen <;> simp [atAdmission, observed]
  simp [answer, capturedAnswer, admittedRows, liveAdmitted, samePrefix]

theorem withheld_never_substitutes (payload : Value) (readable : Bool) :
    (if readable then .ok payload else .error Refusal.erasedSinceBasis) =
      Except.ok observed → observed = payload := by
  by_cases h : readable <;> simp [h, eq_comm]

end RTDB.Core.Temporal
