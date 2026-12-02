import RTDB.Core.Temporal.Laws

namespace RTDB.Core.Temporal

variable {Key Value : Type} [DecidableEq Key] [Ord Key]
variable {events : List (Event Key Value)} {basis : Basis}
variable {meets : Key → Bool} {window : Window}

omit [DecidableEq Key] [Ord Key] in
theorem erasureTouches_iff {event : Event Key Value} :
    erasureTouches basis meets event = true ↔
      event.op.isErase = true ∧ basis.cut < event.time ∧
        event.time ≤ basis.seen ∧ meets event.iid = true := by
  simp [erasureTouches, Bool.and_eq_true, and_assoc]

omit [DecidableEq Key] [Ord Key] in
theorem erased_iff : Erased events basis meets ↔ events.any (erasureTouches basis meets) = true := by
  simp only [Erased, List.any_eq_true, erasureTouches_iff]

theorem justified (refused : answer events basis meets window = .error cause) :
    Erased events basis meets := by
  unfold answer at refused
  split at refused
  next erased => exact erased_iff.mpr erased
  next => contradiction

theorem sound (accepted : answer events basis meets window = .ok result) :
    result = ((rows (events.filter (inCut basis)) basis).filterMap (project window)) := by
  unfold answer at accepted
  split at accepted
  next => contradiction
  next =>
    cases accepted
    rw [rows_cut]

theorem fresh_never_refuses (fresh : basis.seen = basis.cut) :
    answer events basis meets window = .ok ((rows events basis).filterMap (project window)) := by
  have clean : ¬ Erased events basis meets := by
    rintro ⟨event, _, _, after, before, _⟩
    omega
  have noTouch : events.any (erasureTouches basis meets) = false :=
    Bool.eq_false_iff.mpr (clean ∘ erased_iff.mpr)
  simp [answer, noTouch]

theorem deterministic (admitted : basis.cut ≤ basis.seen) :
    answer (events.filter (fun event => event.time ≤ basis.seen)) basis meets window =
      answer events basis meets window := by
  have preserveRows : rows (events.filter (fun event => event.time ≤ basis.seen)) basis =
      rows events basis := by
    have sameCut : (events.filter (fun event => event.time ≤ basis.seen)).filter (inCut basis) =
        events.filter (inCut basis) := by
      rw [List.filter_filter]
      congr
      funext event
      rw [Bool.eq_iff_iff]
      simp only [inCut, Bool.and_eq_true, decide_eq_true_eq]
      omega
    rw [← rows_cut (events.filter _) basis, sameCut, rows_cut]
  have preserveErased :
      (events.filter (fun event => event.time ≤ basis.seen)).any (erasureTouches basis meets) =
        events.any (erasureTouches basis meets) := by
    rw [Bool.eq_iff_iff]
    simp only [← erased_iff, Erased, List.mem_filter, decide_eq_true_eq]
    constructor
    · rintro ⟨event, ⟨member, _⟩, evidence⟩
      exact ⟨event, member, evidence⟩
    · rintro ⟨event, member, evidence⟩
      exact ⟨event, ⟨member, evidence.2.2.1⟩, evidence⟩
  simp only [answer, preserveRows, preserveErased]

theorem withheld_never_substitutes (payload : Value) (readable : Bool) :
    (if readable then .ok payload else .error Refusal.erasedUnderView) =
      Except.ok observed → observed = payload := by
  by_cases h : readable <;> simp [h, eq_comm]

end RTDB.Core.Temporal
