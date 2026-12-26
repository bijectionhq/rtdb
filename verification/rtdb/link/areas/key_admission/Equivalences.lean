import RTDB.Link.Generated
import RTDB.Core.KeyHorizon

/-! `tx/src/ledger/key_admission.rs` `admission`, the contract of `judge_key`, is Lean `RTDB.Core.KeyHorizon.admission`, which
`admission_is_the_check` equates with `Retained.checkWindow` of the ordering turn. -/

namespace RTDB.Link.key_admission

open RTDB.Core RTDB.Core.Resolve.Retained

def stampOf (bound : Option Int) : Option Timestamp := bound.map Timestamp.mk

def answerOf : RetryWindow → WindowCheck
  | .Open => .valid
  | .Expired _ => .expired
  | .TooLong _ => .tooLong

theorem from_lower (h lower : Int) (cap : Nat) :
    answerOf (if h ≤ lower then .Expired ⟨h⟩ else if lower + (cap : Int) < h then .TooLong ⟨h⟩ else .Open) =
      (if h ≤ lower then WindowCheck.expired else if Int.ofNat cap < h - lower then .tooLong else .valid) := by
  by_cases past : h ≤ lower
  · rw [ite_eq_left past, ite_eq_left past]
    rfl
  · rw [ite_eq_right past, ite_eq_right past]
    by_cases far : lower + (cap : Int) < h
    · rw [ite_eq_left far, ite_eq_left (by simp only [Int.ofNat_eq_natCast]; omega)]
      rfl
    · rw [ite_eq_right far, ite_eq_right (by simp only [Int.ofNat_eq_natCast]; omega)]
      rfl

theorem link_admission (horizon : Option Int) (sample : Int) (folded : Option Int) (longest history : Nat) :
    answerOf (admission (stampOf horizon) ⟨sample⟩ (stampOf folded) longest history) =
      KeyHorizon.admission horizon sample folded longest history := by
  have cap : (if history < longest then history else longest) = min longest history := by
    split <;> omega
  cases horizon with
  | none => rfl
  | some h =>
    cases folded with
    | none =>
      have lower : max sample ((none : Option Int).getD sample) = sample := by simp
      simp only [admission, window, stampOf, Option.map_some, Option.map_none, KeyHorizon.admission, KeyHorizon.judged, cap, lower]
      exact from_lower h sample (min longest history)
    | some w =>
      have lower : (if sample < w then w else sample) = max sample w := by
        split <;> omega
      simp only [admission, window, stampOf, Option.map_some, Option.getD_some, KeyHorizon.admission, KeyHorizon.judged, cap,
        lower]
      exact from_lower h (max sample w) (min longest history)

theorem link_local_lower (stamp : Int) (folded incoming : Option Int) :
    local_lower stamp folded incoming = KeyHorizon.localLower stamp folded incoming := by
  cases incoming with
  | none => cases folded <;> rfl
  | some sample =>
    cases folded with
    | none => simp [local_lower, KeyHorizon.localLower]
    | some known =>
      simp only [local_lower, KeyHorizon.localLower, Option.getD_some]
      split <;> omega

#print axioms link_local_lower
#print axioms link_admission

end RTDB.Link.key_admission
