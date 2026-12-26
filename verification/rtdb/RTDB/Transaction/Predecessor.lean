import Std

namespace RTDB.Transaction.Predecessor

/-- A row that was live at the basis and has expired by the decision. -/
def expired (expiry basis : Int) (through : Option Int) : Prop :=
  basis < expiry ∧ ∀ last, through = some last → expiry ≤ last

theorem splitting_a_window_keeps_every_expiry {basis middle last expiry : Int}
    (ordered : basis ≤ middle) (bounded : middle ≤ last) :
    expired expiry basis (some last) ↔
      expired expiry basis (some middle) ∨ expired expiry middle (some last) := by
  simp [expired]
  omega

theorem adjacent_windows_never_count_twice {basis middle expiry : Int} {last : Option Int}
    (seen : expired expiry basis (some middle)) :
    ¬ expired expiry middle last := by
  intro later
  exact (Int.not_lt_of_ge (seen.2 middle rfl)) later.1

inductive Edit where
  | before
  | told (position : Nat)
  | ahead
  | untold

def locate (atPos : Option Nat) (time : Int) (basis : Nat) (clock : Int) (latest : Nat) : Edit :=
  match atPos with
  | none => if clock ≤ time then .untold else .before
  | some pos => if latest < pos then .ahead else if pos ≤ basis then .before else .told pos

theorem a_later_edit_is_reported_or_refused {pos basis latest : Nat} (time clock : Int)
    (later : basis < pos) :
    locate (some pos) time basis clock latest = .told pos ∨
    locate (some pos) time basis clock latest = .ahead := by
  by_cases future : latest < pos <;> simp [locate, future, Nat.not_le_of_lt later]

theorem an_unplaced_later_edit_cannot_pass {pos basis latest : Nat} {time clock : Int}
    (ordered : basis < pos → clock ≤ time) (later : basis < pos) :
    locate none time basis clock latest = .untold := by
  simp [locate, ordered later]

variable {E : Type}

def withMarker (ledgers : Except E Bool) (marked : Bool) : Except E Bool :=
  if marked then .ok true else ledgers

def unitAnswer (ledgers : Except E Bool) (read : Except E (Option Bool)) : Except E Bool :=
  match ledgers with
  | .ok true => .ok true
  | _ => match read with
    | .error refusal => .error refusal
    | .ok told => withMarker ledgers (told == some true)

theorem a_missing_marker_preserves_refusal (reason : E) :
    withMarker (.error reason) false = .error reason := rfl

theorem a_positive_ledger_needs_no_marker (read : Except E (Option Bool)) :
    unitAnswer (.ok true) read = .ok true := rfl

theorem only_two_negative_answers_open_a_unit (ledgers : Except E Bool) (read : Except E (Option Bool)) :
    unitAnswer ledgers read = .ok false ↔
      ledgers = .ok false ∧ (read = .ok none ∨ read = .ok (some false)) := by
  cases ledgers with
  | ok closed =>
    cases closed <;> cases read with
    | error reason => simp [unitAnswer]
    | ok told =>
      cases told with
      | none => simp [unitAnswer, withMarker]
      | some marked => cases marked <;> simp [unitAnswer, withMarker]
  | error reason =>
    cases read with
    | error refusal => simp [unitAnswer]
    | ok told =>
      cases told with
      | none => simp [unitAnswer, withMarker]
      | some marked => cases marked <;> simp [unitAnswer, withMarker]

end RTDB.Transaction.Predecessor
