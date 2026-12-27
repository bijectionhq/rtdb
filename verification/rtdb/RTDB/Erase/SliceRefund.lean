import RTDB.Read.EraseRepair

set_option autoImplicit false

/-!
# RTDB.Erase.SliceRefund

An erase gives a bound back what its rows held, each slice once.

A bound charges a row for every slice of valid time it is visible over. At one instant of valid time that is the share of
the newest version covering it, or nothing. An erase of some versions refunds the slices those versions are visible over
before it (`rtdb_typed_engine::judge::settle_erased` over the slices of `Timeline::take`), and leaves each of them covering its
slice without an image. So the ledger keeps exactly what the history still shows
(`an_erase_refunds_exactly_what_it_hides`), whatever erases follow in whatever order
(`a_run_of_erases_refunds_each_charge_once`), and an erase that reaches a version again gives nothing back
(`an_erased_version_is_refunded_once`).

A write refunds the slices it covers, as its judge sees them. A judge that already hides an erased row, while its erase is
not resolved, refunds nothing for it, and the resolution later finds the row covered. The charge then stays for ever
(`a_write_before_the_resolution_keeps_the_charge`). Resolved first, the ledger is exact
(`a_write_after_the_resolution_keeps_the_ledger_exact`). The embedded store resolves first by
`typed-memory/src/memory/erase_turn.rs` (Verus area `erase_turn`), and a hosted member resolves in order.

Verus area `visible_slices` proves the pointwise statement over the shipped `Timeline`, whose slices are disjoint, so
the instants of a slice are refunded by one row. Call-site reading: that both resolutions pass every slice of every
version they erase and of no other, that a version is named by its own coordinate, and that a bound which keeps erased
rows refunds nothing.
-/

namespace RTDB.Erase.SliceRefund

open RTDB.Read.EraseRepair (Edit shown)

variable {V : Type}

/-- A version after an erase of the versions in `erased`: it still covers its slice. -/
def ended (erased : V → Bool) (e : Edit V) : Edit V := { e with left := e.left.map (fun stands => stands && !erased e.image) }

def erase (erased : V → Bool) (history : List (Edit V)) : List (Edit V) := history.map (ended erased)

/-- What the history owes the bound at `t`. -/
def charge (share : V → Int) (history : List (Edit V)) (t : Int) : Int := ((shown history t).map share).getD 0

/-- What the erase gives back at `t`: the share of the version visible there, if the erase names it. -/
def refund (share : V → Int) (erased : V → Bool) (history : List (Edit V)) (t : Int) : Int :=
  match shown history t with
  | some version => if erased version then share version else 0
  | none => 0

theorem shown_erase (erased : V → Bool) (history : List (Edit V)) (t : Int) :
    shown (erase erased history) t = (shown history t).bind (fun version => if erased version then none else some version) := by
  induction history with
  | nil => rfl
  | cons e rest ih =>
    obtain ⟨lo, hi, left, image⟩ := e
    cases left with
    | none => simpa [erase, ended, shown] using ih
    | some stands =>
      by_cases within : (⟨lo, hi⟩ : RTDB.Read.EraseRepair.Slice).Has t
      · cases stands <;> cases named : erased image <;>
          simp [erase, ended, shown, Edit.slice, within, named]
      · have unchanged : shown (List.map (ended erased) rest) t =
            (shown rest t).bind (fun version => if erased version then none else some version) := ih
        simp [erase, ended, shown, Edit.slice, within, unchanged]

/-- The refund is the difference between what the history owed before the erase and what it owes after it. -/
theorem an_erase_refunds_exactly_what_it_hides (share : V → Int) (erased : V → Bool) (history : List (Edit V)) (t : Int) :
    charge share (erase erased history) t = charge share history t - refund share erased history t := by
  unfold charge refund
  rw [shown_erase]
  cases shown history t with
  | none => simp
  | some version => cases named : erased version <;> simp [named]

/-- An erase that names versions an earlier one already took refunds the others alone. -/
theorem an_erased_version_is_refunded_once (share : V → Int) (first second : V → Bool) (history : List (Edit V)) (t : Int) :
    refund share second (erase first history) t = refund share (fun version => second version && !first version) history t := by
  unfold refund
  rw [shown_erase]
  cases shown history t with
  | none => rfl
  | some version => cases taken : first version <;> simp [taken]

def eraseAll : List (V → Bool) → List (Edit V) → List (Edit V)
  | [], history => history
  | erased :: rest, history => eraseAll rest (erase erased history)

/-- What a run of erases gives back in total. -/
def refunds (share : V → Int) (t : Int) : List (V → Bool) → List (Edit V) → Int
  | [], _ => 0
  | erased :: rest, history => refund share erased history t + refunds share t rest (erase erased history)

/-- After any run of erases the bound holds what the history still shows, and no more was given back than was charged. -/
theorem a_run_of_erases_refunds_each_charge_once (share : V → Int) (t : Int) (erases : List (V → Bool)) :
    ∀ history : List (Edit V),
      charge share history t = charge share (eraseAll erases history) t + refunds share t erases history := by
  induction erases with
  | nil => intro history; simp [eraseAll, refunds]
  | cons erased rest ih =>
    intro history
    have later := ih (erase erased history)
    have now := an_erase_refunds_exactly_what_it_hides share erased history t
    simp only [eraseAll, refunds]
    omega

/-! A write beside an erase that is not resolved yet. -/

/-- A write of `put`, judged on `view`: it is charged, and what it covers there is refunded. -/
def written (share : V → Int) (ledger : Int) (put : Edit V) (view : List (Edit V)) (t : Int) : Int :=
  ledger - charge share view t + charge share (put :: view) t

theorem a_write_after_the_resolution_keeps_the_ledger_exact (share : V → Int) (erased : V → Bool) (put : Edit V)
    (history : List (Edit V)) (t : Int) :
    written share (charge share history t - refund share erased history t) put (erase erased history) t =
      charge share (put :: erase erased history) t := by
  have exact_ := an_erase_refunds_exactly_what_it_hides share erased history t
  unfold written
  omega

private def shareOf (version : Nat) : Int := if version = 1 then 5 else 3
private def one : Edit Nat := ⟨0, 10, some true, 1⟩
private def two : Edit Nat := ⟨0, 10, some true, 2⟩
private def named (version : Nat) : Bool := version == 1

/-- Version 1 of share 5 is erased and not resolved, and version 2 of share 3 replaces it. The judge hides version 1 and
refunds nothing for it. The resolution then finds it covered. The bound holds 8 for a row of 3. -/
theorem a_write_before_the_resolution_keeps_the_charge :
    written shareOf (charge shareOf [one] 4) two (erase named [one]) 4 - refund shareOf named [two, one] 4 = 8 ∧
      charge shareOf (two :: erase named [one]) 4 = 3 := by decide

end RTDB.Erase.SliceRefund
