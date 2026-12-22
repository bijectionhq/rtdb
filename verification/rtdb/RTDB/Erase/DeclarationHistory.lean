import Std

/-!
# A replaced census declaration leaves as the read floor passes the edit that replaced it

A database keeps its census declarations with the log position of the edit that brought each one. A read at a cut takes the
one in force there. A declaration can name the key of an erased row, so the erase waits until no kept root holds it.
`CensusHostRegister::forget_below` drops each declaration whose successor is older than the floor. The head does so whenever
its floor rises, and every root it cuts does so again.

`oldest` is the first kept declaration and `later` the edits after it, by position. `clock` gives the system time at a
position and never falls. Two positions can have the same time.

* `a_readable_cut_keeps_its_declaration`: every cut at or above the floor reads the same declaration as before.
* `one_edit_is_enough`: once the floor passed every edit, only the newest declaration is left. So the operator edits the
  register once.
* `what_stays_can_be_read`: a declaration that is kept beside a newer one was replaced at or above the floor.
* `an_edit_at_the_floor_is_needed`: dropping at an equal time as well would change what a readable cut reads.
-/

namespace RTDB.Erase.DeclarationHistory

variable {Declaration : Type}

/-- The declaration a cut at position `cut` reads. -/
def inForce : Declaration → List (Nat × Declaration) → Nat → Declaration
  | oldest, [], _ => oldest
  | oldest, (at_, next) :: rest, cut => if at_ ≤ cut then inForce next rest cut else oldest

/-- What is left once each declaration whose successor is older than `floor` is dropped. -/
def forget (clock : Nat → Nat) (floor : Nat) : Declaration → List (Nat × Declaration) → Declaration × List (Nat × Declaration)
  | oldest, [] => (oldest, [])
  | oldest, (at_, next) :: rest =>
    if clock at_ < floor then forget clock floor next rest else (oldest, (at_, next) :: rest)

theorem a_readable_cut_keeps_its_declaration {clock : Nat → Nat} (rises : ∀ a b, a ≤ b → clock a ≤ clock b)
    {floor cut : Nat} (readable : floor ≤ clock cut) (oldest : Declaration) (later : List (Nat × Declaration)) :
    inForce (forget clock floor oldest later).1 (forget clock floor oldest later).2 cut = inForce oldest later cut := by
  induction later generalizing oldest with
  | nil => rfl
  | cons edit rest ih =>
    obtain ⟨at_, next⟩ := edit
    by_cases passed : clock at_ < floor
    · have reached : at_ ≤ cut := by
        rcases Nat.lt_or_ge cut at_ with below | reached
        · have := rises cut at_ (Nat.le_of_lt below)
          omega
        · exact reached
      simp only [forget, passed, ite_true, inForce, reached]
      exact ih next
    · simp only [forget, passed, ite_false]

theorem one_edit_is_enough {clock : Nat → Nat} {floor : Nat} (oldest : Declaration) (later : List (Nat × Declaration))
    (passed : ∀ edit ∈ later, clock edit.1 < floor) : (forget clock floor oldest later).2 = [] := by
  induction later generalizing oldest with
  | nil => rfl
  | cons edit rest ih =>
    obtain ⟨at_, next⟩ := edit
    have first : clock at_ < floor := passed (at_, next) (List.mem_cons.mpr (Or.inl rfl))
    simp only [forget, first, ite_true]
    exact ih next (fun other listed => passed other (List.mem_cons.mpr (Or.inr listed)))

theorem what_stays_can_be_read {clock : Nat → Nat} {floor : Nat} (oldest : Declaration) (later : List (Nat × Declaration))
    {edit : Nat × Declaration} {rest : List (Nat × Declaration)}
    (left : (forget clock floor oldest later).2 = edit :: rest) : floor ≤ clock edit.1 := by
  induction later generalizing oldest with
  | nil => simp [forget] at left
  | cons first others ih =>
    obtain ⟨at_, next⟩ := first
    by_cases passed : clock at_ < floor
    · simp only [forget, passed, ite_true] at left
      exact ih next left
    · simp only [forget, passed, ite_false] at left
      injection left with same _
      rw [← same]
      exact Nat.le_of_not_lt passed

/-- `0` is the replaced declaration and `1` the newest. The commit at position 1 and the edit at position 2 have one time. A cut at 1 is readable at that floor and reads the
replaced declaration, which a drop at equal times would take. -/
theorem an_edit_at_the_floor_is_needed :
    5 ≤ (fun _ : Nat => 5) 1 ∧ inForce 0 [(2, 1)] 1 = 0
      ∧ (forget (fun _ => 5) 5 0 [(2, 1)]) = (0, [(2, 1)])
      ∧ (forget (fun _ => 5) (5 + 1) 0 [(2, 1)]) = (1, []) := by
  decide

end RTDB.Erase.DeclarationHistory
