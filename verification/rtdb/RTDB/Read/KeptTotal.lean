set_option autoImplicit false

/-!
# RTDB.Read.KeptTotal

A total that RTDB keeps is exact, or RTDB says that it cannot give it.

A kept total is a sum of signed entries and of carries. A counted row adds its amount once. When the row ends, its entry is
taken back. If the declaration goes on counting such a row, the same record adds the same amount as a carry, which names no
row. `amount` is one of the numbers that the total sums: 1 for the count of rows, or a column's coefficient.

* `a_kept_total_is_exact`: after any sequence of steps, entries and carries together are the sum over the rows that the
  declaration counts.
* `a_transfer_changes_no_total`: a row that ends and stays counted moves no number.
* `owners_join`: the parts of several owners add up to the sum over all their rows.
* `an_answer_is_exact`: an answer under `Refuse` is that sum. A sum outside the domain is refused.
* `a_clamped_answer_can_be_wrong`: an answer under `Clamp` is an end of the domain where the sum lies outside it, and
  nothing in the answer says so. The promise does not hold for a total that is declared with `Clamp`.

## The premises

| Premise | What supplies it |
| --- | --- |
| `Step.enter`, a row is new | The row version is the identity of the event. |
| `Step.leave`, the choice `stays` | Verus `counts_ended` and `counts_erased`, area `total_rule`, and `ends`, area `kept_ending`. |
| `Step.leave`, the row is counted | The record that ends the row reads it at its ordered predecessor. That the entry taken back is the entry that was added is read in the source (`AdmittedKeptTotal::contribution`). |
| `Step.again` | A repeated ending names the same event (`KeptEvent::id`), which the ledger settles once: tested, not proved. |
| The amount survives the row | A total that reads an erased field is refused at its declaration: Verus `covers_declaration`, area `adapter_submit_judge`. |
| `answer` | `rtdb_index::total::finish` and `observed_sum`, by reading. |

The sums are whole numbers here. Production adds 256-bit numbers, which wrap only beyond any number of 128-bit amounts that
a database can hold. That bound is not proved.

Lean was not run on this file.
-/

namespace RTDB.Read.KeptTotal

variable {I : Type}

/-- The sum of `amount` over some rows. -/
def sum (amount : I → Int) : List I → Int
  | [] => 0
  | row :: rest => amount row + sum amount rest

theorem sum_append (amount : I → Int) : ∀ first second : List I,
    sum amount (first ++ second) = sum amount first + sum amount second
  | [], second => by simp [sum]
  | row :: rest, second => by
    have joined := sum_append amount rest second
    show amount row + sum amount (rest ++ second) = amount row + sum amount rest + sum amount second
    omega

theorem sum_erase [DecidableEq I] (amount : I → Int) {row : I} : ∀ {rows : List I}, row ∈ rows →
    amount row + sum amount (rows.erase row) = sum amount rows
  | [], member => absurd member List.not_mem_nil
  | first :: rest, member => by
    by_cases same : first = row
    · subst same
      rw [List.erase_cons_head]
      rfl
    · have inside : row ∈ rest := by
        rcases List.mem_cons.mp member with here | there
        · exact absurd here.symm same
        · exact there
      have fewer := sum_erase amount inside
      have kept : (first :: rest).erase row = first :: rest.erase row :=
        List.erase_cons_tail (by simpa using same)
      rw [kept]
      show amount row + (amount first + sum amount (rest.erase row)) = amount first + sum amount rest
      omega

/-- What is stored of a total, and what its declaration counts. -/
structure Total (I : Type) where
  /-- The sum of the signed entries. -/
  entries : Int
  /-- The sum of the carries. -/
  carries : Int
  /-- The rows whose entries stand. -/
  standing : List I
  /-- The rows that ended and that the declaration goes on counting. -/
  kept : List I

/-- A total over no row. -/
def empty : Total I := ⟨0, 0, [], []⟩

/-- What one record does to a total. -/
inductive Step [DecidableEq I] (amount : I → Int) : Total I → Total I → Prop
  | enter {t : Total I} (row : I) (new : row ∉ t.standing ∧ row ∉ t.kept) :
      Step amount t { t with entries := t.entries + amount row, standing := row :: t.standing }
  | leave {t : Total I} (row : I) (stays : Bool) (counted : row ∈ t.standing) :
      Step amount t
        { entries := t.entries - amount row
          carries := if stays = true then t.carries + amount row else t.carries
          standing := t.standing.erase row
          kept := if stays = true then row :: t.kept else t.kept }
  | again {t : Total I} (row : I) (settled : row ∉ t.standing) : Step amount t t

inductive Reached [DecidableEq I] (amount : I → Int) : Total I → Prop
  | born : Reached amount empty
  | step {t next : Total I} (before : Reached amount t) (moved : Step amount t next) : Reached amount next

/-- The rows that the declaration counts. -/
def Total.counted (t : Total I) : List I := t.standing ++ t.kept

/-- What a read adds up. -/
def Total.stored (t : Total I) : Int := t.entries + t.carries

theorem parts_are_exact [DecidableEq I] {amount : I → Int} {t : Total I} (reached : Reached amount t) :
    t.entries = sum amount t.standing ∧ t.carries = sum amount t.kept := by
  induction reached with
  | born => exact ⟨rfl, rfl⟩
  | step _ moved ih =>
    cases moved with
    | enter row _ =>
      refine ⟨?_, ih.2⟩
      show _ + amount row = amount row + sum amount _
      rw [ih.1]
      exact Int.add_comm _ _
    | leave row stays counted =>
      have fewer := sum_erase amount counted
      constructor
      · show _ - amount row = sum amount _
        rw [ih.1]
        omega
      · cases stays with
        | false => exact ih.2
        | true =>
          show _ + amount row = amount row + sum amount _
          rw [ih.2]
          exact Int.add_comm _ _
    | again _ _ => exact ih

/-- **A kept total is exact**: what is stored is the sum over the rows that the declaration counts. -/
theorem a_kept_total_is_exact [DecidableEq I] {amount : I → Int} {t : Total I} (reached : Reached amount t) :
    t.stored = sum amount t.counted := by
  obtain ⟨entries, carries⟩ := parts_are_exact reached
  unfold Total.stored Total.counted
  rw [sum_append, entries, carries]

/-- A row that ends and stays counted moves no number. -/
theorem a_transfer_changes_no_total (amount : I → Int) (t : Total I) (row : I) :
    (t.entries - amount row) + (t.carries + amount row) = t.stored := by
  unfold Total.stored
  omega

/-- The parts of several owners add up to the sum over all their rows, in whatever groups they are joined. -/
theorem owners_join [DecidableEq I] {amount : I → Int} : ∀ {parts : List (Total I)}, (∀ t, t ∈ parts → Reached amount t) →
    (parts.map Total.stored).foldr (· + ·) 0 = sum amount (parts.flatMap Total.counted)
  | [], _ => rfl
  | t :: rest, reached => by
    have here := a_kept_total_is_exact (reached t List.mem_cons_self)
    have there := owners_join fun part member => reached part (List.mem_cons_of_mem _ member)
    rw [List.flatMap_cons, sum_append]
    show t.stored + (rest.map Total.stored).foldr (· + ·) 0 = _
    rw [here, there]

/-- What a declaration asks for where a sum lies outside the domain of the answer. -/
inductive Overflow where
  | refuse
  | clamp

/-- The answer for a stored sum: a number, or a refusal. -/
def answer (low high : Int) (policy : Overflow) (stored : Int) : Option Int :=
  if low ≤ stored ∧ stored ≤ high then some stored
  else match policy with
    | .refuse => none
    | .clamp => some (if stored < low then low else high)

/-- **An answer is exact, or there is none.** -/
theorem an_answer_is_exact [DecidableEq I] {amount : I → Int} {t : Total I} (reached : Reached amount t)
    {low high told : Int} (answered : answer low high .refuse t.stored = some told) : told = sum amount t.counted := by
  unfold answer at answered
  by_cases fits : low ≤ t.stored ∧ t.stored ≤ high
  · rw [ite_eq_left fits] at answered
    have same : t.stored = told := Option.some.inj answered
    exact same.symm.trans (a_kept_total_is_exact reached)
  · rw [ite_eq_right fits] at answered
    exact absurd answered (fun h => (nomatch h))

/-- A sum that fits is answered under either policy. -/
theorem a_sum_that_fits_is_answered {low high stored : Int} (policy : Overflow) (fits : low ≤ stored ∧ stored ≤ high) :
    answer low high policy stored = some stored := ite_eq_left fits

/-- **Under `Clamp` an answer can be wrong**, and it looks like any other. -/
theorem a_clamped_answer_can_be_wrong {low high stored : Int} (order : low ≤ high) (above : high < stored) :
    answer low high .clamp stored = some high ∧ high ≠ stored := by
  have outside : ¬ (low ≤ stored ∧ stored ≤ high) := by omega
  have over : ¬ stored < low := by omega
  refine ⟨?_, by omega⟩
  unfold answer
  rw [ite_eq_right outside]
  show some (if stored < low then low else high) = some high
  rw [ite_eq_right over]

end RTDB.Read.KeptTotal
