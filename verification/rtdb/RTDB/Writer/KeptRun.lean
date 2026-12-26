import RTDB.Writer.AnchoredReceipts

/-!
Receipt evidence across the speculative writer's retained history.
The position walk and the receipt check can run separately in the writer.
Here each position is paired with its evidence for the same anchored receipt.
The caller supplies a negative hit for a table untouched by a decision.
A write to the whole table has no row evidence and blocks reuse.
-/

namespace RTDB.Writer.KeptRun

def nextPosition (last : Option Nat) (position : Nat) : Option Nat :=
  match last with
  | none => none
  | some prev => if position = prev + 1 then some position else none

def receiptConflict (batchHit : Option Bool) : Bool :=
  decide (batchHit ≠ some false)

def check (last : Option Nat) (row : Nat × Option Bool) : Option Nat :=
  if receiptConflict row.2 then none else nextPosition last row.1

theorem broken (rows : List (Nat × Option Bool)) :
    rows.foldl check none = none := by
  induction rows with
  | nil => rfl
  | cons row rest ih => simp [check, nextPosition, ih]

/-- Every position of a successful walk has negative receipt evidence.
No occurrence of a whole table write or a matching iid can hide in the walk. -/
theorem checked_positions (rows : List (Nat × Option Bool)) (base through : Nat)
    (valid : rows.foldl check (some base) = some through) :
    through = base + rows.length ∧
    (∀ p, base < p → p ≤ through → (p, some false) ∈ rows) ∧
    (∀ row ∈ rows, row.2 = some false) := by
  induction rows generalizing base with
  | nil =>
    have same : base = through := Option.some.inj valid
    subst through
    exact ⟨rfl, fun _ lt le => False.elim (Nat.not_lt_of_ge le lt), by simp⟩
  | cons row rest ih =>
    cases blocked : receiptConflict row.2 with
    | true => simp [check, blocked, broken] at valid
    | false =>
      have clear : row.2 = some false := by simpa [receiptConflict] using blocked
      by_cases follows : row.1 = base + 1
      · have tail : rest.foldl check (some row.1) = some through := by
          simpa [check, blocked, nextPosition, follows] using valid
        obtain ⟨length, covered, safe⟩ := ih row.1 tail
        refine ⟨?_, ?_, ?_⟩
        · rw [List.length_cons]
          omega
        · intro p lower upper
          by_cases first : p = row.1
          · exact List.mem_cons.mpr (.inl (Prod.ext first clear.symm))
          · exact List.mem_cons.mpr (.inr (covered p (by omega) upper))
        · intro entry member
          rcases List.mem_cons.mp member with rfl | later
          · exact clear
          · exact safe entry later
      · simp [check, blocked, nextPosition, follows, broken] at valid

open RTDB.Writer.AnchoredReceipts

/-- An anchored receipt staged anywhere in the interval prevents its earlier miss from being reused. -/
theorem staged_receipt_blocks {B K Iid : Type} [DecidableEq B] [DecidableEq Iid]
    (ids : Ids B K Iid) (anchor : Place B) (key : K) (formed : anchor.WellFormed)
    (rows : List (Nat × Option Bool)) (base through position : Nat)
    (batch : List Iid) (iid : Iid)
    (staged : stagedIid ids (anchoredId ids anchor key) key = some iid)
    (present : iid ∈ batch)
    (observed : (position, some (decide (readIid ids anchor key ∈ batch))) ∈ rows) :
    rows.foldl check (some base) ≠ some through := by
  intro valid
  rw [a_receipt_is_read_where_it_is_written ids anchor key formed] at staged
  have hit : readIid ids anchor key ∈ batch := by
    rw [Option.some.inj staged]
    exact present
  have missed := (checked_positions rows base through valid).2.2 _ observed
  simp [hit] at missed

#print axioms checked_positions
#print axioms staged_receipt_blocks

end RTDB.Writer.KeptRun
