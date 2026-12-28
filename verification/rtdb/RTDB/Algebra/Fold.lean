/-!
# A total over a list

The laws of `rust/crates/storage-encoding/src/algebra/fold.rs`, for every total that adds one row after the other (Verus area
`algebra`).
-/

namespace RTDB.Algebra

variable {α β : Type _}

/-- A way to combine two totals, and the total of nothing. -/
structure Combines (unit : β) (op : β → β → β) : Prop where
  left : ∀ a, op unit a = a
  right : ∀ a, op a unit = a
  assoc : ∀ a b c, op (op a b) c = op a (op b c)

/-- Nothing totals the unit, and the first row is added first. -/
structure Folds (total : List α → β) (unit : β) (op : β → β → β) (of : α → β) : Prop where
  nil : total [] = unit
  cons : ∀ row rows, total (row :: rows) = op (of row) (total rows)

/-- The whole totals what its two parts total. -/
theorem parts_join {total : List α → β} {unit : β} {op : β → β → β} {of : α → β}
    (law : Combines unit op) (folds : Folds total unit op of) :
    ∀ left right : List α, total (left ++ right) = op (total left) (total right)
  | [], right => by rw [List.nil_append, folds.nil, law.left]
  | row :: rest, right => by
    rw [List.cons_append, folds.cons, folds.cons, parts_join law folds rest right, law.assoc]

/-- A total that adds its last row last is the same total. Verus states a fold this way. -/
theorem last_row_last {total : List α → β} {unit : β} {op : β → β → β} {of : α → β}
    (law : Combines unit op) (folds : Folds total unit op of) (rows : List α) (row : α) :
    total (rows ++ [row]) = op (total rows) (of row) := by
  rw [parts_join law folds, folds.cons, folds.nil, law.right]

theorem adding_combines : Combines 0 (fun a b : Nat => a + b) :=
  ⟨Nat.zero_add, Nat.add_zero, Nat.add_assoc⟩

theorem joining_combines : Combines [] (fun a b : List β => a ++ b) :=
  ⟨List.nil_append, List.append_nil, List.append_assoc⟩

/-- A leading part never exceeds the whole. -/
theorem a_part_fits {total : List α → Nat} {of : α → Nat} (folds : Folds total 0 (fun a b => a + b) of)
    (rows : List α) (count : Nat) : total (rows.take count) ≤ total rows := by
  have whole := parts_join adding_combines folds (rows.take count) (rows.drop count)
  rw [List.take_append_drop] at whole
  rw [whole]
  exact Nat.le_add_right _ _

end RTDB.Algebra
