import RTDB.Link.Generated
import RTDB.Read.ValueColumns

namespace RTDB.Link.column_cell

open RTDB.Read.ValueColumns

theorem link_cell_layout_valid (sameType : Bool) (row rows : Nat) :
    cell_layout_valid sameType row rows ↔ cellInLayout sameType row rows := by
  cases sameType <;> simp [cell_layout_valid, cellInLayout, Nat.succ_le_iff]

theorem link_cell_is_null_value (nullType nullSlot : Bool) :
    cell_is_null_value nullType nullSlot ↔ absentCell nullType nullSlot := by
  cases nullType <;> cases nullSlot <;> simp [cell_is_null_value, absentCell]

theorem link_ordinary_binary (binary extended : Bool) :
    ordinary_binary binary extended ↔ ordinaryBinary binary extended := by
  cases binary <;> cases extended <;> simp [ordinary_binary, ordinaryBinary]

theorem admitted_cell_reads {V W C : Type} (c : Column V W C) (fits : V → Prop)
    (norm : V → W) (reads : Reads c fits norm) (vs : List V) (all : ∀ v ∈ vs, fits v)
    (row : Nat) (admitted : cell_layout_valid true row vs.length) :
    ∃ v, vs[row]? = some v ∧ c.cell (c.build vs) row = some (norm v) := by
  have inside : row < vs.length := ((link_cell_layout_valid _ _ _).mp admitted).2
  have found : vs[row]? = some vs[row] := List.getElem?_eq_getElem inside
  exact ⟨vs[row], found, reads vs all row vs[row] found⟩

#print axioms link_cell_layout_valid
#print axioms link_cell_is_null_value
#print axioms link_ordinary_binary
#print axioms admitted_cell_reads

end RTDB.Link.column_cell
