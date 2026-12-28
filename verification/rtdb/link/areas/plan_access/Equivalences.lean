import RTDB.Link.Generated
import RTDB.Query.ReadAdmission

namespace RTDB.Link.plan_access

theorem link_cast_arrow (present requested : Bool) :
    cast_arrow present requested ↔ RTDB.Query.ReadAdmission.castArrow present requested := by
  rfl

theorem link_read_list_cells (nullBit : Option Bool) :
    read_list_cells nullBit ↔ RTDB.Query.ReadAdmission.readListCells nullBit := by
  rfl

#print axioms link_cast_arrow
#print axioms link_read_list_cells
#print axioms RTDB.Query.ReadAdmission.absent_binding_never_casts
#print axioms RTDB.Query.ReadAdmission.list_requires_validity

theorem link_reads_ended (d e : Bool) :
    reads_ended d e ↔ RTDB.Query.ReadAdmission.readsEnded d e = true := by
  cases d <;> cases e <;> simp [reads_ended, RTDB.Query.ReadAdmission.readsEnded]

theorem link_standing_claim (cut ended : Bool) :
    standing_claim cut ended ↔ RTDB.Query.ReadAdmission.standingClaim cut ended = true := by
  cases cut <;> cases ended <;> simp [standing_claim, RTDB.Query.ReadAdmission.standingClaim]

theorem link_declared_claim (own table kind name : Bool) (declared claimed : Nat) :
    declared_claim own table kind name declared claimed ↔
      RTDB.Query.ReadAdmission.declaredClaim own table kind name declared claimed = true := by
  simp [declared_claim, RTDB.Query.ReadAdmission.declaredClaim, and_assoc]

theorem link_selection_fits (prior incoming : Nat) :
    selection_fits prior incoming ↔ RTDB.Query.ReadAdmission.selectionFits prior incoming := by
  simp only [selection_fits, RTDB.Query.ReadAdmission.selectionFits, RTDB.Query.ReadAdmission.points_fit_iff]

theorem link_point_list (negated requested : Bool) (prior incoming : Nat) :
    point_list negated requested prior incoming ↔
      RTDB.Query.ReadAdmission.pointList negated requested prior incoming := by
  cases negated <;> cases requested <;>
    simp [point_list, RTDB.Query.ReadAdmission.pointList, RTDB.Query.ReadAdmission.selectionFits,
      RTDB.Query.ReadAdmission.points_fit_iff]

theorem link_expansion_fits (ids places : Nat) :
    expansion_fits ids places ↔ RTDB.Query.ReadAdmission.expansionFits ids places := by
  simp only [expansion_fits, RTDB.Query.ReadAdmission.expansionFits, RTDB.Query.ReadAdmission.points_fit_iff]

theorem link_disjunction_fits (rows : Nat) :
    disjunction_fits rows ↔ RTDB.Query.ReadAdmission.disjunctionFits rows := by
  simp only [disjunction_fits, RTDB.Query.ReadAdmission.disjunctionFits, RTDB.Query.ReadAdmission.points_fit_iff]

#print axioms link_selection_fits
#print axioms link_point_list
#print axioms link_expansion_fits
#print axioms link_disjunction_fits
#print axioms link_declared_claim
#print axioms link_reads_ended
#print axioms link_standing_claim

end RTDB.Link.plan_access
