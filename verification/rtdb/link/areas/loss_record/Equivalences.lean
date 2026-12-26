import RTDB.Link.Generated
import RTDB.Reclaim.LossRecord

namespace RTDB.Link.loss_record

open RTDB.Reclaim

theorem link_same_loss_name_spec (expected recorded : Nat × Nat × Nat) :
    same_loss_name_spec expected recorded ↔ LossRecord.sameName expected recorded := by
  rcases expected with ⟨d, s, p⟩
  rcases recorded with ⟨d', s', p'⟩
  simp [same_loss_name_spec, LossRecord.sameName, eq_comm]

theorem link_corroborates_spec (sealed nothingAbove : Bool) (stored : Nat) (requested : Option Nat) :
    corroborates_spec sealed nothingAbove stored requested ↔
      LossRecord.corroborates sealed nothingAbove stored requested := by
  cases sealed <;> cases nothingAbove <;> cases requested <;>
    simp [corroborates_spec, LossRecord.corroborates]

theorem link_publishable_spec (bound fresh : Nat × Int) :
    publishable_spec bound fresh ↔ LossRecord.Ready bound fresh := by
  simp [publishable_spec, LossRecord.Ready]

#print axioms link_publishable_spec
#print axioms LossRecord.publication_covers_both_lease_reads
#print axioms link_same_loss_name_spec
#print axioms link_corroborates_spec
#print axioms LossRecord.opening_agrees
#print axioms LossRecord.a_missing_seal_refuses
#print axioms LossRecord.an_opening_implies_a_read

end RTDB.Link.loss_record
