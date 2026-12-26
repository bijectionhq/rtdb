import RTDB.Link.Generated
import RTDB.Read.DataAdmission

namespace RTDB.Link.data_call_step

theorem link_revision_set_admits (distinct checked : Nat) :
    revision_set_admits distinct checked ↔ RTDB.Read.DataAdmission.revisions distinct checked := by
  unfold revision_set_admits RTDB.Read.DataAdmission.revisions
  omega

theorem link_recovery_request_spec (database named : Bool) (epoch challenge : Nat) :
    recovery_request_spec database named epoch challenge ↔
      RTDB.Read.DataAdmission.recovery database named epoch challenge := by
  simp [recovery_request_spec, RTDB.Read.DataAdmission.recovery, and_assoc]

theorem link_coverage_selector (declared : Bool) (identity owner bound : Nat) :
    coverage_selector declared identity owner bound ↔
      RTDB.Read.DataAdmission.selector declared identity owner bound := by
  simp [coverage_selector, RTDB.Read.DataAdmission.selector, and_assoc]

theorem link_coverage_resume (sameScope : Bool) (revision : Nat) :
    coverage_resume sameScope revision ↔ RTDB.Read.DataAdmission.resume sameScope revision := by
  simp [coverage_resume, RTDB.Read.DataAdmission.resume]

theorem link_sweep_scope (epoch cursor bound : Nat) :
    sweep_scope epoch cursor bound ↔ RTDB.Read.DataAdmission.sweepScope epoch cursor bound := by
  unfold sweep_scope RTDB.Read.DataAdmission.sweepScope
  omega

#print axioms link_sweep_scope
#print axioms RTDB.Read.DataAdmission.full_sweep_cursor
#print axioms RTDB.Read.DataAdmission.no_writer_admits_an_oversized_sweep_cursor
#print axioms link_revision_set_admits
#print axioms RTDB.Read.DataAdmission.a_malformed_commit_blocks_the_set
#print axioms RTDB.Read.DataAdmission.adding_a_new_build
#print axioms link_recovery_request_spec
#print axioms link_coverage_selector
#print axioms link_coverage_resume
#print axioms RTDB.Read.DataAdmission.recovery_at_later_epoch
#print axioms RTDB.Read.DataAdmission.resumed_after_raise

end RTDB.Link.data_call_step
