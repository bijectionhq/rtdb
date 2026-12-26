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

theorem link_enters_scoped (crossPool hasOwner : Bool) :
    enters_scoped crossPool hasOwner ↔ RTDB.Read.DataAdmission.ownerScope crossPool hasOwner := by
  cases crossPool <;> simp [enters_scoped, RTDB.Read.DataAdmission.ownerScope]

theorem no_unscoped_forwarding (crossPool : Bool) :
    enters_scoped crossPool false ↔ crossPool = false := by
  rw [link_enters_scoped]
  exact RTDB.Read.DataAdmission.missing_owner_stays_local

theorem link_sweep_scope (epoch cursor bound : Nat) :
    sweep_scope epoch cursor bound ↔ RTDB.Read.DataAdmission.sweepScope epoch cursor bound := by
  unfold sweep_scope RTDB.Read.DataAdmission.sweepScope
  omega

theorem link_is_of_database (valid : Bool) (expected : Option Bool) :
    is_of_database valid expected ↔ RTDB.Read.DataAdmission.surviving valid expected := by
  simp [is_of_database, RTDB.Read.DataAdmission.surviving]

theorem link_spans_undone (marker cap : Option Nat) (database time : Bool) :
    spans_undone marker cap database time ↔ RTDB.Read.DataAdmission.undoSpan marker cap database time := by
  cases marker <;> cases cap <;> simp [spans_undone, RTDB.Read.DataAdmission.undoSpan, and_assoc]

theorem link_within_inheritance (position through : Option Nat) :
    within_inheritance position through ↔ RTDB.Read.DataAdmission.inherited position through := by
  cases position <;> cases through <;> simp [within_inheritance, RTDB.Read.DataAdmission.inherited]

theorem surviving_prefix {marker cap horizon : Option Nat} {database time valid : Bool} {expected : Option Bool}
    (address : is_of_database valid expected) (undo : spans_undone marker cap database time)
    (inside : within_inheritance marker horizon) :
    expected ≠ some false ∧ database = true ∧ time = true ∧ within_inheritance cap horizon := by
  rw [link_is_of_database] at address
  rw [link_spans_undone] at undo
  rw [link_within_inheritance] at inside ⊢
  exact RTDB.Read.DataAdmission.surviving_prefix address undo inside

#print axioms link_is_of_database
#print axioms link_spans_undone
#print axioms link_within_inheritance
#print axioms surviving_prefix
#print axioms link_enters_scoped
#print axioms no_unscoped_forwarding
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
