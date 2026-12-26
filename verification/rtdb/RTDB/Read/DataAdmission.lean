import Std

namespace RTDB.Read.DataAdmission

/-- Only the leading full commits have been checked, after deduplication. -/
def revisions (distinct checked : Nat) : Prop :=
  1 ≤ distinct ∧ distinct ≤ 8 ∧ checked = distinct

theorem a_malformed_commit_blocks_the_set {distinct checked : Nat} (short : checked < distinct) :
    ¬ revisions distinct checked := by
  unfold revisions
  omega

theorem adding_a_new_build {distinct checked : Nat} (accepted : revisions distinct checked) :
    revisions (distinct + 1) (checked + 1) ↔ distinct < 8 := by
  unfold revisions at *
  omega

/-- Recovery addresses a nonzero database by name and a particular writer. -/
def recovery (database named : Bool) (epoch challenge : Nat) : Prop :=
  database = true ∧ named = true ∧ 0 < epoch ∧ challenge = 32

theorem recovery_at_later_epoch {database named : Bool} {epoch challenge later width : Nat}
    (first : recovery database named epoch challenge) (advances : epoch ≤ later) :
    recovery database named later width ↔ width = challenge := by
  obtain ⟨db, name, positive, rfl⟩ := first
  exact ⟨fun h => h.2.2.2, fun size => ⟨db, name, Nat.lt_of_lt_of_le positive advances, size⟩⟩

def selector (declared : Bool) (identity owner bound : Nat) : Prop :=
  declared = true ∧ identity = 32 ∧ owner ≤ bound

def resume (sameScope : Bool) (revision : Nat) : Prop :=
  sameScope = true ∧ revision = 32

/-- Permitting a longer diagnostic label can never authorize a different cursor. -/
theorem resumed_after_raise {declared sameScope : Bool} {identity owner bound higher revision : Nat}
    (first : selector declared identity owner bound) (raise : bound ≤ higher) :
    selector declared identity owner higher ∧ resume sameScope revision ↔
      sameScope = true ∧ revision = identity := by
  obtain ⟨index, rfl, fits⟩ := first
  exact ⟨fun h => h.2, fun valid => ⟨⟨index, rfl, Nat.le_trans fits raise⟩, valid⟩⟩

/-- The deciding writer must exist even when the owner sends no continuation. -/
def sweepScope (epoch cursor bound : Nat) : Prop :=
  0 < epoch ∧ cursor ≤ bound

theorem full_sweep_cursor {epoch bound : Nat} :
    sweepScope epoch bound bound ↔ 0 < epoch := by
  simp [sweepScope]

theorem no_writer_admits_an_oversized_sweep_cursor {epoch cursor bound : Nat}
    (over : bound < cursor) : ¬ sweepScope epoch cursor bound := by
  unfold sweepScope
  omega

end RTDB.Read.DataAdmission
