import RTDB.Core.Temporal.Span

namespace RTDB.Repr.Temporal

open RTDB.Core RTDB.Core.Temporal

def meets (window : Window) (row : Row Key Value) : Bool :=
  (row.valid.inter window.valid).nonempty && (row.system.inter window.system).nonempty

theorem projection_meets (window : Window) (row : Row Key Value) :
    (project window row).isSome = meets window row := by
  cases valid : (row.valid.inter window.valid).nonempty <;>
    cases system : (row.system.inter window.system).nonempty <;>
    simp [project, meets, valid, system]

private theorem nonempty_iff_contains (span : RTDB.Core.Span) :
    span.nonempty = true ↔ ∃ point, span.mem point := by
  simp only [RTDB.Core.Span.nonempty, decide_eq_true_eq]
  constructor
  · intro proper
    exact ⟨span.lo, Int.le_refl _, proper⟩
  · rintro ⟨_, begins, ends⟩
    exact Int.lt_of_le_of_lt begins ends

theorem projection_contains_common_point (window : Window) (row : Row Key Value) :
    (project window row).isSome = true ↔
      ∃ valid system, row.valid.mem valid ∧ window.valid.mem valid ∧
        row.system.mem system ∧ window.system.mem system := by
  rw [projection_meets]
  simp only [meets, Bool.and_eq_true, nonempty_iff_contains, RTDB.Core.Span.mem_inter]
  constructor
  · rintro ⟨⟨valid, validIn⟩, ⟨system, systemIn⟩⟩
    exact ⟨valid, system, validIn.1, validIn.2, systemIn.1, systemIn.2⟩
  · rintro ⟨valid, system, rowValid, windowValid, rowSystem, windowSystem⟩
    exact ⟨⟨valid, rowValid, windowValid⟩, ⟨system, rowSystem, windowSystem⟩⟩

def merge (leftValid leftSystem rightValid rightSystem : Span) : Option (Span × Span) :=
  if leftValid.hi = rightValid.lo ∧ leftSystem = rightSystem then
    some (⟨leftValid.lo, rightValid.hi⟩, leftSystem)
  else none

theorem merge_admits (leftValid leftSystem rightValid rightSystem : Span) :
    (merge leftValid leftSystem rightValid rightSystem).isSome = true ↔
      leftValid.hi = rightValid.lo ∧ leftSystem = rightSystem := by
  by_cases compatible : leftValid.hi = rightValid.lo ∧ leftSystem = rightSystem <;>
    simp [merge, compatible]

theorem merge_preserves_points (leftValid leftSystem rightValid rightSystem : Span)
    (joined : Span × Span) (valid system : Int)
    (leftOrdered : leftValid.lo ≤ leftValid.hi) (rightOrdered : rightValid.lo ≤ rightValid.hi)
    (merged : merge leftValid leftSystem rightValid rightSystem = some joined) :
    joined.1.mem valid ∧ joined.2.mem system ↔
      (leftValid.mem valid ∧ leftSystem.mem system) ∨ (rightValid.mem valid ∧ rightSystem.mem system) := by
  unfold merge at merged
  split at merged
  next compatible =>
    obtain ⟨adjacent, sameSystem⟩ := compatible
    rw [Option.some.injEq] at merged
    cases merged
    have joinedValid : (Span.mk leftValid.lo rightValid.hi).mem valid ↔
        leftValid.mem valid ∨ rightValid.mem valid := by
      simpa only [Span.mem, adjacent] using
        Span.adjacent leftValid.lo leftValid.hi rightValid.hi valid
          ⟨leftOrdered, by simpa only [adjacent] using rightOrdered⟩
    rw [joinedValid, ← sameSystem]
    constructor
    · rintro ⟨present | present, systemPresent⟩
      · exact Or.inl ⟨present, systemPresent⟩
      · exact Or.inr ⟨present, systemPresent⟩
    · rintro (⟨present, systemPresent⟩ | ⟨present, systemPresent⟩)
      · exact ⟨Or.inl present, systemPresent⟩
      · exact ⟨Or.inr present, systemPresent⟩
  next _ => cases merged

def shadows (system : Span) (eventTime : Int) (erase : Bool) : Prop :=
  system.lo < eventTime ∧ (erase = true ∨ eventTime < system.hi)

theorem erase_shadows_iff (system : Span) (eventTime : Int) :
    shadows system eventTime true ↔ system.lo < eventTime := by
  simp [shadows]

theorem ordinary_shadows_iff (system : Span) (eventTime : Int) :
    shadows system eventTime false ↔ system.lo < eventTime ∧ eventTime < system.hi := by
  simp [shadows]

end RTDB.Repr.Temporal
