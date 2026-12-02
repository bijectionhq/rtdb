import RTDB.Core.Temporal.Span

namespace RTDB.Repr.Temporal

open RTDB.Core.Temporal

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

end RTDB.Repr.Temporal
