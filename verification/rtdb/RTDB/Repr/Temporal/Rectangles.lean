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

end RTDB.Repr.Temporal
