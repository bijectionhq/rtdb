import RTDB.Core.Temporal.Span

namespace RTDB.Core.Temporal

open RTDB.Core (tMax)

abbrev Ceiling := Int → Int

def initial : Ceiling := fun _ => tMax

def overwrite (ceiling : Ceiling) (span : Span) (time : Int) : Ceiling :=
  fun point => if span.mem point then time else ceiling point

theorem overwrite_spec :
    overwrite ceiling span time point = (if span.mem point then time else ceiling point) :=
  rfl

theorem overwrite_disjoint {span : Span} {point : Int} (outside : ¬ span.mem point) :
    overwrite ceiling span time point = ceiling point := by
  simp [overwrite, outside]

theorem overwrite_same_time_adjacent {lo pivot hi time : Int} (ordered : lo ≤ pivot ∧ pivot ≤ hi)
    (ceiling : Ceiling) :
    overwrite (overwrite ceiling ⟨lo, pivot⟩ time) ⟨pivot, hi⟩ time =
      overwrite ceiling ⟨lo, hi⟩ time := by
  funext t
  simp only [overwrite, Span.adjacent lo pivot hi t ordered]
  by_cases left : (Span.mk lo pivot).mem t <;> by_cases right : (Span.mk pivot hi).mem t <;>
    simp [left, right]

theorem clip_exact {cell window : Span} {point : Int} :
    (cell.inter window).mem point ↔ cell.mem point ∧ window.mem point :=
  Span.mem_inter

theorem initial_sound {t : Int} (addressable : RTDB.Core.Addressable t) :
    t < initial t := addressable.2

theorem overwrite_sound (ceiling : Ceiling) (left right : Span) (first last p : Int) :
    overwrite (overwrite ceiling left first) right last p =
      if right.mem p then last else if left.mem p then first else ceiling p := by
  simp only [overwrite_spec]

end RTDB.Core.Temporal
