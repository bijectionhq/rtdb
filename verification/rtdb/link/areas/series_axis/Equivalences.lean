import RTDB.Link.Generated
import RTDB.Read.SeriesInstant

namespace RTDB.Link.series_axis

open RTDB.Read.SeriesInstant

theorem link_column_aligned (entries samples : Nat) :
    column_aligned entries samples ↔ Sampling.columnAligned entries samples := by
  simp only [column_aligned, Sampling.columnAligned]
  constructor
  · intro h i
    omega
  · intro h
    have left := h entries
    have right := h samples
    omega

#print axioms link_column_aligned

theorem link_grid_range (lo hi stride : Int) :
    grid_range lo hi stride ↔ Sampling.gridRange lo hi stride := by
  simp only [grid_range, Sampling.gridRange]
  constructor
  · rintro ⟨nonempty, step⟩
    exact ⟨step, lo, Int.le_refl _, nonempty⟩
  · rintro ⟨step, t, left, right⟩
    exact ⟨by omega, step⟩

#print axioms link_grid_range

theorem link_follows (prior : Option Int) (sample : Int) :
    follows prior sample ↔ Sampling.advances prior sample := by
  cases prior <;> simp [follows, Sampling.advances]

theorem link_reading_due (instant sample : Int) :
    reading_due instant sample ↔ Sampling.due instant sample := by
  simp [reading_due, Sampling.due]

#print axioms link_follows
#print axioms link_reading_due

end RTDB.Link.series_axis
