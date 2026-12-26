import RTDB.Link.Generated
import RTDB.Read.PlaceCensus

namespace RTDB.Link.place_census

open RTDB.Read

theorem link_retained_resume (cut context : Bool) :
    retained_resume cut context ↔ PlaceCensus.retained cut context := by
  cases cut <;> cases context <;> simp [retained_resume, PlaceCensus.retained]

theorem link_held_resume (database : Bool) (previous current : Nat) (context : Bool) :
    held_resume database previous current context ↔ PlaceCensus.held database previous current context := by
  cases database <;> cases context <;> simp [held_resume, PlaceCensus.held]

theorem link_range_admitted (enrollment : Bool) (lower witness upper : Nat) (table : Bool) :
    range_admitted enrollment lower witness upper table ↔
      PlaceCensus.admissible enrollment lower witness upper table := by
  cases enrollment <;> cases table <;> simp [range_admitted, PlaceCensus.admissible, and_assoc]

theorem link_page_fits (requested capacity : Nat) :
    page_fits requested capacity ↔ PlaceCensus.pageFits requested capacity := by
  simp only [page_fits, PlaceCensus.pageFits]
  constructor
  · intro h i hi
    omega
  · intro h
    have bound := h capacity
    omega

theorem link_names_place (length capacity : Nat) :
    names_place length capacity ↔ PlaceCensus.namesPlace length capacity := by
  rw [PlaceCensus.namesPlace, ← link_page_fits]
  simp only [names_place, page_fits]
  omega

theorem link_is_kept (lower floor : Nat) :
    is_kept lower floor ↔ PlaceCensus.kept lower floor := by
  simp only [is_kept, PlaceCensus.kept]
  exact ⟨fun h _ hv => Nat.le_trans h hv, fun h => h lower (Nat.le_refl _)⟩

#print axioms link_page_fits
#print axioms link_names_place
#print axioms link_is_kept
#print axioms link_retained_resume
#print axioms link_held_resume
#print axioms link_range_admitted

end RTDB.Link.place_census
