import RTDB.Link.Generated
import RTDB.Read.PlaceCensus

namespace RTDB.Link.place_census

open RTDB.Read

def choiceOf {T : Type} : Selection T → PlaceCensus.TableChoice T
  | .Unknown => .unknown
  | .Restricted => .restricted
  | .Read table => .read table

theorem link_select_table_spec {T : Type} [Nonempty T] (found : Option (T × Bool)) (whole : Bool) :
    choiceOf (select_table_spec found whole) = PlaceCensus.selectTable found whole := by
  rcases found with _ | ⟨table, dropped⟩
  · rfl
  · cases dropped <;> cases whole <;> rfl

theorem link_retained_pin_spec {P : Type} [Nonempty P] (pin : Option (Int × P)) (floor : Int) :
    retained_pin_spec pin floor = PlaceCensus.retainedPin pin floor := by
  rcases pin with _ | ⟨time, held⟩
  · rfl
  · by_cases live : floor ≤ time <;> simp [retained_pin_spec, PlaceCensus.retainedPin, live]

theorem link_cap_tag_spec (valid : Option Bool) :
    cap_tag_spec valid = PlaceCensus.capTag valid := by
  rcases valid with _ | (_ | _) <;> rfl

#print axioms link_select_table_spec
#print axioms link_retained_pin_spec
#print axioms link_cap_tag_spec

def evidenceOf {H K : Type} : PageEnd H K → PlaceCensus.Evidence H K
  | .MissingLast => .invalid
  | .Held h key => .range h key
  | .Continue key => .continuation key
  | .Complete => .whole

theorem link_page_end_spec {H K : Type} [Nonempty H] [Nonempty K]
    (hold : Option H) (more : Bool) (last : Option K) :
    evidenceOf (page_end_spec hold more last) = PlaceCensus.pageEnd hold more last := by
  cases hold <;> cases more <;> cases last <;> rfl

theorem link_retained_resume (cut context : Bool) :
    retained_resume cut context ↔ PlaceCensus.retained cut context := by
  cases cut <;> cases context <;> simp [retained_resume, PlaceCensus.retained]

theorem link_held_cut (lower current : Nat) :
    held_cut lower current ↔ PlaceCensus.heldCut lower current := by
  simp only [held_cut, PlaceCensus.heldCut]
  exact ⟨fun bound _ later => Nat.le_trans bound later, fun held => held current (Nat.le_refl _)⟩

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
  simp only [names_place, PlaceCensus.namesPlace, PlaceCensus.pageFits]
  constructor
  · rintro ⟨positive, bounded⟩
    exact ⟨positive, fun i hi => Nat.lt_of_lt_of_le hi bounded⟩
  · rintro ⟨positive, fits⟩
    have bound := fits capacity
    exact ⟨positive, by omega⟩

theorem link_is_kept (lower floor : Nat) :
    is_kept lower floor ↔ PlaceCensus.kept lower floor := by
  simp only [is_kept, PlaceCensus.kept]
  exact ⟨fun h _ hv => Nat.le_trans h hv, fun h => h lower (Nat.le_refl _)⟩

#print axioms link_page_end_spec
#print axioms link_page_fits
#print axioms link_names_place
#print axioms link_is_kept
#print axioms link_retained_resume
#print axioms link_held_cut
#print axioms link_held_resume
#print axioms link_range_admitted

theorem link_object_tag (present : Bool) :
    object_tag present = PlaceCensus.dataTag present := by
  cases present <;> rfl

theorem link_stamp_time (time : Int) :
    stamp_time time = PlaceCensus.timeWord time := by
  rfl

#print axioms link_object_tag
#print axioms link_stamp_time

end RTDB.Link.place_census
