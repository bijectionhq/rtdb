import RTDB.Link.Generated
import RTDB.Read.SeriesInstant

/-! The start a step of a series walk takes. Verus `the_candidate_is_the_nearest_of_both` concludes `nearest` of the
start production takes. Going back it is the predecessor of the window's last instant, and going forward the horizon of
the instant before its first. -/

namespace RTDB.Link.series_walk

open RTDB.Read.SeriesInstant (nearestIn)

theorem link_nearest (present : Int → Bool) (window : Option (Int × Int)) (reverse : Bool) (found : Option Int) :
    nearest present window reverse found ↔ nearestIn (fun start => present start = true) window reverse found := by
  cases window with
  | none =>
      cases found <;> cases reverse
      · exact ⟨fun _ => trivial, fun _ _ _ inside => inside⟩
      · exact ⟨fun _ => trivial, fun _ _ _ inside => inside⟩
      · exact ⟨fun step => step.1.1, fun step => False.elim step⟩
      · exact ⟨fun step => step.1.1, fun step => False.elim step⟩
  | some bounds =>
      rcases bounds with ⟨lo, hi⟩
      cases found with
      | none =>
          cases reverse
          · exact ⟨fun step => step, fun step => step⟩
          · exact ⟨fun step => step, fun step => step⟩
      | some start =>
          cases reverse with
          | true =>
              constructor
              · rintro ⟨⟨⟨low, high⟩, here⟩, first⟩
                refine ⟨⟨low, here⟩, high, ?_⟩
                rintro other ⟨above, held⟩ below
                by_cases same : other = start
                · omega
                · have ahead := first other ⟨⟨held, above, below⟩, same⟩
                  simp [leads] at ahead
                  omega
              · rintro ⟨⟨low, here⟩, high, first⟩
                refine ⟨⟨⟨low, high⟩, here⟩, ?_⟩
                rintro other ⟨⟨held, above, below⟩, differs⟩
                have behind := first other ⟨above, held⟩ below
                simp [leads]
                omega
          | false =>
              constructor
              · rintro ⟨⟨⟨low, high⟩, here⟩, first⟩
                change lo ≤ start at low
                refine ⟨⟨high, here⟩, (show lo - 1 < start by omega), ?_⟩
                rintro other ⟨below, held⟩ above
                by_cases same : other = start
                · omega
                · have ahead := first other ⟨⟨held, (show lo ≤ other by omega), below⟩, same⟩
                  simp [leads] at ahead
                  omega
              · rintro ⟨⟨high, here⟩, low, first⟩
                refine ⟨⟨⟨(show lo ≤ start by omega), high⟩, here⟩, ?_⟩
                rintro other ⟨⟨held, above, below⟩, differs⟩
                change lo ≤ other at above
                have behind := first other ⟨below, held⟩ (show lo - 1 < other by omega)
                simp [leads]
                omega

#print axioms link_nearest

end RTDB.Link.series_walk
