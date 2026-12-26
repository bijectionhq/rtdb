import RTDB.Link.Generated
import RTDB.Read.SeriesInstant

/-! The start a step of a series walk takes. Verus `the_candidate_is_the_nearest_of_both` concludes `nearest` of the
start production takes. Going back it is the predecessor of the window's last instant, and going forward the horizon of
the instant before its first. -/

namespace RTDB.Link.series_walk

open RTDB.Read.SeriesInstant (nearestIn)

theorem link_trimmed (history edits : Nat) :
    trimmed history edits = RTDB.Read.SeriesInstant.editFloor history edits := by
  by_cases earlier : history < edits
  · simp [trimmed, latest, RTDB.Read.SeriesInstant.editFloor, earlier, Nat.max_eq_right (Nat.le_of_lt earlier)]
  · simp [trimmed, latest, RTDB.Read.SeriesInstant.editFloor, earlier, Nat.max_eq_left (Nat.le_of_not_gt earlier)]

#print axioms link_trimmed
#print axioms RTDB.Read.SeriesInstant.signed_edit_retained

theorem link_asks_ids (place hasPrefix : Bool) :
    asks_ids place hasPrefix ↔ RTDB.Read.SeriesInstant.consultIds place hasPrefix := by
  cases hasPrefix <;> simp [asks_ids, RTDB.Read.SeriesInstant.consultIds]

theorem link_selected_id (place : Bool) (hit : Option Bool) (listed : Bool) :
    selected_id place hit listed ↔ RTDB.Read.SeriesInstant.addressMatches place hit listed := by
  cases hit with
  | none => simp [selected_id, RTDB.Read.SeriesInstant.addressMatches]
  | some value => cases value <;> simp [selected_id, RTDB.Read.SeriesInstant.addressMatches]

theorem link_edit_address (sameTable selected : Bool) :
    edit_address sameTable selected ↔ RTDB.Read.SeriesInstant.sameAddress sameTable selected := by
  simp [edit_address, RTDB.Read.SeriesInstant.sameAddress]

theorem link_check_extent (span agrees : Bool) :
    check_extent span agrees ↔ RTDB.Read.SeriesInstant.checkExtent span agrees := by
  cases span <;> cases agrees <;> simp [check_extent, relevant_span, RTDB.Read.SeriesInstant.checkExtent]

theorem link_disturbs (relevant : Bool) (first last : Int) (masked : Bool) :
    disturbs relevant first last masked ↔ RTDB.Read.SeriesInstant.editDisturbs relevant first last masked := by
  cases masked <;> simp [disturbs, depends_on, RTDB.Read.SeriesInstant.editDisturbs]

#print axioms link_asks_ids
#print axioms link_selected_id
#print axioms link_edit_address
#print axioms link_check_extent
#print axioms link_disturbs
#print axioms RTDB.Read.SeriesInstant.explicit_id_lookup
#print axioms RTDB.Read.SeriesInstant.replay_candidate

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
