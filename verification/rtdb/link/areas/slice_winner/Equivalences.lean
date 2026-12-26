import RTDB.Link.Generated
import RTDB.Core.Temporal.OrderedRead
import RTDB.Read.VisibleWindow

/-! The version an instant of a row shows. Verus `a_row_shows_its_winners` concludes `wins` of the slices
`Timeline::take` answers. `outranks_iff_later` reads the rank as the order of the model's events. -/

namespace RTDB.Link.slice_winner

open RTDB.Core.Temporal (Outranks Wins)
open RTDB.Read.VisibleWindow (canShift needsProbe shift_gap)

theorem link_start_probe (put : Bool) (lower window : Int) :
    start_probe put lower window ↔ needsProbe put lower window := by
  simp [start_probe, needsProbe, shift_gap]

theorem link_undecided_spec (lower window : Int) (ended : Option Int) :
    undecided_spec lower window ended ↔ canShift lower window ended := by
  rw [shift_gap]
  cases ended <;> simp [undecided_spec]

theorem link_outranks (x y : Int × Nat × Nat) : outranks x y ↔ Outranks x y := Iff.rfl

private theorem indexed (ranks : List (Int × Nat × Nat)) (index : Int) (nonnegative : 0 ≤ index)
    (present : index.toNat < ranks.length) : ranks[index.toNat]? = some (seqIndex ranks index) := by
  rw [seqIndex, ite_eq_left nonnegative, List.getElem?_eq_getElem present]
  rfl

theorem link_wins (ranks : List (Int × Nat × Nat)) (defines : Int → Bool) (index : Int) :
    wins ranks defines index ↔ 0 ≤ index ∧ Wins ranks (fun i => defines (i : Int)) index.toNat := by
  constructor
  · rintro ⟨⟨nonnegative, inside⟩, defined, first⟩
    have present : index.toNat < ranks.length := by omega
    have back : (index.toNat : Int) = index := Int.toNat_of_nonneg nonnegative
    refine ⟨nonnegative, _, indexed ranks index nonnegative present, by simpa only [back] using defined,
      fun j y differs found holds => ?_⟩
    have place : j < ranks.length := (List.getElem?_eq_some_iff.mp found).1
    have held := indexed ranks (j : Int) (by omega) (by simpa using place)
    rw [Int.toNat_natCast] at held
    have same : y = seqIndex ranks (j : Int) := Option.some.inj (found.symm.trans held)
    subst same
    rcases first (j : Int) ⟨⟨⟨by omega, by omega⟩, holds⟩, by omega⟩ with above | ⟨level, before⟩
    · exact .inl ((link_outranks _ _).mp above)
    · exact .inr ⟨fun below => level ((link_outranks _ _).mpr below), by omega⟩
  · rintro ⟨nonnegative, x, found, defined, first⟩
    obtain ⟨present, _⟩ := List.getElem?_eq_some_iff.mp found
    have back : (index.toNat : Int) = index := Int.toNat_of_nonneg nonnegative
    have same : x = seqIndex ranks index :=
      Option.some.inj (found.symm.trans (indexed ranks index nonnegative present))
    subst same
    refine ⟨⟨nonnegative, by omega⟩, by simpa only [back] using defined, ?_⟩
    rintro other ⟨⟨⟨positive, before⟩, holds⟩, differs⟩
    have place : other.toNat < ranks.length := by omega
    have whole : (other.toNat : Int) = other := Int.toNat_of_nonneg positive
    rcases first other.toNat _ (by omega) (indexed ranks other positive place)
      (by simpa only [whole] using holds) with above | ⟨level, later⟩
    · exact .inl ((link_outranks _ _).mpr above)
    · exact .inr ⟨fun below => level ((link_outranks _ _).mp below), by omega⟩

#print axioms link_outranks
#print axioms link_wins
#print axioms link_start_probe
#print axioms link_undecided_spec
#print axioms RTDB.Read.VisibleWindow.probe_keeps_every_shift

end RTDB.Link.slice_winner
