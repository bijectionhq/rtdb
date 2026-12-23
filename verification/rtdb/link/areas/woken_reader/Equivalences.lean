import RTDB.Link.Generated
import RTDB.Read.Visibility

/-! Which commit ends an answer for its reader. `typed/src/judge/woken.rs` `first_end`, the contract of `first_woken` in Verus
area `woken_reader`, is Lean `Visibility.WokenAt` over what the scope of the reader projects from the images. -/

namespace RTDB.Link.woken_reader

open RTDB.Read.Visibility

/-- An image as a labelled winner. The label is what the judge asks of it: whether the reader may see it. -/
def winnerOf : Image → Winner Bool (Nat × Bool)
  | ⟨position, asked, read⟩ => .put read (position, asked)

def shownOf (images : List Image) : List (Nat × Bool) := projectState id (images.map winnerOf)

theorem mem_shown (images : List Image) (seen : Nat × Bool) :
    seen ∈ shownOf images ↔ ∃ image ∈ images, projectWinner id (winnerOf image) = some seen := by
  simp [shownOf, projectState, List.mem_filterMap]

theorem link_ends (image : Image) (since : Nat) :
    ends image since ↔ ∃ seen, projectWinner id (winnerOf image) = some seen ∧ (since < seen.1 ∧ seen.2 = true) := by
  obtain ⟨position, asked, read⟩ := image
  cases read
  · simp [ends, winnerOf, projectWinner, project]
  · constructor
    · intro held
      refine ⟨(position, asked), by simp [winnerOf, projectWinner, project], ?_⟩
      simpa [ends] using held
    · rintro ⟨seen, same, held⟩
      have here : (position, asked) = seen := by simpa [winnerOf, projectWinner, project] using same
      subst here
      simpa [ends] using held

theorem shown_at (image : Image) (seen : Nat × Bool) (same : projectWinner id (winnerOf image) = some seen) :
    image.«at» = seen.1 := by
  obtain ⟨position, asked, read⟩ := image
  cases read
  · simp [winnerOf, projectWinner, project] at same
  · have here : (position, asked) = seen := by simpa [winnerOf, projectWinner, project] using same
    subst here
    rfl

theorem index_at (images : List Image) (n : Nat) (inside : n < images.length) :
    seqIndex images (n : Int) = images[n] := by
  simp [seqIndex, inside]

/-- An index inside the sequence names one of its images. -/
theorem of_index (images : List Image) (i : Int) (low : 0 ≤ i) (high : i < (images.length : Int)) :
    seqIndex images i ∈ images := by
  obtain ⟨n, rfl⟩ := Int.eq_ofNat_of_zero_le low
  have inside : n < images.length := by omega
  rw [index_at images n inside]
  exact List.getElem_mem inside

/-- Each image of the sequence has an index inside. -/
theorem to_index (images : List Image) (image : Image) (there : image ∈ images) :
    ∃ i : Int, (0 ≤ i ∧ i < (images.length : Int)) ∧ seqIndex images i = image := by
  obtain ⟨n, inside, same⟩ := List.getElem_of_mem there
  exact ⟨(n : Int), ⟨by omega, by omega⟩, (index_at images n inside).trans same⟩

theorem link_first_end (images : List Image) (since : Nat) (out : Option Nat) :
    first_end images (images.length : Int) since out ↔ WokenAt (shownOf images) since out := by
  cases out with
  | none =>
    constructor
    · intro quiet seen shown held
      obtain ⟨image, there, same⟩ := (mem_shown images seen).mp shown
      obtain ⟨i, inside, found⟩ := to_index images image there
      have still := quiet i inside
      rw [found] at still
      exact still ((link_ends image since).mpr ⟨seen, same, held⟩)
    · intro quiet i inside over
      obtain ⟨seen, same, held⟩ := (link_ends _ since).mp over
      exact quiet seen ((mem_shown images seen).mpr ⟨_, of_index images i inside.1 inside.2, same⟩) held
  | some first =>
    constructor
    · rintro ⟨⟨i, ⟨⟨inside, over⟩, named⟩⟩, least⟩
      refine ⟨?_, ?_⟩
      · obtain ⟨seen, same, held⟩ := (link_ends _ since).mp over
        refine ⟨seen, (mem_shown images seen).mpr ⟨_, of_index images i inside.1 inside.2, same⟩, held, ?_⟩
        exact (shown_at _ seen same).symm.trans named
      · intro seen shown held
        obtain ⟨image, there, same⟩ := (mem_shown images seen).mp shown
        obtain ⟨j, within, found⟩ := to_index images image there
        have bound := least j ⟨within, by rw [found]; exact (link_ends image since).mpr ⟨seen, same, held⟩⟩
        rw [found, shown_at image seen same] at bound
        exact bound
    · rintro ⟨⟨seen, shown, held, named⟩, least⟩
      refine ⟨?_, ?_⟩
      · obtain ⟨image, there, same⟩ := (mem_shown images seen).mp shown
        obtain ⟨i, inside, found⟩ := to_index images image there
        refine ⟨i, ⟨⟨inside, ?_⟩, ?_⟩⟩
        · rw [found]
          exact (link_ends image since).mpr ⟨seen, same, held⟩
        · rw [found]
          exact (shown_at image seen same).trans named
      · rintro i ⟨inside, over⟩
        obtain ⟨other, same, held⟩ := (link_ends _ since).mp over
        have bound := least other ((mem_shown images other).mpr ⟨_, of_index images i inside.1 inside.2, same⟩) held
        rw [shown_at _ other same]
        exact bound

/-- The contract of `first_woken` reads nothing of a hidden image: another one in its place gives the same end. -/
theorem a_hidden_image_moves_no_end (preceding remaining : List Image) (left right : Nat × Bool) (since : Nat)
    (out : Option Nat) :
    first_end (preceding ++ ⟨left.1, left.2, false⟩ :: remaining)
        ((preceding ++ ⟨left.1, left.2, false⟩ :: remaining).length : Int) since out ↔
      first_end (preceding ++ ⟨right.1, right.2, false⟩ :: remaining)
        ((preceding ++ ⟨right.1, right.2, false⟩ :: remaining).length : Int) since out := by
  rw [link_first_end, link_first_end]
  simpa [shownOf, winnerOf] using
    hidden_image_wakes_nobody id (preceding.map winnerOf) (remaining.map winnerOf) false false left right rfl rfl since out

#print axioms link_ends
#print axioms link_first_end
#print axioms a_hidden_image_moves_no_end

end RTDB.Link.woken_reader
