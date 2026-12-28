import RTDB.Link.Generated
import RTDB.Log.FrameAddress

/-! `frame-evidence/src/frame_header/version_line.rs` `located` and `names_earlier`, which the contracts of `position` and
`earlier_cut` state, are Lean `RTDB.Log.FrameAddress.position` and `earlierCut` at a word-sized position and a signed
offset. -/

namespace RTDB.Link.frame_address

open RTDB.Log

private theorem size : UInt64.size = 18446744073709551616 := rfl

theorem link_located (c : FrameCoordinates) (v : Nat) (word : v < UInt64.size)
    (lo : -(2^63) ≤ c.offset) (hi : c.offset ≤ 2^63 - 1) :
    located v c.offset = (FrameAddress.position c v).map (fun p => (p : Int)) := by
  have bits := size
  cases found : FrameAddress.position c v with
  | some p =>
    obtain ⟨small, _, _, same⟩ := FrameAddress.version_iff.mp (FrameAddress.inverse.mpr found)
    unfold located
    rw [ite_eq_left (by omega)]
    exact congrArg some (by dsimp only; omega)
  | none =>
    unfold located
    by_cases range : 0 ≤ (v : Int) - c.offset ∧ (v : Int) - c.offset ≤ 18446744073709551615
    · have mapped : FrameAddress.version c ((v : Int) - c.offset).toNat = some v :=
        FrameAddress.version_iff.mpr ⟨by omega, ⟨lo, hi⟩, word, by omega⟩
      rw [FrameAddress.inverse, found] at mapped
      cases mapped
    · rw [ite_eq_right (by omega)]
      rfl

/-- The offset stored by a local header recovers its position exactly when the frame has the supplied version. -/
theorem link_local_version (c : FrameCoordinates) (v pos : Nat) (word : v < UInt64.size)
    (lo : -(2^63) ≤ c.offset) (hi : c.offset ≤ 2^63 - 1) :
    located v c.offset = some (pos : Int) ↔ FrameAddress.version c pos = some v := by
  rw [link_located c v word lo hi, FrameAddress.inverse]
  cases FrameAddress.position c v <;> simp

theorem link_names_earlier (c : FrameCoordinates) (publication through frontier : Nat) (word : through < UInt64.size)
    (lo : -(2^63) ≤ c.offset) (hi : c.offset ≤ 2^63 - 1) :
    names_earlier publication through frontier c.offset =
      FrameAddress.earlierCut c publication through frontier := by
  have bits := size
  unfold names_earlier FrameAddress.earlierCut
  by_cases below : through < publication
  · rw [ite_eq_right (by omega), ite_eq_left below]
    cases found : FrameAddress.version c through with
    | some v =>
      obtain ⟨_, _, small, same⟩ := FrameAddress.version_iff.mp found
      rw [ite_eq_left (by omega)]
      simp only [Option.map_some, Option.some.injEq]
      rw [Bool.eq_iff_iff]
      simp only [decide_eq_true_eq, beq_iff_eq]
      omega
    | none =>
      by_cases range : 0 ≤ (through : Int) + c.offset ∧ (through : Int) + c.offset ≤ 18446744073709551615
      · have mapped : FrameAddress.version c through = some ((through : Int) + c.offset).toNat :=
          FrameAddress.version_iff.mpr ⟨word, ⟨lo, hi⟩, by omega, by omega⟩
        rw [found] at mapped
        cases mapped
      · rw [ite_eq_right (by omega)]
        rfl
  · rw [ite_eq_left (by omega), ite_eq_right below]

theorem link_closed_over (point stop allowed : Nat) :
    closed_over point stop allowed ↔ FrameAddress.closedOver point stop allowed := by
  unfold closed_over FrameAddress.closedOver
  omega

theorem link_sealed_cut (sealed sameHeader : Bool) (through cut : Nat) :
    sealed_cut sealed sameHeader through cut ↔ FrameAddress.sealedCut sealed sameHeader through cut := by
  simp [sealed_cut, FrameAddress.sealedCut, and_assoc]

theorem link_birth_page (page start segment base : Nat) :
    birth_page page start segment base ↔ FrameAddress.birthPage page start segment base := by
  rfl

#print axioms link_closed_over
#print axioms link_sealed_cut
#print axioms link_birth_page

theorem link_basis (sameDb dropped : Bool) (cut sealed : Nat) (samePool : Bool) :
    basis sameDb dropped cut sealed samePool ↔ FrameAddress.tailBasis sameDb dropped cut sealed samePool := by
  simp [basis, FrameAddress.tailBasis, and_assoc]

theorem link_full_span (previous last count : Nat) :
    full_span previous last count ↔ FrameAddress.fullSpan previous last count := by
  unfold full_span FrameAddress.fullSpan
  omega

theorem link_complete (through cut : Nat) (selected : Bool) :
    complete through cut selected ↔ FrameAddress.tailComplete through cut selected := by
  rfl

theorem link_continues (linked : Bool) (count asked : Nat) (endsHere : Bool) :
    continues linked count asked endsHere ↔ FrameAddress.completeExport linked count asked endsHere := by
  simp [continues, FrameAddress.completeExport, and_assoc]

theorem link_export_slot (first offset point : Nat) :
    export_slot first offset point ↔ FrameAddress.exportSlot first offset point := by
  unfold export_slot FrameAddress.exportSlot
  omega

#print axioms link_continues
#print axioms link_export_slot
#print axioms link_basis
#print axioms link_full_span
#print axioms link_complete
#print axioms link_located
#print axioms link_local_version
#print axioms link_names_earlier

end RTDB.Link.frame_address
