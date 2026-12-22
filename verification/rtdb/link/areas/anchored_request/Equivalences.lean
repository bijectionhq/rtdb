import RTDB.Link.Generated
import RTDB.Writer.AnchoredReceipts

/-! `tx/src/family/request/placed.rs` `layout` and `split`, the contracts of `bind` and `split_place` in Verus area
`anchored_request`, are the anchored arms of Lean `RTDB.Writer.AnchoredReceipts.canonical` and `splitAnchor`. The Home arm
of each is the caller's (`bind_place`, `split_anchor` in `request.rs`). -/

namespace RTDB.Link.anchored_request

open RTDB.Writer

theorem link_layout (tag place payload : List UInt8) :
    layout tag place payload = AnchoredReceipts.canonical tag (.inPlace place) payload := by
  simp [layout, AnchoredReceipts.canonical]

theorem stripPrefix_eq : ∀ tag bytes : List UInt8,
    AnchoredReceipts.stripPrefix tag bytes =
      if bytes.take tag.length = tag then some (bytes.drop tag.length) else none
  | [], bytes => by simp [AnchoredReceipts.stripPrefix]
  | t :: ts, [] => by simp [AnchoredReceipts.stripPrefix]
  | t :: ts, b :: bs => by
    have rest := stripPrefix_eq ts bs
    by_cases same : t = b
    · subst same
      simp [AnchoredReceipts.stripPrefix, rest]
    · have other : ¬ b = t := fun back => same back.symm
      simp [AnchoredReceipts.stripPrefix, same, other]

def anchorOf (bytes : List UInt8) : Option (List UInt8 × List UInt8) → AnchoredReceipts.Place UInt8 × List UInt8
  | some (place, payload) => (.inPlace place, payload)
  | none => (.home, bytes)

theorem link_split (tag bytes : List UInt8) :
    anchorOf bytes (split tag bytes) = AnchoredReceipts.splitAnchor tag bytes := by
  unfold AnchoredReceipts.splitAnchor
  rw [stripPrefix_eq]
  by_cases room : tag.length + 4 ≤ bytes.length
  · have wide : (tag.length : Int) + 4 ≤ bytes.length := by omega
    have left : 4 ≤ (bytes.drop tag.length).length := by
      rw [List.length_drop]
      omega
    have front : seqSubrange bytes 0 (tag.length : Int) = bytes.take tag.length := by
      rw [seqSubrange, ite_eq_left (by omega)]
      simp
    have middle : seqSubrange bytes (tag.length : Int) ((tag.length : Int) + 4) = (bytes.drop tag.length).take 4 := by
      rw [seqSubrange, ite_eq_left (by omega)]
      have four : ((tag.length : Int) + 4 - tag.length).toNat = 4 := by omega
      rw [four, Int.toNat_natCast]
    have back : seqSubrange bytes ((tag.length : Int) + 4) (bytes.length : Int) = (bytes.drop tag.length).drop 4 := by
      rw [seqSubrange, ite_eq_left (by omega), List.drop_drop]
      have start : ((tag.length : Int) + 4).toNat = tag.length + 4 := by omega
      rw [start]
      apply List.take_of_length_le
      rw [List.length_drop]
      omega
    by_cases tagged : bytes.take tag.length = tag
    · have holds : anchored tag bytes := by
        unfold anchored
        exact ⟨by omega, by rw [front]; exact tagged⟩
      unfold split
      rw [ite_eq_left holds, ite_eq_left tagged, middle, back]
      simp only [Option.bind, AnchoredReceipts.firstChunk]
      rw [ite_eq_left left]
      rfl
    · have fails : ¬ anchored tag bytes := by
        unfold anchored
        intro held
        exact tagged (by rw [← front]; exact held.2)
      unfold split
      rw [ite_eq_right fails, ite_eq_right tagged]
      rfl
  · have fails : ¬ anchored tag bytes := by
      unfold anchored
      intro held
      have := held.1
      omega
    unfold split
    rw [ite_eq_right fails]
    by_cases tagged : bytes.take tag.length = tag
    · have short : ¬ 4 ≤ (bytes.drop tag.length).length := by
        rw [List.length_drop]
        omega
      rw [ite_eq_left tagged]
      simp only [Option.bind, AnchoredReceipts.firstChunk]
      rw [ite_eq_right short]
      rfl
    · rw [ite_eq_right tagged]
      rfl

#print axioms link_layout
#print axioms link_split

end RTDB.Link.anchored_request
