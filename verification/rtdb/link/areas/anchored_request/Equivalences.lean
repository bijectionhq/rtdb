import RTDB.Link.Generated
import RTDB.Writer.AnchoredReceipts

/-! `tx-derive/src/family/request/placed.rs` `layout` and `split`, the contracts of `bind` and `split_place` in Verus area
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
    have middle : seqSubrange bytes (tag.length : Int) ((tag.length + 4 : Nat) : Int) = (bytes.drop tag.length).take 4 := by
      rw [seqSubrange, ite_eq_left (by omega)]
      have four : (((tag.length + 4 : Nat) : Int) - tag.length).toNat = 4 := by omega
      rw [four, Int.toNat_natCast]
    have back : seqSubrange bytes ((tag.length + 4 : Nat) : Int) (bytes.length : Int) = (bytes.drop tag.length).drop 4 := by
      rw [seqSubrange, ite_eq_left (by omega), List.drop_drop]
      have start : ((tag.length + 4 : Nat) : Int).toNat = tag.length + 4 := by omega
      rw [start]
      apply List.take_of_length_le
      rw [List.length_drop]
      omega
    by_cases tagged : bytes.take tag.length = tag
    · have holds : anchored tag bytes := by
        simp [anchored, front, tagged]
        omega
      unfold split
      rw [ite_eq_left holds, ite_eq_left tagged, middle, back]
      simp only [Option.bind, AnchoredReceipts.firstChunk]
      rw [ite_eq_left left]
      rfl
    · have fails : ¬ anchored tag bytes := by
        simp [anchored, front, tagged]
      unfold split
      rw [ite_eq_right fails, ite_eq_right tagged]
      rfl
  · have fails : ¬ anchored tag bytes := by
      simp [anchored]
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

#print axioms AnchoredReceipts.forwarded_payload_is_recorded

theorem link_occupied_spec {T E : Type} [Nonempty T] [Nonempty E]
    (selected : Except E (Option T)) :
    occupied_spec selected = AnchoredReceipts.occupancy selected := by
  cases selected with
  | error => rfl
  | ok row => cases row <;> rfl

theorem link_selected_body_spec {T E : Type} [Nonempty T] [Nonempty E]
    (row : Option (Except E T)) :
    selected_body_spec row = AnchoredReceipts.disclosure row := by
  cases row with
  | none => rfl
  | some result => cases result <;> rfl

def slotOf {R V : Type} : Lookup R V → AnchoredReceipts.Slot R V
  | .Taken row => .taken row
  | .Vacant witness => .vacant witness

theorem link_taken_receipt_spec {R V : Type} [Nonempty R] [Nonempty V] (slot : Lookup R V) :
    taken_receipt_spec slot = AnchoredReceipts.takenReceipt (slotOf slot) := by
  cases slot <;> rfl

#print axioms link_taken_receipt_spec
#print axioms AnchoredReceipts.a_retained_denial_is_occupied
#print axioms AnchoredReceipts.only_a_vacancy_has_no_receipt

theorem link_request_binding_spec (sameKey : Bool) (admitted committed : Int) (frame : Option (Int × Int)) :
    request_binding_spec sameKey admitted committed frame ↔
      AnchoredReceipts.requestBinding sameKey admitted committed frame := by
  cases frame with
  | none => cases sameKey <;> simp [request_binding_spec, AnchoredReceipts.requestBinding]
  | some pair =>
    obtain ⟨observed, assigned⟩ := pair
    cases sameKey <;> simp [request_binding_spec, AnchoredReceipts.requestBinding, and_assoc]

#print axioms link_request_binding_spec
#print axioms AnchoredReceipts.a_record_binds_its_key_and_clocks

theorem link_can_spend (anchor identity : Bool) :
    can_spend anchor identity ↔ AnchoredReceipts.spendable anchor identity := by
  cases anchor <;> cases identity <;> simp [can_spend, AnchoredReceipts.spendable]

#print axioms link_occupied_spec
#print axioms link_selected_body_spec
#print axioms link_can_spend
#print axioms AnchoredReceipts.vacancy_spent_at_the_read_iid
#print axioms AnchoredReceipts.hidden_still_occupies
#print axioms link_layout
#print axioms link_split

end RTDB.Link.anchored_request
