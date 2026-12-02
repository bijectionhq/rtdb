import Std

set_option autoImplicit false

namespace RTDB.Query

abbrev ByteKey := List UInt8

structure ByteKeyRange where
  start : ByteKey
  «end» : Option ByteKey
  deriving DecidableEq, Repr

def ByteKeyRange.contains (range : ByteKeyRange) (key : ByteKey) : Bool :=
  (compare range.start key).isLE && range.end.all (fun endKey => (compare key endKey).isLT)

variable {Value : Type}

private def keyLE (left right : ByteKey × Value) : Bool :=
  (compare left.1 right.1).isLE

def rangeRead (snapshot : List (ByteKey × Value)) (range : ByteKeyRange)
    (descending : Bool) : List (ByteKey × Value) :=
  let ordered := (snapshot.filter (fun entry => range.contains entry.1)).mergeSort keyLE
  if descending then ordered.reverse else ordered

def RangeOrdered (snapshot : List (ByteKey × Value)) (range : ByteKeyRange)
    (descending : Bool) (rows : List (ByteKey × Value)) : Prop :=
  rows.Perm (snapshot.filter (fun entry => range.contains entry.1)) ∧
    rows.Pairwise (fun left right => (if descending then compare right.1 left.1
      else compare left.1 right.1).isLE = true)

theorem range_ordered (snapshot : List (ByteKey × Value)) (range : ByteKeyRange)
    (descending : Bool) : RangeOrdered snapshot range descending (rangeRead snapshot range descending) := by
  let selected := snapshot.filter (fun entry => range.contains entry.1)
  have perm := List.mergeSort_perm selected (keyLE (Value := Value))
  have ordered := List.pairwise_mergeSort (le := keyLE (Value := Value))
    (fun _ _ _ ab bc => Std.TransOrd.isLE_trans ab bc)
    (fun a b => by
      simp only [keyLE]
      rw [Std.OrientedOrd.eq_swap (a := b.1) (b := a.1)]
      cases compare a.1 b.1 <;> decide)
    selected
  cases descending
  · exact ⟨perm, ordered⟩
  · exact ⟨(List.reverse_perm _).trans perm, List.pairwise_reverse.mpr ordered⟩

theorem range_read_membership (snapshot : List (ByteKey × Value)) (range : ByteKeyRange)
    (descending : Bool) (entry : ByteKey × Value) :
    entry ∈ rangeRead snapshot range descending ↔ entry ∈ snapshot ∧ range.contains entry.1 = true := by
  exact (range_ordered snapshot range descending).1.mem_iff.trans List.mem_filter

private def sample : List (ByteKey × Nat) :=
  [([255], 4), ([128, 0], 2), ([127], 0), ([128], 1), ([128, 255], 3)]

example : (rangeRead sample ⟨[128], some [128, 255]⟩ false).map Prod.snd = [1, 2] := by
  decide_cbv

example : (rangeRead sample ⟨[128], some [128, 255]⟩ true).map Prod.snd = [2, 1] := by
  decide_cbv

example : (rangeRead sample ⟨[127], none⟩ false).map Prod.snd = [0, 1, 2, 3, 4] := by
  decide_cbv

#print axioms range_ordered
#print axioms range_read_membership

end RTDB.Query
