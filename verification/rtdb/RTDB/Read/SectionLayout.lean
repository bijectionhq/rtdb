import Std

/-! A section orders a version by its entity, system time, transaction and ordinal.
The slice follows the version so that a reader can remove either suffix independently.
Word arguments are the big-endian byte lists supplied by the scalar codec. -/

set_option autoImplicit false

namespace RTDB.Read.SectionLayout

abbrev Bytes := List UInt8

def transaction (tx : Int) : Int := max tx 0

def ordinal (commit : Int) (position : Option Int) : Int := position.getD commit

def record (iid system tx event : Bytes) : Bytes := iid ++ (system ++ (tx ++ event))

def appendVersion (key version : Bytes) : Bytes := key ++ version

def fieldOffset (index : Int) : Int := 8 * (index + 2)

def wordTail (data : Bytes) (offset : Int) : Option Bytes :=
  if 0 ≤ offset ∧ offset + 8 ≤ (data.length : Int) then some (data.drop offset.toNat) else none

def appendSlice (key start stop : Bytes) : Bytes := key ++ (start ++ stop)

def hasSlice (size : Int) : Prop := 16 ≤ size

def hasVersionSlice (size : Int) : Prop := 40 + 16 ≤ size

def validKey (data : Bytes) : Bytes :=
  if 16 ≤ data.length then data.take (data.length - 16) else data

def entryKey (data : Bytes) : Option Bytes :=
  if 56 ≤ data.length then some (data.take (data.length - 56)) else none

def width (lo hi : Int) : Int := max (hi - lo) 0

def movingInstant (live valid clock : Int) : Int := clock + (valid - live)

def intersection (lo hi left right : Int) : Int := width (max lo left) (min hi right)

def live (lo hi left right now expiry : Int) : Int :=
  if expiry ≤ now then 0 else intersection lo hi left right

theorem positioned (commit tx event : Int) :
    ordinal commit (some event) = event ∧ (0 < transaction tx ↔ 0 < tx) := by
  unfold ordinal transaction
  simp only [Option.getD_some, Int.max_def]
  split <;> omega

theorem record_size (iid system tx event : Bytes) (i : iid.length = 16)
    (s : system.length = 8) (t : tx.length = 8) (e : event.length = 8) :
    (record iid system tx event).length = 40 := by
  simp [record, i, s, t, e]

theorem fields_in_order (iid system tx event : Bytes) (i : iid.length = 16)
    (s : system.length = 8) (t : tx.length = 8) (e : event.length = 8) :
    wordTail (record iid system tx event) (fieldOffset 0) = some (system ++ tx ++ event) ∧
    wordTail (record iid system tx event) (fieldOffset 1) = some (tx ++ event) ∧
    wordTail (record iid system tx event) (fieldOffset 2) = some event := by
  have size := record_size iid system tx event i s t e
  have a : fieldOffset 0 = 16 := by decide
  have b : fieldOffset 1 = 24 := by decide
  have c : fieldOffset 2 = 32 := by decide
  simp only [wordTail, size, a, b, c]
  rw [ite_eq_left (by decide), ite_eq_left (by decide), ite_eq_left (by decide)]
  constructor
  · rw [record, show (16 : Int).toNat = iid.length by omega, List.drop_left, List.append_assoc]
  constructor
  · rw [record, ← List.append_assoc iid system, show (24 : Int).toNat = (iid ++ system).length by simp [i, s],
      List.drop_left]
  · rw [record, ← List.append_assoc iid system, ← List.append_assoc (iid ++ system) tx,
      show (32 : Int).toNat = (iid ++ system ++ tx).length by simp [i, s, t], List.drop_left]

theorem strip_slice (key start stop : Bytes) (a : start.length = 8) (b : stop.length = 8) :
    validKey (appendSlice key start stop) = key := by
  have size : (appendSlice key start stop).length = key.length + 16 := by
    simp [appendSlice, a, b]
  rw [validKey, size, ite_eq_left (by omega), Nat.add_sub_cancel, appendSlice, List.take_left]

theorem strip_entry (key version start stop : Bytes) (v : version.length = 40)
    (a : start.length = 8) (b : stop.length = 8) :
    entryKey (appendSlice (appendVersion key version) start stop) = some key := by
  have size : (appendSlice (appendVersion key version) start stop).length = key.length + 56 := by
    simp [appendSlice, appendVersion, v, a, b, Nat.add_assoc]
  rw [entryKey, size, ite_eq_left (by omega), Nat.add_sub_cancel, appendSlice, appendVersion,
    List.append_assoc, List.take_left]

theorem counts_exactly (lo hi left right now expiry : Int) :
    0 < live lo hi left right now expiry ↔
      now < expiry ∧ ∃ t : Int, lo ≤ t ∧ t < hi ∧ left ≤ t ∧ t < right := by
  unfold live
  split
  · rename_i expired
    simp [Int.not_lt.mpr expired]
  constructor
  · intro h
    refine ⟨by omega, max lo left, ?_⟩
    simp only [intersection, width, Int.max_def, Int.min_def] at h ⊢
    grind
  · rintro ⟨active, t, bounds⟩
    simp only [intersection, width, Int.max_def, Int.min_def]
    grind

theorem moving_read (lo hi base valid clock expiry : Int) :
    let t := movingInstant base valid clock
    live lo hi t (t + 1) clock expiry = if clock < expiry ∧ lo ≤ t ∧ t < hi then 1 else 0 := by
  simp only [live, intersection, width, Int.max_def, Int.min_def]
  grind

end RTDB.Read.SectionLayout
