import RTDB.Link.Generated
import RTDB.Read.SectionLayout

namespace RTDB.Link.section_layout

open RTDB.Read.SectionLayout

theorem link_transaction_number (tx : Int) : transaction_number tx = transaction tx := by
  simp only [transaction_number, transaction, Int.max_def]
  split <;> split <;> omega

theorem link_event_ordinal (commit : Int) (position : Option Int) :
    event_ordinal commit position = ordinal commit position := by
  cases position <;> rfl

theorem link_version_record (iid system tx event : List UInt8) :
    version_record iid system tx event = record iid system tx event := by
  simp [version_record, record, List.append_assoc]

theorem link_append_version (key version : List UInt8) :
    append_version key version = appendVersion key version := by rfl

theorem link_word_tail (data : List UInt8) (offset : Int) :
    word_tail data offset = wordTail data offset := by
  unfold word_tail wordTail
  by_cases fits : 0 ≤ offset ∧ offset + 8 ≤ (data.length : Int)
  · rw [ite_eq_left fits, ite_eq_left fits, seqDrop, seqSubrange, ite_eq_left (by omega),
      List.take_of_length_le (by rw [List.length_drop]; omega)]
  · rw [ite_eq_right fits, ite_eq_right fits]

theorem link_field_offset (index : Int) : field_offset index = fieldOffset index := by
  unfold field_offset fieldOffset
  omega

theorem link_append_slice (key start stop : List UInt8) :
    append_slice key start stop = appendSlice key start stop := by
  simp [append_slice, appendSlice, List.append_assoc]

theorem link_has_slice (size : Int) : has_slice size ↔ hasSlice size := by
  unfold has_slice hasSlice
  omega

theorem link_has_version_slice (size : Int) : has_version_slice size ↔ hasVersionSlice size := by
  unfold has_version_slice hasVersionSlice
  omega

private theorem take_prefix (data : List UInt8) (n : Nat) (fits : n ≤ data.length) :
    seqTake data ((data.length : Int) - n) = data.take (data.length - n) := by
  have size : (data.length : Int) - n = ((data.length - n : Nat) : Int) := by omega
  rw [size, seqTake, seqSubrange, ite_eq_left (by omega)]
  simp

theorem link_valid_prefix (data : List UInt8) : valid_prefix data = validKey data := by
  unfold valid_prefix validKey has_slice
  by_cases fits : 16 ≤ data.length
  · rw [ite_eq_left (by omega), ite_eq_left fits]
    exact take_prefix data 16 fits
  · rw [ite_eq_right (by omega), ite_eq_right fits]

theorem link_entry_prefix (data : List UInt8) : entry_prefix data = entryKey data := by
  unfold entry_prefix entryKey has_version_slice
  by_cases fits : 56 ≤ data.length
  · rw [ite_eq_left (by omega), ite_eq_left fits]
    exact congrArg some (take_prefix data 56 fits)
  · rw [ite_eq_right (by omega), ite_eq_right fits]

theorem link_interval_width (lo hi : Int) : interval_width lo hi = width lo hi := by
  simp only [interval_width, width, Int.max_def]
  split <;> split <;> omega

theorem link_moving_instant (base valid clock : Int) :
    moving_instant base valid clock = movingInstant base valid clock := by
  unfold moving_instant movingInstant
  omega

theorem link_overlap_width (lo hi left right : Int) :
    overlap_width lo hi left right = intersection lo hi left right := by
  simp only [overlap_width, link_interval_width, intersection, Int.max_def, Int.min_def]
  congr 1 <;> split <;> split <;> omega

theorem link_unexpired_width (lo hi left right now expiry : Int) :
    unexpired_width lo hi left right now expiry = live lo hi left right now expiry := by
  simp only [unexpired_width, link_overlap_width, live]
  split <;> split <;> first | rfl | omega

theorem stored_entry_key (key iid system tx event start stop : List UInt8)
    (i : iid.length = 16) (s : system.length = 8) (t : tx.length = 8)
    (e : event.length = 8) (a : start.length = 8) (b : stop.length = 8) :
    entry_prefix (append_slice (append_version key (version_record iid system tx event)) start stop)
      = some key := by
  rw [link_entry_prefix, link_append_slice, link_append_version, link_version_record]
  exact strip_entry _ _ _ _ (record_size _ _ _ _ i s t e) a b

#print axioms link_transaction_number
#print axioms link_event_ordinal
#print axioms link_version_record
#print axioms link_append_version
#print axioms link_word_tail
#print axioms link_field_offset
#print axioms link_append_slice
#print axioms link_has_slice
#print axioms link_has_version_slice
#print axioms link_valid_prefix
#print axioms link_entry_prefix
#print axioms link_interval_width
#print axioms link_moving_instant
#print axioms link_overlap_width
#print axioms link_unexpired_width
#print axioms stored_entry_key

end RTDB.Link.section_layout
