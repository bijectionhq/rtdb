import RTDB.Link.Generated
import RTDB.Writer.BatchLength

/-! The byte lengths that Lean `RTDB.Writer.BatchLength` adds up are those of the Rust encoders. `scalar/src/varint.rs`
`length` is the length of `varint::bytes` (`measured`) and `delimited` that of `submessage::bytes` (`sized`);
`tx/src/transact/recorded.rs` `origin_size` is the receipt after its origin (`origin_sized`). -/

namespace RTDB.Link.batch_length

open RTDB.Writer

theorem link_reach (power n : Nat) : reach power n = (BatchLength.reach power n : Int) := by
  by_cases reached : power ≤ n <;> simp [reach, BatchLength.reach, reached]

theorem link_length (n : Nat) : length n = (BatchLength.width n : Int) := by
  simp only [length, BatchLength.width, link_reach]
  omega

theorem link_delimited (n : Nat) : delimited n = (BatchLength.field n : Int) := by
  simp only [delimited, BatchLength.field, link_length]
  omega

theorem link_refusal_bytes (code details : Nat) :
    refusal_bytes (BatchLength.width code) (BatchLength.width details) details =
      (BatchLength.refusal code details : Int) := by
  simp only [refusal_bytes, BatchLength.refusal, BatchLength.number, BatchLength.field]
  omega

#print axioms link_refusal_bytes

theorem link_origin_size (b : BatchLength.Batch) :
    origin_size b.key (BatchLength.width b.key) (BatchLength.width b.position) (BatchLength.width b.time) b.answer =
      (BatchLength.receipt b : Int) := by
  simp only [origin_size, BatchLength.receipt]
  omega

#print axioms link_reach
#print axioms link_length
#print axioms link_delimited
#print axioms link_origin_size

end RTDB.Link.batch_length
