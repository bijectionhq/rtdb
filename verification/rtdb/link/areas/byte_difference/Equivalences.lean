import RTDB.Link.Generated
import RTDB.Query.Relational

namespace RTDB.Link.byte_difference

open RTDB.Query.Relational (chunkDifference chunkWord)

/-- `byte_difference::chunk_difference`, the contract of `difference`, is `Relational.chunkDifference`, whose sign
is the byte order (`Relational.chunkDifference_sign`). -/
theorem link_chunk_difference : ∀ left right : List UInt8,
    RTDB.Link.byte_difference.chunk_difference left right = chunkDifference left right
  | a₀ :: a₁ :: left, b₀ :: b₁ :: right => by
    have ih := link_chunk_difference left right
    rw [RTDB.Link.byte_difference.chunk_difference]
    by_cases same : chunkWord a₀ a₁ = chunkWord b₀ b₁ <;>
      simp only [chunkWord] at same <;>
      simp [RTDB.Link.byte_difference.word, seqIndex, chunkDifference, chunkWord, same, ih] <;>
      omega
  | [a], [b] => by
    rw [RTDB.Link.byte_difference.chunk_difference]
    by_cases same : a = b <;> simp [seqIndex, chunkDifference, same] <;> omega
  | [a], b₀ :: b₁ :: right => by
    rw [RTDB.Link.byte_difference.chunk_difference]
    by_cases same : a = b₀ <;> simp [seqIndex, chunkDifference, same] <;> omega
  | a₀ :: a₁ :: left, [b] => by
    rw [RTDB.Link.byte_difference.chunk_difference]
    by_cases same : a₀ = b <;> simp [seqIndex, chunkDifference, same] <;> omega
  | [], right => by
    rw [RTDB.Link.byte_difference.chunk_difference]
    simp [chunkDifference]
  | _ :: _, [] => by
    rw [RTDB.Link.byte_difference.chunk_difference]
    simp [chunkDifference]

#print axioms link_chunk_difference

end RTDB.Link.byte_difference
