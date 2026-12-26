import RTDB.Link.Generated
import RTDB.Trust.DialBudget

namespace RTDB.Link.dial_budget

open RTDB.Trust.DialBudget

theorem link_reserved_spec (byte : UInt8) : reserved_spec byte ↔ delimiter byte := by
  simp [reserved_spec, delimiter, or_assoc]

theorem link_names_endpoint_spec (port : Nat) (host : List UInt8) (blank : Bool) :
    names_endpoint_spec port host blank ↔ namedHost port host blank := by
  simp only [names_endpoint_spec, namedHost, link_reserved_spec, and_assoc]
  constructor
  · rintro ⟨positivePort, present, clean, scan⟩
    refine ⟨positivePort, present, clean, ?_⟩
    intro byte member
    obtain ⟨i, inside, rfl⟩ := exists_seqIndex member
    exact scan i inside
  · rintro ⟨positivePort, present, clean, every⟩
    exact ⟨positivePort, present, clean, fun _ inside => every _ (seqIndex_mem inside)⟩

theorem no_hidden_delimiter (port : Nat) (left right : List UInt8) (byte : UInt8)
    (blank : Bool) (delimiterByte : reserved_spec byte) :
    ¬ names_endpoint_spec port (left ++ byte :: right) blank := by
  rw [link_names_endpoint_spec]
  exact embedded_delimiter port left right byte blank ((link_reserved_spec byte).mp delimiterByte)

#print axioms link_reserved_spec
#print axioms link_names_endpoint_spec
#print axioms no_hidden_delimiter

theorem link_may_dial (left : Nat) : may_dial left ↔ positive left := by
  unfold may_dial positive
  omega

theorem retry_uses_original_deadline {start budget ceiling resolved retry : Nat}
    (ordered : start ≤ resolved ∧ resolved ≤ retry)
    (live : may_dial (min (start + budget) ceiling - retry)) :
    let deadline := min (start + budget) ceiling
    may_dial (deadline - resolved) ∧
      retry - start + (deadline - retry) ≤ budget ∧
      deadline - retry + (retry - resolved) = deadline - resolved := by
  simp only [link_may_dial] at live ⊢
  exact remaining_at_retry ordered live

theorem no_later_retry {deadline first later : Nat} (ordered : first ≤ later)
    (spent : ¬ may_dial (deadline - first)) : ¬ may_dial (deadline - later) := by
  simp only [link_may_dial] at spent ⊢
  exact once_spent ordered spent

#print axioms link_may_dial
#print axioms retry_uses_original_deadline
#print axioms no_later_retry

end RTDB.Link.dial_budget
