import RTDB.Erase.Scope
import RTDB.Repr.Summary

/-! The scope that an erasure reads from the summary of a stored page. -/

namespace RTDB.Repr.Summary

open RTDB.Erase in
def eraseScope (table : Table) (summary : Summary) : Scope.Summary Table Int :=
  match summary.positions with
  | none => .unknown
  | some positions => .known (· = table) summary.iids.covers positions.lower.toNat

open RTDB.Erase in
theorem summarized_erasure_scope_covers {headers : List Header} {result : Summary} {header : Header}
    {position : Nat} (table : Table) (summarized : summarize headers = some result)
    (member : header ∈ headers) (authenticated : header.position = some (position : Int)) :
    (eraseScope table result).covers ⟨table, header.iid, position⟩ := by
  obtain ⟨iid, _, _, _, covered, _, _⟩ := summary_conservative summarized member
  have sameIid : header.normalized.iid = header.iid := by
    unfold Header.normalized
    split <;> rfl
  have samePosition : header.normalized.position = some (position : Int) := by
    unfold Header.normalized
    split <;> exact authenticated
  cases positions : result.positions with
  | none => simp [eraseScope, positions, Scope.Summary.covers]
  | some bounds =>
    rw [sameIid] at iid
    simp only [positions, samePosition, optionalCovers] at covered
    simp only [eraseScope, positions, Scope.Summary.covers]
    exact ⟨trivial, iid, Int.toNat_le.mpr covered.1⟩

open RTDB.Erase in
theorem per_iid_scope_summary_keeps_unrelated_age_separate :
    let other : Header := ⟨1, 0, 1, 1, some 1, none, false⟩
    let target : Header := ⟨2, 0, 1, 2, some 2, none, false⟩
    let erase : Scope.Erase Unit Int := ⟨fun _ iid => iid = 2, 2⟩
    let tainted := fun headers => (((summarize headers).map (eraseScope ())).getD .unknown).tainted erase
    tainted [other, target] ∧ ¬ tainted [other] ∧ ¬ tainted [target] := by
  change ((∃ (table : Unit) (iid : Int), table = () ∧ (1 ≤ iid ∧ iid ≤ 2) ∧ iid = 2) ∧ 1 < 2) ∧
    ¬ ((∃ (table : Unit) (iid : Int), table = () ∧ (1 ≤ iid ∧ iid ≤ 1) ∧ iid = 2) ∧ 1 < 2) ∧
    ¬ ((∃ (table : Unit) (iid : Int), table = () ∧ (2 ≤ iid ∧ iid ≤ 2) ∧ iid = 2) ∧ 2 < 2)
  refine ⟨⟨⟨(), 2, rfl, ⟨by decide, by decide⟩, rfl⟩, by decide⟩, ?_, ?_⟩
  · rintro ⟨⟨_, iid, _, ⟨_, upper⟩, inScope⟩, _⟩
    omega
  · intro dirty
    exact (Nat.lt_irrefl 2) dirty.2

#print axioms summarized_erasure_scope_covers
#print axioms per_iid_scope_summary_keeps_unrelated_age_separate

end RTDB.Repr.Summary
