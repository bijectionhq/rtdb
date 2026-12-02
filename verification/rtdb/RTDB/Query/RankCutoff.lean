import Std

namespace RTDB.Query.RankCutoff

def scoreKey (bits : Nat) : Option Nat :=
  if bits = 0x8000000000000000 then some 0
  else if bits ≤ 0x7ff0000000000000 then some bits
  else none

def boundIsLower (bound : Option Nat) (score : Nat) : Bool :=
  match bound with
  | none => true
  | some bits => (scoreKey bits).any (· < score)

def canStop (kth : Nat) (pending unread : Option Nat) : Bool :=
  (scoreKey kth).any fun score => boundIsLower pending score && boundIsLower unread score

def uuidBoundLoses (bound : Option (Nat × Option Nat)) (score iid : Nat) : Bool :=
  match bound with
  | none => true
  | some (bits, first) => (scoreKey bits).any fun key =>
    decide (key < score) || (key == score && first.any (iid < ·))

def canStopWithUuid (kth iid : Nat) (pending unread : Option (Nat × Option Nat)) : Bool :=
  (scoreKey kth).any fun score => uuidBoundLoses pending score iid && uuidBoundLoses unread score iid

theorem pending_tie_blocks_cutoff (bits score : Nat) (key : scoreKey bits = some score) :
    canStop bits (some bits) none = false := by
  simp [canStop, boundIsLower, key]

theorem unread_tie_blocks_cutoff (bits score : Nat) (key : scoreKey bits = some score) :
    canStop bits none (some bits) = false := by
  simp [canStop, boundIsLower, key]

theorem known_uuid_ties_can_stop (bits score chosen later : Nat)
    (key : scoreKey bits = some score) (strict : chosen < later) :
    canStopWithUuid bits chosen (some (bits, some later)) (some (bits, some later)) = true := by
  simp [canStopWithUuid, uuidBoundLoses, key, strict]

theorem unknown_uuid_ties_block_cutoff (bits score chosen : Nat)
    (key : scoreKey bits = some score) :
    canStopWithUuid bits chosen none (some (bits, none)) = false := by
  simp [canStopWithUuid, uuidBoundLoses, key]

theorem signed_zeroes_share_a_score : scoreKey 0x8000000000000000 = scoreKey 0 := by decide

theorem cutoff_keeps_possible_ties (actual frontier kth : Int)
    (isBound : actual ≤ frontier) (canTie : kth ≤ actual) :
    ¬ frontier < kth := by omega

def rankFrontier (pending windows : List Int) : Option Int :=
  (pending ++ windows).max?

theorem frontier_covers_supported_row (pending windows : List Int) (row : Int)
    (covered : ∃ evidence, (evidence ∈ pending ∨ evidence ∈ windows) ∧ row ≤ evidence) :
    ∃ frontier, rankFrontier pending windows = some frontier ∧ row ≤ frontier := by
  obtain ⟨evidence, location, bound⟩ := covered
  have member : evidence ∈ pending ++ windows := List.mem_append.2 location
  cases found : (pending ++ windows).max? with
  | none => simp [List.max?_eq_none_iff.1 found] at member
  | some frontier =>
    refine ⟨frontier, ?_, Int.le_trans bound ((List.max?_eq_some_iff.1 found).2 evidence member)⟩
    exact found

theorem unverified_row_prevents_cutoff (pending windows : List Int) (row kth : Int)
    (covered : ∃ evidence, (evidence ∈ pending ∨ evidence ∈ windows) ∧ row ≤ evidence)
    (canTie : kth ≤ row) :
    ∃ frontier, rankFrontier pending windows = some frontier ∧ ¬ frontier < kth := by
  obtain ⟨frontier, found, bound⟩ := frontier_covers_supported_row pending windows row covered
  exact ⟨frontier, found, cutoff_keeps_possible_ties row frontier kth bound canTie⟩

theorem idealized_bm25_term_bound (frequency upperFrequency lowerNorm norm : Nat)
    (frequencyBound : frequency ≤ upperFrequency) (normBound : lowerNorm ≤ norm) :
    frequency * (upperFrequency + lowerNorm) ≤ upperFrequency * (frequency + norm) := by
  have bound := Nat.mul_le_mul frequencyBound normBound
  simp only [Nat.mul_add]
  rw [Nat.mul_comm upperFrequency frequency]
  omega

theorem keeping_first_rows_preserves_top_k {Row : Type} (keep : Row → Bool)
    (count : Nat) (ordered : List Row)
    (preserved : ∀ row ∈ ordered.take count, keep row = true) :
    (ordered.filter keep).take count = ordered.take count := by
  induction count generalizing ordered with
  | zero => rfl
  | succ count ih =>
    cases ordered with
    | nil => rfl
    | cons first rest =>
      have keepsFirst : keep first = true := preserved first (by simp)
      have keepsRest : ∀ row ∈ rest.take count, keep row = true :=
        fun row member => preserved row (by simp [member])
      simp [keepsFirst, ih rest keepsRest]

#print axioms pending_tie_blocks_cutoff
#print axioms unread_tie_blocks_cutoff
#print axioms known_uuid_ties_can_stop
#print axioms unknown_uuid_ties_block_cutoff
#print axioms signed_zeroes_share_a_score
#print axioms cutoff_keeps_possible_ties
#print axioms frontier_covers_supported_row
#print axioms unverified_row_prevents_cutoff
#print axioms idealized_bm25_term_bound
#print axioms keeping_first_rows_preserves_top_k

end RTDB.Query.RankCutoff
