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

/-!
The early-stop decision of a sorted run (`query-operators/src/sort/bound_cutoff.rs`).
A run may stop once its `limit`-th ordered row, the cutoff row, strictly precedes the order
bound of the remaining input. The cutoff row's first key is compared with the bound's key in
the bound's direction (`Ordering`, the Rust `Comparison`); a key tie is broken only by a
known `_iid` on both sides, compared in the sort's direction.
-/

/-- The run consults the bound only over a key in the bound's direction and type, with a
cutoff row present: `1 ≤ limit ≤ ordered`. -/
def mayConsult (directionsAgree comparable : Bool) (limit ordered : Nat) : Prop :=
  ((directionsAgree = true ∧ comparable = true) ∧ 1 ≤ limit) ∧ limit ≤ ordered

/-- The sort's single tail column is `_iid`, ordered in the first key's direction. -/
def breaksTiesByIid (keyDescending tieDescending iidColumn : Bool) : Prop :=
  keyDescending = tieDescending ∧ iidColumn = true

/-- `row` strictly precedes `bound` in the sort's `_iid` direction. -/
def iidBefore : Bool → Nat → Nat → Prop
  | true, row, bound => bound < row
  | false, row, bound => row < bound

/-- The cutoff row strictly precedes the bound: an earlier key, or an equal key with both
`_iid`s known and the row's strictly earlier. -/
def rowBefore (descending : Bool) : Ordering → Option Nat → Option Nat → Prop
  | .lt, _, _ => True
  | .eq, none, _ => False
  | .eq, some _, none => False
  | .eq, some row, some bound => iidBefore descending row bound
  | .gt, _, _ => False

theorem a_short_run_never_consults (directionsAgree comparable : Bool) (limit ordered : Nat)
    (short : ordered < limit) : ¬ mayConsult directionsAgree comparable limit ordered := by
  intro consult
  obtain ⟨_, within⟩ := consult
  omega

theorem an_empty_limit_never_consults (directionsAgree comparable : Bool) (ordered : Nat) :
    ¬ mayConsult directionsAgree comparable 0 ordered := by
  intro consult
  obtain ⟨⟨_, positive⟩, _⟩ := consult
  omega

theorem a_consulted_run_holds_its_cutoff_row (directionsAgree comparable : Bool)
    (limit ordered : Nat) (consult : mayConsult directionsAgree comparable limit ordered) :
    limit - 1 < ordered := by
  obtain ⟨⟨_, positive⟩, within⟩ := consult
  omega

theorem a_misdirected_or_incomparable_key_never_consults (directionsAgree comparable : Bool)
    (limit ordered : Nat) (refused : directionsAgree = false ∨ comparable = false) :
    ¬ mayConsult directionsAgree comparable limit ordered := by
  intro consult
  obtain ⟨⟨⟨agree, compares⟩, _⟩, _⟩ := consult
  cases refused with
  | inl misdirected =>
    rw [agree] at misdirected
    cases misdirected
  | inr incomparable =>
    rw [compares] at incomparable
    cases incomparable

theorem a_misdirected_or_foreign_tie_column_never_breaks_ties
    (keyDescending tieDescending iidColumn : Bool)
    (refused : keyDescending ≠ tieDescending ∨ iidColumn = false) :
    ¬ breaksTiesByIid keyDescending tieDescending iidColumn := by
  intro ties
  obtain ⟨same, iid⟩ := ties
  cases refused with
  | inl opposed => exact opposed same
  | inr foreign =>
    rw [iid] at foreign
    cases foreign

theorem an_iid_never_precedes_itself (descending : Bool) (iid : Nat) :
    ¬ iidBefore descending iid iid := by
  cases descending <;> exact Nat.lt_irrefl iid

theorem iid_precedence_is_asymmetric (descending : Bool) (row bound : Nat)
    (before : iidBefore descending row bound) : ¬ iidBefore descending bound row := by
  cases descending <;> simp only [iidBefore] at before ⊢ <;> omega

theorem an_earlier_key_always_stops (descending : Bool) (rowIid boundIid : Option Nat) :
    rowBefore descending .lt rowIid boundIid := by
  simp [rowBefore]

theorem a_later_key_never_stops (descending : Bool) (rowIid boundIid : Option Nat) :
    ¬ rowBefore descending .gt rowIid boundIid := by
  simp [rowBefore]

theorem an_equal_key_without_a_tie_column_never_stops (descending : Bool)
    (boundIid : Option Nat) : ¬ rowBefore descending .eq none boundIid := by
  simp [rowBefore]

theorem an_equal_key_without_a_bound_iid_never_stops (descending : Bool)
    (rowIid : Option Nat) : ¬ rowBefore descending .eq rowIid none := by
  cases rowIid <;> simp [rowBefore]

theorem a_strictly_earlier_iid_stops_on_an_equal_key (descending : Bool) (row bound : Nat)
    (before : iidBefore descending row bound) :
    rowBefore descending .eq (some row) (some bound) :=
  before

theorem an_equal_or_later_iid_blocks_the_cutoff (descending : Bool) (row bound : Nat)
    (notBefore : ¬ iidBefore descending row bound) :
    ¬ rowBefore descending .eq (some row) (some bound) :=
  notBefore

/-- A tie stops only on known `_iid`s with the row's strictly earlier, so every unread row at
the bound's key, whose `_iid` is the bound's or later, sorts after the cutoff row. -/
theorem an_iid_bound_excludes_every_later_row_at_its_key (descending : Bool)
    (rowIid boundIid : Option Nat) (stops : rowBefore descending .eq rowIid boundIid) :
    ∃ row bound, rowIid = some row ∧ boundIid = some bound ∧
      iidBefore descending row bound ∧
      ∀ unread, (unread = bound ∨ iidBefore descending bound unread) →
        iidBefore descending row unread := by
  cases rowIid with
  | none => exact absurd stops (an_equal_key_without_a_tie_column_never_stops descending boundIid)
  | some row =>
    cases boundIid with
    | none => exact absurd stops (an_equal_key_without_a_bound_iid_never_stops descending (some row))
    | some bound =>
      refine ⟨row, bound, rfl, rfl, stops, ?_⟩
      intro unread later
      have before : iidBefore descending row bound := stops
      cases descending with
      | false =>
        simp only [iidBefore] at before later ⊢
        omega
      | true =>
        simp only [iidBefore] at before later ⊢
        omega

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
#print axioms a_short_run_never_consults
#print axioms an_empty_limit_never_consults
#print axioms a_consulted_run_holds_its_cutoff_row
#print axioms a_misdirected_or_incomparable_key_never_consults
#print axioms a_misdirected_or_foreign_tie_column_never_breaks_ties
#print axioms an_iid_never_precedes_itself
#print axioms iid_precedence_is_asymmetric
#print axioms an_earlier_key_always_stops
#print axioms a_later_key_never_stops
#print axioms an_equal_key_without_a_tie_column_never_stops
#print axioms an_equal_key_without_a_bound_iid_never_stops
#print axioms a_strictly_earlier_iid_stops_on_an_equal_key
#print axioms an_equal_or_later_iid_blocks_the_cutoff
#print axioms an_iid_bound_excludes_every_later_row_at_its_key

end RTDB.Query.RankCutoff
