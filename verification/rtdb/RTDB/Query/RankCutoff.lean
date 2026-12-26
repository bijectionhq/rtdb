import RTDB.Read.Sections
import RTDB.Query.SearchVisibility
import RTDB.Repr.Layout.OrderedRead
import Std

namespace RTDB.Query.RankCutoff

def scoreKey (bits : Nat) : Option Nat :=
  if bits = 0x8000000000000000 then some 0
  else if bits < 0x7ff0000000000000 then some bits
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

theorem nonfinite_frontier_blocks_cutoff :
    canStop 42 none (some 0x7ff0000000000000) = false ∧
    canStop 42 (some 0x7ff8000000000001) none = false := by decide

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

/-- A word tie settles equality only when the key is neither variable nor fixed binary data. -/
def wordDecides (variableBytes fixedBytes : Bool) : Prop :=
  variableBytes = false ∧ fixedBytes = false

theorem a_tied_prefix_still_needs_the_suffix (variableBytes fixedBytes : Bool)
    (bytes : variableBytes = true ∨ fixedBytes = true)
    (head left right : List UInt8) (width : head.length = 8) (different : left ≠ right) :
    (head ++ left).take 8 = (head ++ right).take 8 ∧
      head ++ left ≠ head ++ right ∧ ¬ wordDecides variableBytes fixedBytes := by
  refine ⟨?_, fun same => different (List.append_cancel_left same), ?_⟩
  · simp only [List.take_left' width]
  · rintro ⟨variableOff, fixedOff⟩
    simp [variableOff, fixedOff] at bytes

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

/-- Real descending IIDs 9 then 5 can project to 6 then 10.
Retaining the original bound of 5 would discard the projected winner. -/
theorem projection_alias_and_pending_controls :
    rowBefore true .eq (some 9) (some 5) ∧
    rowBefore true .eq (some 6) (some 5) ∧
    ¬ rowBefore true .eq (some 6) (some 10) ∧
    ¬ rowBefore true .eq (some 6) none ∧
    canStop 8 none (some 7) = true ∧ canStop 8 (some 9) (some 7) = false := by
  simp [rowBefore, iidBefore, canStop, boundIsLower, scoreKey]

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

namespace RTDB.Query

open RTDB.Read.Sections
open RTDB.Read.Sections.Posting
open RTDB.Repr.Layout.OrderedRead

variable {α : Type}

/-- Count and byte exclusion stop at the first non-fitting candidate.
The remaining budget pays row images cumulatively and only one cursor.
Fixed footprint and side charges have already been reserved. -/
def fitting (image cursor : α → Nat) : Nat → Nat → List α → Nat
  | _, _, [] => 0
  | 0, _, _ :: _ => 0
  | n + 1, bytes, x :: xs =>
    if image x + cursor x ≤ bytes then 1 + fitting image cursor n (bytes - image x) xs else 0

/-- A refused first hit has no continuation.
The ordered observation includes negative tests through the overflow.
Ranked readers additionally keep their corpus or spatial range witness. -/
def observePage (admit : α → Bool) (image cursor : α → Nat)
    (limit bytes : Nat) (ordered : List α) : Option (List α × Option α × List α) :=
  let hits := (ordered.filter admit).take (limit + 1)
  let width := fitting image cursor limit bytes hits
  let page := hits.take width
  if width = 0 ∧ hits.isEmpty = false then none else
    some (page, if width < hits.length then page.getLast? else none,
      throughOverflow admit width ordered)

/-- Sorted view of the heap followed by at most one excluded key.
Only the prefix before that key needs projected images. -/
def window (image : α → Nat) : Nat → Nat → List α → List α
  | _, _, [] => []
  | 0, _, x :: _ => [x]
  | n + 1, bytes, x :: xs =>
    if image x ≤ bytes then x :: window image n (bytes - image x) xs else [x]

private theorem shrink_window (image : α → Nat) (xs : List α)
    (n m b c : Nat) (count : n ≤ m) (budget : b ≤ c) :
    window image n b (window image m c xs) = window image n b xs := by
  induction xs generalizing n m b c with
  | nil => simp [window]
  | cons x xs ih =>
    cases m with
    | zero =>
      have : n = 0 := by omega
      simp [this, window]
    | succ m =>
      by_cases fits : image x ≤ c
      · cases n with
        | zero => simp [window, fits]
        | succ n =>
          have tail := ih n m (b - image x) (c - image x) (by omega) (by omega)
          simp [window, fits, tail]
      · have tooBig : ¬ image x ≤ b := by omega
        cases n <;> simp [window, fits, tooBig]

/-- A new arrival cannot make room for an old excluded suffix.
An earlier insertion spends one slot and its own image before the old
prefix. A later one competes only after the head's charge. -/
theorem insert_window (order : Order α) (image : α → Nat) (x : α)
    (xs : List α) (n b : Nat) :
    window image n b (List.merge [x] (window image n b xs) order.le) =
      window image n b (List.merge [x] xs order.le) := by
  induction xs generalizing n b with
  | nil => simp [window]
  | cons y ys ih =>
    cases n with
    | zero => cases h : order.le x y <;> simp [window, h]
    | succ n =>
      cases h : order.le x y with
      | false =>
        by_cases fits : image y ≤ b
        · simp [window, fits, h, ih n (b - image y)]
        · simp [window, fits, h]
      | true =>
        have head : List.merge [x] (window image (n + 1) b (y :: ys)) order.le =
            x :: window image (n + 1) b (y :: ys) := by
          by_cases fits : image y ≤ b <;> simp [window, fits, h]
        rw [head]
        have tail := shrink_window image (y :: ys) n (n + 1) (b - image x) b
          (Nat.le_succ n) (Nat.sub_le _ _)
        have full : List.merge [x] (y :: ys) order.le = x :: y :: ys := by
          simp [h]
        rw [full]
        by_cases fits : image x ≤ b
        · simp only [window, ite_eq_left fits] at tail ⊢
          rw [tail]
        · simp [window, fits]

/-- Newest arrival first. Each step retains only the charged window. -/
def retainBest (order : Order α) (image : α → Nat) (count bytes : Nat) : List α → List α
  | [] => []
  | x :: xs => window image count bytes (List.merge [x] (retainBest order image count bytes xs) order.le)

theorem best_is_prefix (order : Order α) (image : α → Nat) (count bytes : Nat) (xs : List α) :
    retainBest order image count bytes xs = window image count bytes (xs.mergeSort order.le) := by
  induction xs with
  | nil => simp [retainBest, window]
  | cons x xs ih =>
    have step : List.merge [x] (xs.mergeSort order.le) order.le =
        (x :: xs).mergeSort order.le := by
      apply List.Perm.eq_of_pairwise (le := fun a b => order.le a b = true)
      · exact fun a b _ _ => order.antisymm a b
      · exact List.pairwise_merge order.trans order.total _ _ (by simp)
          (List.pairwise_mergeSort order.trans order.total xs)
      · exact List.pairwise_mergeSort order.trans order.total _
      · exact (List.merge_perm_append order.le).trans
          (((List.mergeSort_perm xs order.le).cons x).trans (List.mergeSort_perm _ _).symm)
    rw [retainBest, ih, insert_window, step]

/-- The excluded head alone determines truncation at every work stop. -/
theorem frontier_at_cut (order : Order α) (cut : Option α) (first : α) (tail : List α)
    (sorted : (first :: tail).Pairwise (fun a b => order.le a b = true)) :
    (first :: tail).any (fun x => cut.all (order.le x)) = cut.all (order.le first) := by
  cases cut with
  | none => simp
  | some stop =>
    cases h : order.le first stop with
    | true => simp [h]
    | false =>
      have outside : ¬ tail.any (fun x => order.le x stop) = true := by
        intro hit
        obtain ⟨x, mem, inside⟩ := List.any_eq_true.mp hit
        have before := (List.pairwise_cons.mp sorted).1 x mem
        have contradiction := order.trans first x stop before inside
        simp [h] at contradiction
      have empty : tail.any (fun x => order.le x stop) = false := by
        cases e : tail.any (fun x => order.le x stop) with
        | false => rfl
        | true => exact False.elim (outside e)
      simp [h, empty]

/-- The reference walks the whole sorted input, stopping before
the first count or image overflow. The key survives without its image. -/
def chargedPrefix (image : α → Nat) : Nat → Nat → List α → List α × Option α
  | _, _, [] => ([], none)
  | 0, _, x :: _ => ([], some x)
  | n + 1, bytes, x :: xs =>
    if image x ≤ bytes then
      let rest := chargedPrefix image n (bytes - image x) xs
      (x :: rest.1, rest.2)
    else ([], some x)

theorem window_suffices (image : α → Nat) (n b : Nat) (xs : List α) :
    chargedPrefix image n b (window image n b xs) = chargedPrefix image n b xs := by
  induction xs generalizing n b with
  | nil => simp [window]
  | cons x xs ih =>
    cases n with
    | zero => simp [window, chargedPrefix]
    | succ n =>
      by_cases fits : image x ≤ b <;> simp [window, chargedPrefix, fits, ih]

/-- If the entire heap fits, no key has been excluded. -/
private theorem all_charged (image : α → Nat) (xs : List α) (n b : Nat)
    (count : xs.length ≤ n) (bytes : (xs.map image).sum ≤ b) :
    chargedPrefix image n b xs = (xs, none) := by
  induction xs generalizing n b with
  | nil => simp [chargedPrefix]
  | cons x xs ih =>
    cases n with
    | zero => simp at count
    | succ n =>
      simp only [List.length_cons, List.map_cons, List.sum_cons] at count bytes
      have fits : image x ≤ b := by omega
      simp [chargedPrefix, fits, ih n (b - image x) (by omega) (by omega)]

/-- A pop transfers its key only until the next (earlier) pop. -/
private theorem pop_charge (image : α → Nat) (xs : List α) (x : α) (n b : Nat)
    (over : n < xs.length + 1 ∨ b < (xs.map image).sum + image x) :
    chargedPrefix image n b (xs ++ [x]) =
      ((chargedPrefix image n b xs).1, (chargedPrefix image n b xs).2.or (some x)) := by
  induction xs generalizing n b with
  | nil =>
    cases n with
    | zero => rfl
    | succ n =>
      simp at over
      simp [chargedPrefix, Nat.not_le.mpr over]
  | cons y ys ih =>
    cases n with
    | zero => rfl
    | succ n =>
      by_cases fits : image y ≤ b
      · simp only [List.length_cons, List.map_cons, List.sum_cons] at over
        have step := ih n (b - image y) (by omega)
        simp [chargedPrefix, fits, step]
      · simp [chargedPrefix, fits]

/-- View the concrete pop order worst first. The accumulated byte charge
is the sum of the resident images, independent of heap layout. -/
def popWorst (image : α → Nat) (n b : Nat) : List α → Option α → List α × Option α
  | [], prior => ([], prior)
  | x :: xs, prior =>
    if xs.length + 1 ≤ n ∧ (xs.map image).sum + image x ≤ b then
      ((x :: xs).reverse, prior)
    else popWorst image n b xs (some x)

theorem worst_first_charge (image : α → Nat) (n b : Nat) (pops : List α) (prior : Option α) :
    popWorst image n b pops prior =
      ((chargedPrefix image n b pops.reverse).1, (chargedPrefix image n b pops.reverse).2.or prior) := by
  induction pops generalizing prior with
  | nil => simp [popWorst, chargedPrefix]
  | cons x xs ih =>
    have len : xs.reverse.length = xs.length := by simp
    have sum : (xs.reverse.map image).sum = (xs.map image).sum := by
      clear ih len
      induction xs with
      | nil => rfl
      | cons y ys tail =>
        rw [List.reverse_cons, List.map_append, List.sum_append, tail]
        simp [Nat.add_comm]
    by_cases fits : xs.length + 1 ≤ n ∧ (xs.map image).sum + image x ≤ b
    · have all := all_charged image (xs.reverse ++ [x]) n b
        (by simpa using fits.1)
        (by rw [List.map_append, List.sum_append, sum]; simpa using fits.2)
      simp only [popWorst, ite_eq_left fits, List.reverse_cons, all, Option.or]
    · have step := pop_charge image xs.reverse x n b (by omega)
      simp only [popWorst, ite_eq_right fits, ih, List.reverse_cons, step]
      cases (chargedPrefix image n b xs.reverse).2 <;> rfl

/-- Compose arbitrary arrivals with the eviction law. No distinguished
arrival order or caller-supplied outsider is needed. -/
theorem heap_frontier (order : Order α) (image : α → Nat) (n b : Nat) (hits : List α) :
    popWorst image n b (retainBest order image n b hits).reverse none =
      chargedPrefix image n b (hits.mergeSort order.le) := by
  rw [worst_first_charge, List.reverse_reverse, best_is_prefix, window_suffices]
  cases chargedPrefix image n b (hits.mergeSort order.le) with
  | mk rows excluded => cases excluded <;> rfl

/-- Insert before trimming. Keep the prior excluded position as the
last key of the bounded input. The popped suffix has the same frontier
as sorting all arrivals, even if the new head alone exceeds capacity. -/
theorem push_frontier (order : Order α) (image : α → Nat) (n b : Nat) (x : α) (xs : List α) :
    popWorst image n b (List.merge [x] (retainBest order image n b xs) order.le).reverse none =
      chargedPrefix image n b ((x :: xs).mergeSort order.le) := by
  let inserted := List.merge [x] (retainBest order image n b xs) order.le
  have full := heap_frontier order image n b (x :: xs)
  change popWorst image n b (window image n b inserted).reverse none = _ at full
  rw [worst_first_charge, List.reverse_reverse, window_suffices] at full
  rw [worst_first_charge, List.reverse_reverse]
  exact full

/-- RankedWindow::finish_bounded removes the worst hit until the final
footprint, side data, images and actual continuation fit. A spatial work
cut may resume an empty page. Dropping every eligible hit instead refuses. -/
def finishCharged (order : Order α) (image cursor : α → Nat) (base side limit bytes : Nat)
    (workCut : Option α) (kept : List α × Option α) : Option (List α × Option α) :=
  let within := fun x => workCut.all (order.le x)
  let eligible := kept.1.filter within
  let truncated := kept.2.any within
  let position := fun n =>
    if n < eligible.length ∨ truncated then (eligible.take n).getLast? else workCut
  let fits := fun n =>
    let used := base + side + ((eligible.take n).map image).sum + ((position n).map cursor).getD 0
    decide (used ≤ bytes) && (n != 0 || (eligible.isEmpty && !truncated))
  ((List.range (min limit eligible.length + 1)).reverse.find? fits).map
    (fun n => (eligible.take n, position n))

def finishRanked (order : Order α) (image cursor : α → Nat) (base side limit bytes : Nat)
    (workCut : Option α) (best : List α) : Option (List α × Option α) :=
  finishCharged order image cursor base side limit bytes workCut
    (chargedPrefix image limit (bytes - base) best)

/-- The ordered walk tests residuals in key order. Ranked windows receive
only resolved hits after the residual and exclusive cursor comparison.
Approximate recall is not an exact plan. -/
inductive ExactPlan (α : Type) where
  | ordered (admit : α → Bool)
  | ranked (base side : Nat) (workCut : Option α)

/-- Full positions include the tie suffix and identify the projected image at the pin.
The reference sorts the whole input, independently of arrival or run layout. -/
def eval (order : Order α) (plan : ExactPlan α) (image cursor : α → Nat)
    (limit bytes : Nat) (candidates : List α) : Option (List α × Option α) :=
  match plan with
  | .ordered admit =>
    (observePage admit image cursor limit bytes (candidates.mergeSort order.le)).map
      (fun p => (p.1, p.2.1))
  | .ranked base side workCut =>
    finishRanked order image cursor base side limit bytes workCut
      (candidates.mergeSort order.le)

/-- Section construction sorts each run. Its merge therefore supplies its
own order and multiplicity evidence, including ties across distinct runs. -/
theorem merge_exact (order : Order α) (runs : List (List α)) :
    mergeStreams order (runs.map fun run => run.mergeSort order.le) =
      runs.flatten.mergeSort order.le := by
  apply List.Perm.eq_of_pairwise (le := fun a b => order.le a b = true)
  · exact fun a b _ _ => order.antisymm a b
  · apply mergeStreams_sorted
    intro stream member
    obtain ⟨run, _, rfl⟩ := List.mem_map.mp member
    exact List.pairwise_mergeSort order.trans order.total run
  · exact List.pairwise_mergeSort order.trans order.total _
  · apply (mergeStreams_perm order _).trans
    refine List.Perm.trans ?_ (List.mergeSort_perm runs.flatten order.le).symm
    induction runs with
    | nil => exact .nil
    | cons run rest ih =>
      simp only [List.map_cons, List.flatten_cons]
      exact (List.mergeSort_perm run order.le).append ih

private theorem merge_prefix_congr (order : Order α) (n : Nat) (a b c d : List α)
    (left : a.take n = c.take n) (right : b.take n = d.take n) :
    (List.merge a b order.le).take n = (List.merge c d order.le).take n := by
  induction n generalizing a b c d with
  | zero => simp
  | succ n ih =>
    have shorter (x y : List α) (same : x.take (n + 1) = y.take (n + 1)) :
        x.take n = y.take n := by
      simpa [List.take_take, Nat.min_eq_left (Nat.le_succ n)] using
        congrArg (List.take n) same
    have l := shorter _ _ left
    have r := shorter _ _ right
    cases a with
    | nil =>
      cases c with
      | nil => simpa using right
      | cons => simp at left
    | cons x xs =>
      cases c with
      | nil => simp at left
      | cons z zs =>
        simp only [List.take_succ_cons, List.cons.injEq] at left
        obtain ⟨eq, lt⟩ := left
        subst z
        cases b with
        | nil =>
          cases d with
          | nil => simp [lt]
          | cons => simp at right
        | cons y ys =>
          cases d with
          | nil => simp at right
          | cons w ws =>
            simp only [List.take_succ_cons, List.cons.injEq] at right
            obtain ⟨eq, rt⟩ := right
            subst w
            cases h : order.le x y with
            | true => simp [h, ih xs (y :: ys) zs (y :: ws) lt r]
            | false => simp [h, ih (x :: xs) ys (x :: zs) ws l rt]

/-- Every merge step asks for at most n from either child, even on ties. -/
theorem local_prefix_merge (order : Order α) (n : Nat) (streams : List (List α)) :
    (mergeStreams order (streams.map (List.take n))).take n =
      (mergeStreams order streams).take n := by
  induction streams with
  | nil => rfl
  | cons stream rest ih =>
    simp only [List.map_cons, mergeStreams]
    exact merge_prefix_congr order n _ _ _ _ (by simp [List.take_take]) ih

/-- Runs contain resolved, residual-passing occurrences with the original
arrival ordinal last in the SQL order. Workers may return heap slots in
any order. Coverage counts occurrences, including repeated IIDs. -/
theorem worker_page {β : Type} (order : Order α) (project : α → β)
    (offset fetch : Nat) (runs : List (List α)) (input survivors : List α)
    (covered : runs.flatten.Perm input)
    (returned : survivors.Perm
      (((runs.map fun run => run.mergeSort order.le).map (List.take (offset + fetch))).flatten)) :
    (((survivors.mergeSort order.le).take (offset + fetch)).drop offset).map project =
      (((input.mergeSort order.le).take (offset + fetch)).drop offset).map project := by
  let sorted := runs.map fun run => run.mergeSort order.le
  let cuts := sorted.map (List.take (offset + fetch))
  have merged : survivors.mergeSort order.le = mergeStreams order cuts := by
    apply List.Perm.eq_of_pairwise (le := fun a b => order.le a b = true)
    · exact fun a b _ _ => order.antisymm a b
    · exact List.pairwise_mergeSort order.trans order.total _
    · apply mergeStreams_sorted
      intro stream member
      obtain ⟨run, belongs, rfl⟩ := List.mem_map.mp member
      obtain ⟨rows, _, rfl⟩ := List.mem_map.mp belongs
      exact List.Pairwise.sublist (List.take_sublist _ _)
        (List.pairwise_mergeSort order.trans order.total rows)
    · exact (List.mergeSort_perm _ _).trans (returned.trans (mergeStreams_perm order cuts).symm)
  have full : runs.flatten.mergeSort order.le = input.mergeSort order.le := by
    apply List.Perm.eq_of_pairwise (le := fun a b => order.le a b = true)
    · exact fun a b _ _ => order.antisymm a b
    · exact List.pairwise_mergeSort order.trans order.total _
    · exact List.pairwise_mergeSort order.trans order.total _
    · exact (List.mergeSort_perm _ _).trans (covered.trans (List.mergeSort_perm _ _).symm)
  rw [merged]
  unfold cuts
  rw [local_prefix_merge]
  unfold sorted
  rw [merge_exact, full]

/-- Staged additions are already scope-admitted. A staged edit shadows
the stored point even when its replacement fails the residual. -/
def admittedRuns (masked edited : α → Bool) (staged : List α) (runs : List (List α)) :=
  staged :: runs.map (fun run => run.filter (fun x => !(masked x || edited x)))

theorem ordered_eval (order : Order α) (masked edited admit : α → Bool)
    (staged : List α) (runs : List (List α)) (image cursor : α → Nat) (limit bytes : Nat) :
    let held := admittedRuns masked edited staged runs
    (observePage admit image cursor limit bytes
        (mergeStreams order (held.map fun run => run.mergeSort order.le))).map
          (fun p => (p.1, p.2.1)) =
      eval order (.ordered admit) image cursor limit bytes
        (staged ++ runs.flatten.filter (fun x => !(masked x || edited x))) := by
  have distribute (keep : α → Bool) :
      (runs.map (fun run => run.filter keep)).flatten = runs.flatten.filter keep := by
    induction runs with
    | nil => rfl
    | cons run rest ih => simp only [List.map_cons, List.flatten_cons, ih, List.filter_append]
  simp only [merge_exact, admittedRuns, List.flatten_cons, distribute, eval]

/-- Count, byte exclusion and the actual final cursor follow from the
arrivals. No loss log or caller-chosen byte frontier is an input. -/
theorem ranked_eval (order : Order α) (resolved : List α)
    (image cursor : α → Nat) (base side limit bytes : Nat) (workCut : Option α) :
    finishRanked order image cursor base side limit bytes workCut
        (retainBest order image limit (bytes - base) resolved) =
      eval order (.ranked base side workCut) image cursor limit bytes resolved := by
  simp only [best_is_prefix, eval, finishRanked, window_suffices]

/-- A minimum computed over the unresolved tail bounds every possible
hydrated survivor. No sorted-tail or successful-hydration premise. -/
theorem unresolved_minimum {σ : Type} (bound : σ → Option Nat) (keep : σ → α → σ)
    (s : σ) (last : Nat) (full : bound s = some last)
    (pending : List (Nat × Option α)) (ne : pending ≠ [])
    (past : last < (pending.minOn Prod.fst ne).1) :
    pending.foldl (scanPosting bound keep) s = s := by
  apply unresolved_suffix bound keep s last full
  intro x mem _
  exact Nat.lt_of_lt_of_le past (List.apply_minOn_le_of_mem mem)

private def positionOrder : Order Nat where
  le a b := decide (a ≤ b)
  trans a b c ab bc := decide_eq_true (Nat.le_trans (of_decide_eq_true ab) (of_decide_eq_true bc))
  total a b := by simpa only [Bool.or_eq_true, decide_eq_true_eq] using Nat.le_total a b
  antisymm a b ab ba := Nat.le_antisymm (of_decide_eq_true ab) (of_decide_eq_true ba)

/-- Lexicographic extension by a signed order ordinal. Byte strings and
finite scores use their order at the pin. Negation reverses only one
component, never the ID, place or origin suffix. -/
private def byKey (rest : Order α) : Order (Int × α) where
  le a b := decide (a.1 < b.1) || (decide (a.1 = b.1) && rest.le a.2 b.2)
  trans a b c ab bc := by
    simp only [Bool.or_eq_true, Bool.and_eq_true, decide_eq_true_eq] at ab bc ⊢
    rcases ab with h | ⟨h, r⟩ <;> rcases bc with k | ⟨k, s⟩
    · left; omega
    · left; omega
    · left; omega
    · exact Or.inr ⟨h.trans k, rest.trans _ _ _ r s⟩
  total a b := by
    simp only [Bool.or_eq_true, Bool.and_eq_true, decide_eq_true_eq]
    by_cases h : a.1 = b.1
    · have t := rest.total a.2 b.2
      simp only [Bool.or_eq_true] at t
      exact t.imp (fun r => Or.inr ⟨h, r⟩) (fun r => Or.inr ⟨h.symm, r⟩)
    · by_cases lt : a.1 < b.1
      · exact Or.inl (Or.inl lt)
      · exact Or.inr (Or.inl (by omega))
  antisymm a b ab ba := by
    simp only [Bool.or_eq_true, Bool.and_eq_true, decide_eq_true_eq] at ab ba
    rcases ab with h | ⟨h, r⟩ <;> rcases ba with k | ⟨k, s⟩
    · omega
    · omega
    · omega
    · exact Prod.ext h (rest.antisymm _ _ r s)

private abbrev HitKey := Int × Int × Int × Int × Int × Int × Nat
private def hitOrder : Order HitKey :=
  byKey (byKey (byKey (byKey (byKey (byKey positionOrder)))))

/-- The nonnegative finite part of F64::order_key, shifted so that
negative zero precedes positive zero. Numeric ceilings instead identify
the two zeros. Infinity is a search radius sentinel, never a hit. -/
def nativeScore (bits : Nat) : Option Nat :=
  if bits = 0x8000000000000000 then some 0
  else if bits < 0x7ff0000000000000 then some (bits + 1)
  else none

theorem native_score_order (a b : Nat)
    (ha : a < 0x7ff0000000000000) (hb : b < 0x7ff0000000000000) :
    (nativeScore a).bind (fun x => (nativeScore b).map (fun y => decide (x < y))) =
      some (decide (a < b)) := by
  have na : a ≠ 0x8000000000000000 := by omega
  have nb : b ≠ 0x8000000000000000 := by omega
  simp [nativeScore, na, nb, ha, hb]

theorem native_score_edges :
    nativeScore 0x8000000000000000 = some 0 ∧ nativeScore 0 = some 1 ∧
    nativeScore 1 = some 2 ∧ nativeScore 0x7fefffffffffffff = some 0x7ff0000000000000 ∧
    nativeScore 0x7ff0000000000000 = none ∧ nativeScore 0x7ff8000000000001 = none ∧
    nativeScore 0x8000000000000001 = none ∧ nativeScore 0xfff0000000000000 = none := by decide

/-- The suffix is already in operator order. Valid starts are ordinals
of the signed instant order, including negative instants. -/
private def textKey (score id place start version : Int) (ordinal : Nat) : HitKey :=
  (-score, 0, id, place, start, version, ordinal)

/-- Equal score and IID leave arrival as the last distinguishing key.
A repeated nomination, a rejected row or a missing partition can each
consume a slot that would otherwise expose the next winner. -/
theorem worker_cut_controls :
    let a := textKey 9 2 0 0 0 0
    let b := textKey 9 2 0 0 0 1
    let c := textKey 8 3 0 0 0 2
    let page := fun xs : List HitKey => ((xs.mergeSort hitOrder.le).take 2).drop 1
    page [c,b,a] = [b] ∧ page [b,a,c] = [b] ∧
    page [a,c] = [c] ∧ page [a] = [] ∧
    page (([a,a,b].take 2).eraseDups) = [] ∧ page ([a,a,b].eraseDups) = [b] ∧
    page (([a,b,c].take 2).filter (· != a)) = [] ∧
    page ([a,b,c].filter (· != a)) = [c] := by cbv

private def vectorKey (distance id place start version : Int) (ordinal : Nat) : HitKey :=
  (distance, 0, id, place, start, version, ordinal)

private def spatialKey (distance cell id place version ordinal : Int) (start : Nat) : HitKey :=
  (distance, cell, id, place, version, ordinal, start)

/-- The captured cursor uses the whole key. A posting prefix cannot
apply this exclusion until the origin has been resolved. -/
def afterPosition (order : Order α) (cursor : Option α) (hits : List α) :=
  hits.filter (fun hit => cursor.all (fun last => !order.le hit last))

/-- The issued page ends at a unique full position in the sorted
candidate sequence. Derive both cursor comparisons from that split. -/
theorem resume_tail (order : Order α) (xs front tail : List α) (last : α)
    (split : xs.mergeSort order.le = front ++ last :: tail) (unique : last ∉ tail) :
    afterPosition order (some last) (xs.mergeSort order.le) = tail := by
  have sorted := List.pairwise_mergeSort order.trans order.total xs
  rw [split] at sorted ⊢
  have parts := List.pairwise_append.mp sorted
  have before : ∀ x ∈ front ++ [last], order.le x last = true := by
    intro x member
    rcases List.mem_append.mp member with prior | final
    · exact parts.2.2 x prior last (by simp)
    · have eq : x = last := by simpa using final
      subst x
      simpa using order.total last last
  have later : ∀ x ∈ tail, order.le x last = false := by
    intro x member
    cases h : order.le x last with
    | false => rfl
    | true =>
      have eq := order.antisymm last x ((List.pairwise_cons.mp parts.2.1).1 x member) h
      exact False.elim (unique (eq.symm ▸ member))
  simpa [afterPosition, List.append_assoc] using continuation order (front ++ [last]) tail last before later

theorem tie_pages :
    let page := fun xs => eval hitOrder (.ranked 0 0 none) (fun _ => 1) (fun _ => 1) 1 4 xs
    let a := textKey 4 2 3 1 9 0
    let b := textKey 4 2 3 2 8 0
    let c := spatialKey 0 7 2 3 9 0 1
    let d := spatialKey 0 7 2 3 8 0 2
    page [b, a] = some ([a], some a) ∧
    page (afterPosition hitOrder (some a) [b, a]) = some ([b], none) ∧
    page [c, d] = some ([d], some d) ∧
    page (afterPosition hitOrder (some d) [c, d]) = some ([c], none) ∧
    hitOrder.le (vectorKey 2 1 1 0 1 0) (vectorKey 3 0 0 0 1 0) = true ∧
    hitOrder.le (textKey 2 1 1 0 1 0) (textKey 3 0 0 0 1 0) = false := by cbv

/-- A failed opening or failed scoring pass has no candidate page.
The scorer sees all admitted documents before residual selection. -/
def heldHits {Doc : Type} (cut : Nat) (owners : List Nat)
    (load : Nat → Option (Nat × List (List Doc))) (masked edited : Doc → Bool)
    (staged : List Doc) (score : List Doc → Option (List α))
    (order : Order α) (after : Option α) : Option (List α) := do
  let runs ← openOwners cut load owners
  let hits ← score (admittedRuns masked edited staged runs).flatten
  return afterPosition order after hits

theorem held_ranked_eval {Doc : Type} (cut : Nat) (owners : List Nat)
    (load : Nat → Option (Nat × List (List Doc))) (masked edited : Doc → Bool)
    (staged : List Doc) (score : List Doc → Option (List α))
    (order : Order α) (after : Option α) (image cursor : α → Nat)
    (base side limit bytes : Nat) (workCut : Option α) :
    let hits := heldHits cut owners load masked edited staged score order after
    hits.bind (fun xs => finishRanked order image cursor base side limit bytes workCut
        (retainBest order image limit (bytes - base) xs)) =
      hits.bind (eval order (.ranked base side workCut) image cursor limit bytes) := by
  simp only [ranked_eval]

/-- At a broken descriptor the complete derivation replaces even the
successful prefix. Failure of that derivation propagates through the owner. -/
theorem repaired_hits (pin generation : Nat) (last : Option Nat) (first : Nat) (rest : List Nat)
    (read : Nat → Option (List α)) (derive : Option (List (List α)))
    (broken : (first :: rest).mapM read = none) (masked edited : α → Bool)
    (staged : List α) (score : List α → Option (List α)) (order : Order α) (after : Option α) :
    heldHits pin [0] (fun _ => (fileRuns generation last (first :: rest) read derive).map
      (fun runs => (pin, runs))) masked edited staged score order after =
    heldHits pin [0] (fun _ => derive.map (fun runs => (pin, runs)))
      masked edited staged score order after := by
  rw [broken_run generation last first rest read derive broken]

/-- A one-term exact BM25 input projection. The posting count alone
cannot recover the document count or the total token length. -/
private def corpusInputs (docs : List (Nat × Bool)) :=
  (docs.length, (docs.map Prod.fst).sum, (docs.filter Prod.snd).length)

theorem corpus_controls :
    let docs := [(2, true), (9, false)]
    let read := fun pin mask => heldHits 8 [0] (fun _ => some (pin, [docs])) mask
      (fun _ => false) [] (fun xs => some [(corpusInputs xs).1]) positionOrder none
    corpusInputs docs = (2, 11, 1) ∧ corpusInputs [(2, true)] = (1, 2, 1) ∧
    read 8 (fun _ => false) = some [2] ∧ read 8 (fun x => !x.2) = some [1] ∧
    read 7 (fun _ => true) = none := by decide

/-- The closed ceiling permits exact selection only over a sound suffix
strictly outside it. This equality says nothing about examined counters. -/
theorem routed_page (ceiling : Nat) (seen : List α)
    (runs : List (List (Nat × List (Nat × α)))) (first : Nat × List (Nat × α))
    (sorted : RTDB.Repr.Heap.ordered Prod.fst runs)
    (least : RTDB.Repr.Heap.eligible Prod.fst runs first)
    (present : first ∈ RTDB.Repr.Heap.heads runs)
    (excluded : ∀ h ∈ RTDB.Repr.Heap.heads runs, ceiling < h.1)
    (sound : ∀ cell ∈ runs.flatten, ∀ hit ∈ cell.2, cell.1 ≤ hit.1)
    (eligible : Nat × α → Bool) (order : Order α) (image cursor : α → Nat)
    (base side limit bytes : Nat) :
    let omitted := ((runs.flatten.flatMap Prod.snd).filter eligible).map
      (fun hit => (hit.1, some hit.2))
    let complete := omitted.foldl (scanPosting (fun _ => some ceiling) (fun (xs : List α) x => x :: xs)) seen
    finishRanked order image cursor base side limit bytes none
        (retainBest order image limit (bytes - base) seen) =
      eval order (.ranked base side none) image cursor limit bytes complete := by
  have unchanged := (vector_trim ceiling runs first sorted least present excluded sound
    eligible (fun xs x => x :: xs) seen).2
  dsimp only
  rw [unchanged, ranked_eval]

/-- The region head comparison consults the exclusion derived from the
current heap. An equal prefix cannot discharge an unresolved origin.
Each held run and every later leaf must still be accounted for. -/
theorem region_stop {Entry : Type} (order : Order α) (image cursor : α → Nat)
    (base side limit bytes : Nat) (seen : List α) (prefixKey : α → Nat)
    (key : Entry → Nat) (runs : List (List Entry)) (first : Entry)
    (sorted : RTDB.Repr.Heap.ordered key runs)
    (least : RTDB.Repr.Heap.eligible key runs first)
    (later : List Entry) (leaves : ∀ x ∈ later, key first ≤ key x)
    (pieces : Entry → List α) (remaining : List Entry)
    (accounted : remaining.Perm (runs.flatten ++ later)) :
    let capacity := bytes - base
    let bound := fun xs => (chargedPrefix image limit capacity
      (retainBest order image limit capacity xs)).2.map prefixKey
    let pending := remaining.flatMap (fun x => (pieces x).map (fun row => (key x, some row)))
    (bound seen).any (fun last => decide (last < key first)) = true →
      eval order (.ranked base side none) image cursor limit bytes
        (pending.foldl (scanPosting bound (fun xs x => x :: xs)) seen) =
      eval order (.ranked base side none) image cursor limit bytes seen := by
  intro capacity bound pending past
  cases full : bound seen with
  | none => simp [full] at past
  | some last =>
    have strict : last < key first := by simpa [full] using past
    have unchanged : pending.foldl (scanPosting bound (fun xs x => x :: xs)) seen = seen :=
      region_tail bound (fun xs x => x :: xs) seen last full key runs first sorted least strict
        later leaves pieces remaining accounted
    rw [unchanged]

/-- A group contains every piece of one canonical, resolved leaf/ID/place.
Its first component is the maximal suffix cursor for that identity.
Empty residual groups spend work too. A pending group distinguishes
exhaustion from a work stop. Staged hits compete across the whole cut. -/
def regionPage (order : Order α) (groups : List (α × List α)) (staged : List α)
    (additional limit bytes base side : Nat) (image cursor : α → Nat) :=
  let spent := groups.take (additional + 1)
  let stop := if additional + 1 < groups.length then spent.getLast?.map Prod.fst else none
  let hits := staged ++ spent.flatMap Prod.snd
  finishRanked order image cursor base side limit bytes stop
    (retainBest order image limit (bytes - base) hits)

theorem region_eval (order : Order α) (groups : List (α × List α)) (staged : List α)
    (additional limit bytes base side : Nat) (image cursor : α → Nat) :
    let spent := groups.take (additional + 1)
    let stop := if additional + 1 < groups.length then spent.getLast?.map Prod.fst else none
    regionPage order groups staged additional limit bytes base side image cursor =
      eval order (.ranked base side stop) image cursor limit bytes (staged ++ spent.flatMap Prod.snd) := by
  simp only [regionPage, ranked_eval]

theorem region_controls :
    let page := fun groups => regionPage positionOrder groups [9] 0 2 4 0 0
      (fun n => if n = 9 then 5 else 1) (fun _ => 1)
    page [(3, []), (8, [7])] = some ([], some 3) ∧
    page [(3, [])] = none ∧
    page [(3, [1,2]), (8, [])] = some ([1,2], some 3) ∧
    page [(3, [1,2,3]), (8, [])] = some ([1,2], some 2) := by cbv

/-- Non-strict ordered work counts drained suffix/place groups, including
misses. Only an actual pending head permits a work continuation. -/
theorem ordered_work_stop (spent : List (α × List α)) (pending : List (List α)) :
    (if (RTDB.Repr.Heap.heads pending).isEmpty then none else spent.getLast?.map Prod.fst) =
      (if pending.flatten.isEmpty then none else spent.getLast?.map Prod.fst) := by
  by_cases empty : pending.flatten = []
  · have noHead : RTDB.Repr.Heap.heads pending = [] := by
      cases h : RTDB.Repr.Heap.heads pending with
      | nil => rfl
      | cons x xs => exact False.elim ((ordered_pending pending).mp (by simp [h]) empty)
    simp [empty, noHead]
  · have head := (ordered_pending pending).mpr empty
    simp [List.isEmpty_iff, head, empty]

theorem ordered_ties :
    let order := byKey (byKey positionOrder)
    let key := fun (suffix place : Int) (start : Nat) => (-suffix, place, start)
    let a := key 4 1 1
    let b := key 4 1 2
    let c := key 4 2 0
    let d := key 3 0 0
    observePage (fun x => decide (x ≠ b)) (fun _ => 1) (fun _ => 1) 1 8
      (mergeStreams order [[c,d], [a,b]]) = some ([a], some a, [a,b,c]) := by cbv

/-- Partitioned SQL seeks the first interval whose end reaches the key.
Merged ranges have strictly separated closed endpoints. -/
theorem spatial_interval (key : Nat) (ranges : List (Nat × Nat))
    (separated : ranges.Pairwise (fun a b => a.2 < b.1)) :
    ((ranges.dropWhile (fun r => decide (r.2 < key))).head?.any
      (fun r => decide (r.1 ≤ key))) =
      ranges.any (fun r => decide (r.1 ≤ key ∧ key ≤ r.2)) := by
  induction ranges with
  | nil => rfl
  | cons r rs ih =>
    obtain ⟨later, tail⟩ := List.pairwise_cons.mp separated
    by_cases before : r.2 < key
    · simp [List.dropWhile, before, Nat.not_le.mpr before, ih tail]
    · have reaches := Nat.le_of_not_lt before
      have miss : rs.any (fun s => decide (s.1 ≤ key ∧ key ≤ s.2)) = false := by
        apply Bool.eq_false_iff.mpr
        intro hit
        obtain ⟨s, member, inside⟩ := List.any_eq_true.mp hit
        exact (Nat.not_le_of_lt (Nat.lt_of_le_of_lt reaches (later s member)))
          (of_decide_eq_true inside).1
      rw [List.any_cons, miss]
      simp [List.dropWhile, before, reaches]

/-- After sorting, the last output interval is the only mutable one.
The geometry producer uses nonnegative class keys strictly below i64::MAX. -/
def mergeSpatial (last : Nat × Nat) : List (Nat × Nat) → List (Nat × Nat)
  | [] => [last]
  | r :: rs =>
    if r.1 ≤ last.2 + 1 then mergeSpatial (last.1, max last.2 r.2) rs
    else last :: mergeSpatial r rs

private theorem mergeSpatial_spec (key : Nat) (last : Nat × Nat) (rest : List (Nat × Nat))
    (sorted : (last :: rest).Pairwise (fun a b => a.1 ≤ b.1)) :
    let out := mergeSpatial last rest
    let hit := fun r : Nat × Nat => decide (r.1 ≤ key ∧ key ≤ r.2)
    (∀ r ∈ out, last.1 ≤ r.1) ∧ out.Pairwise (fun a b => a.2 < b.1) ∧
      out.any hit = (last :: rest).any hit := by
  induction rest generalizing last with
  | nil => simp [mergeSpatial]
  | cons r rs ih =>
    obtain ⟨first, tail⟩ := List.pairwise_cons.mp sorted
    have starts := first r (by simp)
    dsimp only
    rw [mergeSpatial]
    split
    · rename_i adjacent
      obtain ⟨lower, separated, same⟩ := ih (last.1, max last.2 r.2)
        (List.pairwise_cons.mpr ⟨fun x hx => first x (by simp [hx]), (List.pairwise_cons.mp tail).2⟩)
      refine ⟨lower, separated, ?_⟩
      rw [same]
      apply Bool.eq_iff_iff.mpr
      have union : (last.1 ≤ key ∧ key ≤ max last.2 r.2) ↔
          (last.1 ≤ key ∧ key ≤ last.2) ∨ (r.1 ≤ key ∧ key ≤ r.2) := by omega
      simp only [List.any_cons, Bool.or_eq_true, decide_eq_true_eq, union, or_assoc]
    · rename_i gap
      obtain ⟨lower, separated, same⟩ := ih r tail
      refine ⟨?_, List.pairwise_cons.mpr ⟨?_, separated⟩, ?_⟩
      · intro x member
        rcases List.mem_cons.mp member with eq | later
        · subst x
          exact Nat.le_refl _
        · exact Nat.le_trans starts (lower x later)
      · intro x member
        have := lower x member
        omega
      · simp only [List.any_cons] at same ⊢
        rw [same]

/-- Every emitted ancestor singleton and descendant span survives the
same merge and partition search, including adjacent class intervals. -/
theorem spatial_merge_seek (key : Nat) (last : Nat × Nat) (rest raw : List (Nat × Nat))
    (perm : raw.Perm (last :: rest))
    (sorted : (last :: rest).Pairwise (fun a b => a.1 ≤ b.1)) :
    (((mergeSpatial last rest).dropWhile (fun r => decide (r.2 < key))).head?.any
      (fun r => decide (r.1 ≤ key))) = true ↔
      ∃ r ∈ raw, r.1 ≤ key ∧ key ≤ r.2 := by
  obtain ⟨_, separated, same⟩ := mergeSpatial_spec key last rest sorted
  rw [spatial_interval key _ separated, same, List.any_eq_true]
  simp only [perm.mem_iff, decide_eq_true_eq]

/-- The non-disjoint topology evaluator resolves empty operands before
the nonempty matrix. Only equality accepts a pair of empty shapes. -/
def spatialMatch (equals emptyRegion emptyRow matrix : Bool) : Bool :=
  if emptyRow || emptyRegion then equals && emptyRow && emptyRegion else matrix

/-- A missing query cover scans the place. Only equality seeks the
empty class for an empty region. All other intervals include both ends. -/
def spatialSeek (emptyKey : Nat) (equals emptyRegion : Bool)
    (ranges : Option (List (Nat × Nat))) (key : Nat) : Bool :=
  match ranges with
  | none => true
  | some cells =>
    if emptyRegion then equals && key == emptyKey
    else cells.any (fun r => decide (r.1 ≤ key ∧ key ≤ r.2))

/-- The nonempty cover producer refuses an empty list. A refusal
uses the residual prefix. Class bases are the shifted accuracy tags. -/
def spatialKeys (emptyKey base : Nat) (empty : Bool) (cells : Option (Nat × List Nat)) :=
  if empty then some [emptyKey]
  else cells.map (fun p => (p.1 :: p.2).map (base + ·))

def spatialRanges (cells : List (Nat × Nat × Nat)) :=
  cells.map (fun c => (c.1 + c.2.1, c.1 + c.2.2))

/-- The geometry kernel supplies cell contact before class encoding,
independently of the signed visibility fold. For a coarser shape cell
the query emits its ancestor singleton. Empty equality needs no contact. -/
theorem spatial_nomination (t : Int) (owns : NativeEdit α → Bool) (mask : List Nat)
    (newest : List (NativeEdit α)) (emptyKey : Nat) (equals emptyRegion : Bool)
    (ranges : Option (List (Nat × Nat × Nat))) (empty matchesArea : α → Bool)
    (base : α → Nat) (keys : α → Option (Nat × List Nat))
    (geometry : ∀ d p cells, matchesArea d = true → empty d = false → emptyRegion = false →
      keys d = some p → ranges = some cells →
      ∃ lo hi leaf : Nat, leaf ∈ p.1 :: p.2 ∧ (base d, lo, hi) ∈ cells ∧
        lo ≤ leaf ∧ leaf ≤ hi) :
    let rows := (RTDB.Read.VisibleWindow.show_ newest t).toList.flatMap assertedAt
    let cover := fun d => spatialKeys emptyKey (base d) (empty d) (keys d)
    let sought := spatialSeek emptyKey equals emptyRegion (ranges.map spatialRanges)
    let posts := fun d => ((cover d).map (fun ks => ks.any sought)).getD true
    SearchVisibility.Covers rows (fun x => !mask.contains x.1 && spatialMatch equals emptyRegion (empty x.2) (matchesArea x.2))
      (fun x => nativeHit t owns mask x.1 posts newest) := by
  dsimp only
  apply (SearchVisibility.filter_exact_iff _ _ _).mp
  refine spatial_refinement t owns mask newest
    (fun d => spatialKeys emptyKey (base d) (empty d) (keys d))
    (spatialSeek emptyKey equals emptyRegion (ranges.map spatialRanges))
    (fun d => spatialMatch equals emptyRegion (empty d) (matchesArea d)) ?_
  intro d ks projected hit
  cases h : empty d with
  | true =>
    have eq : [emptyKey] = ks := by simpa [spatialKeys, h] using projected
    subst ks
    refine ⟨emptyKey, by simp, ?_⟩
    simp [spatialMatch, h] at hit
    cases ranges <;> simp [spatialSeek, hit.1, hit.2]
  | false =>
    have region : emptyRegion = false := by
      cases e : emptyRegion with
      | false => rfl
      | true => simp [spatialMatch, h, e] at hit
    have matrix : matchesArea d = true := by simpa [spatialMatch, h, region] using hit
    cases posted : keys d with
    | none => simp [spatialKeys, h, posted] at projected
    | some p =>
      have eq : (p.1 :: p.2).map (base d + ·) = ks := by
        simpa [spatialKeys, h, posted] using projected
      subst ks
      cases query : ranges with
      | none => exact ⟨base d + p.1, by simp, rfl⟩
      | some cells =>
        obtain ⟨lo, hi, leaf, member, range, lower, upper⟩ :=
          geometry d p cells matrix h region posted query
        refine ⟨base d + leaf, List.mem_map.mpr ⟨leaf, member, rfl⟩, ?_⟩
        rw [region]
        change (spatialRanges cells).any
          (fun r => decide (r.1 ≤ base d + leaf ∧ base d + leaf ≤ r.2)) = true
        refine List.any_eq_true.mpr ⟨(base d + lo, base d + hi), ?_, ?_⟩
        · exact List.mem_map.mpr ⟨(base d, lo, hi), range, rfl⟩
        · exact decide_eq_true ⟨Nat.add_le_add_left lower (base d), Nat.add_le_add_left upper (base d)⟩

/-- Count residual occurrences in order, even when two slots have the same
value. Strict winners form an initial segment under any lawful tie order. -/
theorem strict_occurrence_prefix (opened strict : α → Bool) (count : Nat) (ordered : List α)
    (sorted : ordered.Pairwise (fun a b => strict b = true → strict a = true))
    (covered : SearchVisibility.Covers ordered strict opened)
    (enough : count ≤ (ordered.filter strict).length) :
    (ordered.filter opened).take count = ordered.take count := by
  induction count generalizing ordered with
  | zero => rfl
  | succ n ih =>
    cases ordered with
    | nil => simp at enough
    | cons x xs =>
      obtain ⟨first, tail⟩ := List.pairwise_cons.mp sorted
      have wins : strict x = true := by
        apply Classical.byContradiction
        intro miss
        have none : xs.filter strict = [] := by
          apply List.filter_eq_nil_iff.mpr
          intro y member
          exact fun hit => miss (first y member hit)
        simp [miss, none] at enough
      have present := covered x (by simp) wins
      simp [wins] at enough
      have rest := ih xs tail (fun y member => covered y (by simp [member])) enough
      simp [present, rest]

/-- The previous full heap supplies n witnesses at or before its worst
occurrence. A worker can skip a later occurrence before cutting its run.
For an exact single key, equal new rows have later input ordinals. -/
theorem worker_page_with_cutoff {β : Type} (order : Order α) (project : α → β)
    (offset fetch : Nat) (runs : List (List α)) (input survivors : List α)
    (keep : α → Bool) (worst : α)
    (enough : offset + fetch ≤ (input.filter (fun x => order.le x worst)).length)
    (reject : ∀ x ∈ input, keep x = false → order.le x worst = false)
    (covered : runs.flatten.Perm (input.filter keep))
    (returned : survivors.Perm
      (((runs.map fun run => run.mergeSort order.le).map (List.take (offset + fetch))).flatten)) :
    (((survivors.mergeSort order.le).take (offset + fetch)).drop offset).map project =
      (((input.mergeSort order.le).take (offset + fetch)).drop offset).map project := by
  rw [worker_page order project offset fetch runs (input.filter keep) survivors covered returned]
  have perm := List.mergeSort_perm input order.le
  have sorted := List.pairwise_mergeSort order.trans order.total input
  have filtered : (input.filter keep).mergeSort order.le =
      (input.mergeSort order.le).filter keep := by
    apply List.Perm.eq_of_pairwise (le := fun a b => order.le a b = true)
    · exact fun a b _ _ => order.antisymm a b
    · exact List.pairwise_mergeSort order.trans order.total _
    · exact List.Pairwise.filter keep sorted
    · exact (List.mergeSort_perm _ _).trans (perm.filter keep).symm
  have prefixEq := strict_occurrence_prefix keep (fun x => order.le x worst)
    (offset + fetch) (input.mergeSort order.le)
    (sorted.imp (fun {a b} before => order.trans a b worst before))
    (by
      intro x member before
      cases h : keep x with
      | true => rfl
      | false => exact absurd before (by simp [reject x (perm.mem_iff.mp member) h]))
    (by rw [(perm.filter (fun x => order.le x worst)).length_eq]; exact enough)
  rw [filtered, prefixEq]

/-- Count only opened scores strictly better than the first unopened
bound. Full keys may order equal distances arbitrarily. -/
theorem sql_vector_prefix (distance : α → Nat) (opened : α → Bool)
    (bound count : Nat) (ordered : List α)
    (sorted : ordered.Pairwise (fun a b => distance a ≤ distance b))
    (lower : ∀ x ∈ ordered, opened x = false → bound ≤ distance x)
    (enough : count ≤ (ordered.filter (fun x => opened x && decide (distance x < bound))).length) :
    (ordered.filter opened).take count = ordered.take count := by
  let strict := fun x => decide (distance x < bound)
  have covered : SearchVisibility.Covers ordered strict opened := by
    intro x member wins
    cases seen : opened x with
    | true => rfl
    | false => exact False.elim ((Nat.not_le_of_lt (of_decide_eq_true wins)) (lower x member seen))
  refine strict_occurrence_prefix opened strict count ordered ?_ covered ?_
  · exact sorted.imp fun {a b} earlier wins =>
      decide_eq_true (Nat.lt_of_le_of_lt earlier (of_decide_eq_true wins))
  · rw [← (SearchVisibility.filter_exact_iff _ _ _).mpr covered, List.filter_filter]
    simpa only [strict, Bool.and_comm] using enough

theorem vector_omission_controls :
    let nearest := vectorKey 0 9 1 0 1 0
    let tie := vectorKey 1 2 1 0 1 0
    let later := vectorKey 1 3 1 0 1 0
    let rank := fun (xs : List HitKey) => (xs.mergeSort hitOrder.le).take 2
    rank [later, nearest] = [nearest, later] ∧
    rank [later, nearest, tie] = [nearest, tie] ∧
    rank [later, tie] = [tie, later] ∧
    spatialSeek 10 true true (some []) 10 = true ∧
    spatialSeek 10 false true (some []) 10 = false ∧
    spatialSeek 10 true false (some []) 10 = false := by cbv

/-- The issued IDs can agree through the certified distance prefix
even though an omitted tie changes the next page. -/
theorem recall_is_not_exact :
    let a := vectorKey 0 1 1 0 1 0
    let b := vectorKey 1 4 1 0 1 0
    let c := vectorKey 1 3 1 0 1 0
    let page := fun xs => eval hitOrder (.ranked 0 0 none) (fun _ => 1) (fun _ => 1) 1 4 xs
    page [a,b] = page [a,b,c] ∧
    page (afterPosition hitOrder (some a) [a,b]) ≠
      page (afterPosition hitOrder (some a) [a,b,c]) := by
  cbv
  simp

theorem charged_controls :
    let charge := fun x : Nat => if x = 4 then 8 else 3
    let keep := retainBest positionOrder charge 3 5
    keep [1,2,4] = [1,2] ∧ keep [4,2,1] = [1,2] ∧
    eval positionOrder (.ranked 1 0 none) charge (fun _ => 1) 1 4 [1] = some ([1], none) ∧
    eval positionOrder (.ranked 1 0 none) charge (fun _ => 1) 1 4 [1,4] = none := by cbv

theorem ranked_controls :
    eval positionOrder (.ranked 1 0 none) (fun _ => 2) (fun _ => 1) 3 4 [3,1,2] =
      some ([1], some 1) ∧
    eval positionOrder (.ranked 1 0 (some 2)) (fun _ => 4) (fun _ => 1) 3 4 [3] =
      some ([], some 2) ∧
    eval positionOrder (.ranked 1 0 (some 2)) (fun _ => 4) (fun _ => 1) 3 4 [1] =
      none := by cbv

/-- A held run cannot disappear during the owner merge.
This includes an empty run and a run entirely removed by the mask.
The latter two still carry the selection obligation. -/
theorem owner_to_page (cut : Nat) (load : Nat → Option (Nat × List (List α)))
    (owners : List Nat) (runs : List (List α)) (opened : openOwners cut load owners = some runs)
    (order : Order α) (masked edited admit : α → Bool) (staged : List α)
    (image cursor : α → Nat) (limit bytes : Nat) :
    (∀ owner ∈ owners, ∃ localRuns, load owner = some (cut, localRuns) ∧
      ∀ run ∈ localRuns, run.filter (fun x => !(masked x || edited x)) ∈
        admittedRuns masked edited staged runs) ∧
    (observePage admit image cursor limit bytes
        (mergeStreams order ((admittedRuns masked edited staged runs).map
          fun run => run.mergeSort order.le))).map (fun p => (p.1, p.2.1)) =
      eval order (.ordered admit) image cursor limit bytes
        (staged ++ runs.flatten.filter (fun x => !(masked x || edited x))) := by
  refine ⟨?_, ordered_eval order masked edited admit staged runs image cursor limit bytes⟩
  intro owner mem
  obtain ⟨localRuns, found, incl⟩ := (every_owner cut load owners runs opened).2 owner mem
  refine ⟨localRuns, found, fun run member => ?_⟩
  exact List.mem_cons_of_mem _ (List.mem_map.mpr ⟨run, incl run member, rfl⟩)

theorem exclusion_controls :
    observePage (· != 2) (fun _ => 2) (fun _ => 1) 1 20 [1,2,3,4] =
      some ([1], some 1, [1,2,3]) ∧
    observePage (· != 2) (fun _ => 2) (fun _ => 1) 4 4 [1,2,3,4] =
      some ([1], some 1, [1,2,3]) ∧
    observePage (fun _ => true) (fun _ => 2) (fun _ => 1) 4 2 [1] = none := by decide

theorem coverage_controls :
    fileRuns 5 none [1,2] (fun i => if i = 1 then some [4] else none) (some [[1,4]]) =
      some [[1,4]] ∧
    openOwners 9 (fun i => if i = 1 then some (9, [[4]]) else none) [1,2] = none ∧
    openOwners 9 (fun _ => some (8, ([[]] : List (List Nat)))) [1] = none ∧
    admittedRuns (· == 1) (· == 2) [5] [[1,2,3]] = [[5],[3]] := by decide

/-- The selected domain precedes masking. A failed or missing opening
cannot be replaced by an empty run, even when every answer is hidden. -/
theorem held_native_pages {Doc : Type} (placed : Bool)
    (cut : Nat) (windows : List Nat) (head : Option (Nat × (Nat → Option (List (List Doc)))))
    (runs : List (List Doc)) (opened : openHeld placed cut windows head = some runs)
    (masked edited residual : Doc → Bool) (staged : List Doc)
    (position : List Doc → Doc → α) (order : Order α) (after : Option α)
    (image cursor : α → Nat) (base side limit bytes : Nat) (stop : Option α) :
    let corpus := (admittedRuns masked edited staged runs).flatten
    let hits := afterPosition order after ((corpus.filter residual).map (position corpus))
    (placed = false ∧
      ∃ read, head = some (cut, read) ∧ ∃ parts, windows.mapM read = some parts ∧ parts.flatten = runs) ∧
    finishCharged order image cursor base side limit bytes stop
      (popWorst image limit (bytes - base) (retainBest order image limit (bytes - base) hits).reverse none) =
      eval order (.ranked base side stop) image cursor limit bytes hits := by
  refine ⟨held_domain placed cut windows head runs opened, ?_⟩
  simp only [heap_frontier, eval, finishRanked]

/-- Per posting, derive the hit stream from both signs and the pinned
timeline, including a retracted last piece. A scorer chooses one key for
each passing piece. It cannot supply an arbitrary list of winners. -/
theorem signed_heap_page {Doc Event : Type} (advance : List Doc → Event → List Doc)
    (owns : Event → Bool) (eligible edited residual : Doc → Bool) (events : List Event)
    (position : Doc → α) (order : Order α) (after : Option α) (image cursor : α → Nat)
    (base side limit bytes : Nat) (stop : Option α) :
    let admit := fun x => eligible x && !edited x
    let signs := outputSigns advance owns (fun x => if admit x then 1 else 0) [] events
    let net := weight Prod.snd (signs.filter Prod.fst) + weight Prod.snd (signs.filter (fun x => !x.1))
    let pieces := (events.foldl advance []).filter admit
    let hits := RTDB.Read.Visibility.maskedRows residual position (if 0 < net then pieces else [])
    finishCharged order image cursor base side limit bytes stop
      (popWorst image limit (bytes - base)
        (retainBest order image limit (bytes - base) (afterPosition order after hits)).reverse none) =
      eval order (.ranked base side stop) image cursor limit bytes
        (afterPosition order after ((pieces.filter residual).map position)) := by
  have hydrate := output_hydration advance owns eligible edited residual position events
  dsimp only at hydrate ⊢
  simp only [hydrate, heap_frontier, eval, finishRanked]

/-- The encoder is the boundary to prost. Its entire output is measured
after evidence attachment. There is no wire cursor on failure. -/
def encodedPage {Page : Type} (encode : Page → List UInt8) (cap : Nat)
    (answer : Option Page) : Option Page :=
  answer.bind fun page => if (encode page).length ≤ cap then some page else none

theorem encoded_delivery {Page : Type} (encode : Page → List UInt8) (cap : Nat)
    (answer : Option Page) (page : Page) :
    encodedPage encode cap answer = some page ↔ answer = some page ∧ (encode page).length ≤ cap := by
  cases answer with
  | none => simp [encodedPage]
  | some value =>
    by_cases same : value = page
    · subst value
      by_cases fits : (encode page).length ≤ cap <;> simp [encodedPage, fits]
    · by_cases fits : (encode value).length ≤ cap <;> simp [encodedPage, fits, same]

/-- The selected width pays for the very cursor that is delivered.
The last wire gate additionally measures all evidence in the encoding,
against the transport ceiling, independently of the logical page budget. -/
theorem charged_delivery (order : Order α) (image cursor : α → Nat)
    (base side limit bytes transport : Nat) (stop : Option α) (kept : List α × Option α)
    (encode : List α × Option α → List UInt8) (page : List α × Option α)
    (sent : encodedPage encode transport
      (finishCharged order image cursor base side limit bytes stop kept) = some page) :
    base + side + (page.1.map image).sum + (page.2.map cursor).getD 0 ≤ bytes ∧
      (encode page).length ≤ transport := by
  obtain ⟨selected, wire⟩ := (encoded_delivery _ _ _ _).mp sent
  refine ⟨?_, wire⟩
  let eligible := kept.1.filter (fun x => stop.all (order.le x))
  let truncated := kept.2.any (fun x => stop.all (order.le x))
  let position := fun n => if n < eligible.length ∨ truncated then (eligible.take n).getLast? else stop
  let fits := fun n =>
    decide (base + side + ((eligible.take n).map image).sum + ((position n).map cursor).getD 0 ≤ bytes)
      && (n != 0 || (eligible.isEmpty && !truncated))
  let widths := (List.range (min limit eligible.length + 1)).reverse
  change (widths.find? fits).map (fun n => (eligible.take n, position n)) = some page at selected
  cases found : widths.find? fits with
  | none => simp [found] at selected
  | some n =>
    have same : (eligible.take n, position n) = page := by simpa [found] using selected
    rw [← same]
    have paid : fits n = true := List.find?_some found
    exact of_decide_eq_true (Bool.and_eq_true_iff.mp paid).1

theorem ordered_heap_page (runs : List (List Nat)) (drained : List Nat)
    (heap : RTDB.Repr.Heap.Drain id runs drained) (sorted : RTDB.Repr.Heap.ordered id runs)
    (admit : Nat → Bool) (image cursor : Nat → Nat) (limit bytes : Nat) :
    (observePage admit image cursor limit bytes drained).map (fun p => (p.1, p.2.1)) =
      eval positionOrder (.ordered admit) image cursor limit bytes runs.flatten := by
  have order := RTDB.Repr.Heap.drain_agrees_with_flatten_and_sort heap sorted
  simp only [List.map_id] at order
  simp only [eval, positionOrder, order]

/-- One visible assertion in the hot run. The pinned cold opening may
retract it, be empty, fail, or have the same assertion masked on both
signs. Only positive net multiplicity hydrates the nominated piece. -/
theorem signed_window_pages :
    let read := fun (mask : List Nat) (cold : Option (List (List (Nat × Int)))) =>
      (openHeld false 9 [0]
        (some (9, fun _ => cold.map (fun runs => [(2, 1)] :: runs)))).bind fun runs =>
        let hits := if 0 < weight (visibleSign mask) runs.flatten then [2] else []
        eval positionOrder (.ranked 0 0 none) (fun _ => 1) (fun _ => 1) 1 4 hits
    read [] (some [[]]) = some ([2], none) ∧
    read [] (some [[(2, -1)]]) = some ([], none) ∧
    read [2] (some [[]]) = some ([], none) ∧
    read [2] none = none ∧ read [] none = none := by cbv

theorem native_controls :
    let scores := fun (bits : List Nat) => bits.mapM nativeScore
    let early := textKey 4 2 3 1 9 0
    let late := textKey 4 2 3 2 8 0
    let image := fun x => if x = early then 9 else 1
    let page := fun hits => eval hitOrder (.ranked 0 0 none) image (fun _ => 1) 2 8 hits
    (scores [0, 0x7ff0000000000000]).map
      (fun xs => page (xs.map (fun (x : Nat) => textKey x 2 3 1 9 0))) = none ∧
    (scores [0, 0x8000000000000000]).map
      (fun xs => eval positionOrder (.ranked 0 0 none) (fun _ => 1) (fun _ => 1) 1 2 xs) =
      some (some ([0], some 0)) ∧
    page [late, early] = none ∧ page [early, late] = none ∧
    page [late] = some ([late], none) ∧
    popWorst image 2 8 [late, early] none = ([], some early) ∧
    eval hitOrder (.ranked 0 0 (some early)) (fun _ => 9) (fun _ => 1) 2 8 [late] =
      some ([], some early) ∧
    eval positionOrder (.ranked 1 0xffffffffffffffff none) id id 1 0xffffffffffffffff [] = none ∧
    encodedPage (fun n => List.replicate n 0) 3 (some 4) = none ∧
    encodedPage (fun n => List.replicate n 0) 4 (some 4) = some 4 := by cbv

/-- Inspect adjacent full keys up to and including the first excluded
position. The later suffix is never needed for this check. -/
def distinctFront (order : Order α) : List α → Option α → Bool
  | [], _ => true
  | x :: xs, extra =>
    (xs.head?.orElse (fun _ => extra)).all (fun y => !order.le y x) &&
      distinctFront order xs extra

private theorem next_strict (order : Order α) (front : List α) (last : α)
    (rest unseen : List α)
    (ok : distinctFront order (front ++ last :: rest) unseen.head? = true) :
    (rest ++ unseen).head?.all (fun x => !order.le x last) = true := by
  induction front with
  | nil =>
    simp only [List.nil_append, distinctFront, Bool.and_eq_true] at ok
    cases rest <;> exact ok.1
  | cons x xs ih =>
    rw [List.cons_append, distinctFront, Bool.and_eq_true] at ok
    exact ih ok.2

private theorem charged_split (image : α → Nat) (xs : List α) (n b : Nat) :
    ∃ tail, xs = (chargedPrefix image n b xs).1 ++ tail ∧
      (chargedPrefix image n b xs).2 = tail.head? := by
  induction xs generalizing n b with
  | nil => cases n <;> exact ⟨[], rfl, rfl⟩
  | cons x xs ih =>
    cases n with
    | zero => exact ⟨x :: xs, rfl, rfl⟩
    | succ n =>
      by_cases fits : image x ≤ b
      · obtain ⟨tail, split, first⟩ := ih n (b - image x)
        refine ⟨tail, ?_, ?_⟩
        · simp only [chargedPrefix, ite_eq_left fits, List.cons_append]
          exact congrArg (List.cons x) split
        · simpa only [chargedPrefix, ite_eq_left fits] using first
      · exact ⟨x :: xs, by simp [chargedPrefix, fits], by simp [chargedPrefix, fits]⟩

/-- Probe evidence comes from the charged window of qualifying occurrences
in full key order. Losing a hit to the byte frontier cannot buy recall.
The conclusion is only about the requested prefix, not its suffix. -/
theorem retained_vector_prefix (distance image : α → Nat) (opened : α → Bool)
    (required limit bytes : Nat) (ordered : List α)
    (first : Nat × List α) (rest : List (Nat × List α))
    (sorted : ordered.Pairwise (fun a b => distance a ≤ distance b))
    (probe : (first :: rest).Pairwise (fun a b => a.1 ≤ b.1))
    (sound : ∀ cell ∈ first :: rest, ∀ x ∈ cell.2, cell.1 ≤ distance x)
    (unseen : ∀ x ∈ ordered, opened x = false → ∃ cell ∈ first :: rest, x ∈ cell.2)
    (enough : required ≤ ((chargedPrefix image limit bytes (ordered.filter opened)).1.filter
      (fun x => decide (distance x < first.1))).length) :
    (chargedPrefix image limit bytes (ordered.filter opened)).1.take required =
      ordered.take required := by
  let strict := fun x => decide (distance x < first.1)
  let kept := (chargedPrefix image limit bytes (ordered.filter opened)).1
  obtain ⟨tail, split, _⟩ := charged_split image (ordered.filter opened) limit bytes
  change ordered.filter opened = kept ++ tail at split
  change required ≤ (kept.filter strict).length at enough
  have full : required ≤ ((ordered.filter opened).filter strict).length := by
    rw [split, List.filter_append, List.length_append]
    exact Nat.le_trans enough (Nat.le_add_right _ _)
  have lower : ∀ x ∈ ordered, opened x = false → first.1 ≤ distance x := by
    intro x member missing
    obtain ⟨cell, pending, entry⟩ := unseen x member missing
    apply Nat.le_trans _ (sound cell pending x entry)
    rcases List.mem_cons.mp pending with eq | later
    · subst cell
      exact Nat.le_refl _
    · exact (List.pairwise_cons.mp probe).1 cell later
  have prefixEq := sql_vector_prefix distance opened first.1 required ordered sorted lower
    (by simpa only [List.filter_filter, strict, Bool.and_comm] using full)
  rw [split, List.take_append_of_le_length (Nat.le_trans enough (List.length_filter_le strict kept))] at prefixEq
  exact prefixEq

/-- For a positive significand times the window size, rounding up
requires no floating product. The divisor is the binary scale. -/
theorem recall_hits_iff (numerator scale hits : Nat)
    (positive : 0 < numerator) (valid : 0 < scale) :
    (numerator - 1) / scale + 1 ≤ hits ↔ numerator ≤ hits * scale := by
  change (numerator - 1) / scale < hits ↔ numerator ≤ hits * scale
  rw [Nat.div_lt_iff_lt_mul valid]
  omega

/-- Node::route partitions by the strict right-branch comparison.
Node::probe visits both children, raising the inherited bound only
on the opposite side. The numeric split estimate remains external. -/
inductive ProbeLeaves (distance : α → Nat) :
    List α → Nat → List (Nat × List α) → Prop where
  | leaf (rows : List α) (bound : Nat) : ProbeLeaves distance rows bound [(bound, rows)]
  | split (rows : List α) (bound left right : Nat) (upper : α → Bool)
      (ls rs : List (Nat × List α))
      (estimate : ∀ x ∈ rows, (if upper x then right else left) ≤ distance x)
      (lo : ProbeLeaves distance (rows.filter fun x => !upper x) (max bound left) ls)
      (hi : ProbeLeaves distance (rows.filter upper) (max bound right) rs) :
      ProbeLeaves distance rows bound (ls ++ rs)

theorem ProbeLeaves.covers {distance : α → Nat} {rows : List α} {bound : Nat}
    {cells : List (Nat × List α)} (walk : ProbeLeaves distance rows bound cells)
    (prior : ∀ x ∈ rows, bound ≤ distance x) :
    (∀ x ∈ rows, ∃ cell ∈ cells, x ∈ cell.2) ∧
    (∀ cell ∈ cells, ∀ x ∈ cell.2, cell.1 ≤ distance x) := by
  induction walk with
  | leaf rows bound =>
    constructor
    · intro x hx
      exact ⟨(bound, rows), by simp, hx⟩
    · intro cell member
      have eq := List.mem_singleton.mp member
      subst cell
      exact prior
  | split rows bound left right upper ls rs estimate lo hi ihl ihr =>
    obtain ⟨lc, lb⟩ := ihl (by
      intro x hx
      obtain ⟨mem, side⟩ := List.mem_filter.mp hx
      have low : upper x = false := by simpa using side
      have localBound := estimate x mem
      simp [low] at localBound
      exact Nat.max_le.mpr ⟨prior x mem, localBound⟩)
    obtain ⟨rc, rb⟩ := ihr (by
      intro x hx
      obtain ⟨mem, side⟩ := List.mem_filter.mp hx
      have localBound := estimate x mem
      simp [side] at localBound
      exact Nat.max_le.mpr ⟨prior x mem, localBound⟩)
    constructor
    · intro x mem
      cases side : upper x with
      | false =>
        obtain ⟨c, hc, entry⟩ := lc x (by simp [mem, side])
        exact ⟨c, List.mem_append.mpr (.inl hc), entry⟩
      | true =>
        obtain ⟨c, hc, entry⟩ := rc x (by simp [mem, side])
        exact ⟨c, List.mem_append.mpr (.inr hc), entry⟩
    · intro c hc
      exact (List.mem_append.mp hc).elim (lb c) (rb c)

/-- A traversal cannot manufacture extra witnesses, even in a leaf
disconnected from the probe's own branch. -/
theorem ProbeLeaves.source {distance : α → Nat} {rows : List α} {bound : Nat}
    {cells : List (Nat × List α)} (walk : ProbeLeaves distance rows bound cells) :
    ∀ cell ∈ cells, ∀ x ∈ cell.2, x ∈ rows := by
  induction walk with
  | leaf rows bound =>
    intro cell member
    obtain rfl := List.mem_singleton.mp member
    exact fun _ hx => hx
  | split rows bound left right upper ls rs estimate lo hi ihl ihr =>
    intro cell member x hx
    rcases List.mem_append.mp member with l | r
    · exact (List.mem_filter.mp (ihl cell l x hx)).1
    · exact (List.mem_filter.mp (ihr cell r x hx)).1

/-- The current probe order supplies the frontier. Rounding toward
zero can only weaken this nonnegative lower bound. -/
theorem current_probe_frontier (first : Nat × List α) (rest : List (Nat × List α))
    (slack : Nat) (sorted : (first :: rest).Pairwise (fun a b => a.1 ≤ b.1)) :
    ∀ cell ∈ first :: rest, first.1 - slack ≤ cell.1 := by
  intro cell member
  apply Nat.le_trans (Nat.sub_le _ _)
  rcases List.mem_cons.mp member with rfl | later
  · exact Nat.le_refl _
  · exact (List.pairwise_cons.mp sorted).1 cell later

/-- OrderedCandidates may improve a key later. Only the first insertion
can feed FirstPageRecall, even when an earlier place already owns the IID. -/
def firstStrict (iid distance : α → Nat) (bound : Nat) (seen : List Nat) : List α → List Nat
  | [] => []
  | x :: xs =>
    let tail := firstStrict iid distance bound (iid x :: seen) xs
    if iid x ∉ seen ∧ distance x < bound then iid x :: tail else tail

theorem first_strict_source (iid distance : α → Nat) (bound : Nat) (seen : List Nat) (xs : List α) :
    let wins := firstStrict iid distance bound seen xs
    wins.Nodup ∧ ∀ i ∈ wins, i ∉ seen ∧ ∃ x ∈ xs, iid x = i ∧ distance x < bound := by
  induction xs generalizing seen with
  | nil => simp [firstStrict]
  | cons x xs ih =>
    obtain ⟨unique, source⟩ := ih (iid x :: seen)
    have fresh : iid x ∉ firstStrict iid distance bound (iid x :: seen) xs :=
      fun h => (source _ h).1 (by simp)
    have later : ∀ i ∈ firstStrict iid distance bound (iid x :: seen) xs,
        i ∉ seen ∧ ∃ y ∈ x :: xs, iid y = i ∧ distance y < bound := by
      intro i member
      obtain ⟨absent, y, hy, hit⟩ := source i member
      exact ⟨fun old => absent (List.mem_cons_of_mem _ old), y, List.mem_cons_of_mem _ hy, hit⟩
    dsimp only [firstStrict]
    split
    · rename_i win
      refine ⟨List.nodup_cons.mpr ⟨fresh, unique⟩, ?_⟩
      intro i member
      rcases List.mem_cons.mp member with rfl | rest
      · exact ⟨win.1, x, by simp, rfl, win.2⟩
      · exact later i rest
    · exact ⟨unique, later⟩

/-- A changed schedule may use any lower bound common to its current
pending cells. Count distinct witnessed IIDs only inside the scan slice.
Resolution returns every occurrence of each nominated IID. -/
theorem scoped_probe_page {β : Type} (iid distance : α → Nat) (scope : Nat → Bool)
    (project : α → β) (offset fetch bound : Nat) (ordered : List α)
    (cells visited pending : List (Nat × List α)) (prior : List Nat)
    (sorted : ordered.Pairwise (fun a b => distance a ≤ distance b))
    (walk : ProbeLeaves distance ordered 0 cells)
    (schedule : cells.Perm (visited ++ pending))
    (frontier : ∀ cell ∈ pending, bound ≤ cell.1)
    (enough : offset + fetch ≤
      ((firstStrict iid distance bound prior (visited.flatMap Prod.snd)).filter scope).length) :
    let selected := ordered.filter fun x => scope (iid x)
    let opened := fun x => (visited.flatMap fun cell => cell.2.map iid).contains (iid x)
    (((selected.filter opened).take (offset + fetch)).drop offset).map project =
      ((selected.take (offset + fetch)).drop offset).map project := by
  intro selected opened
  have seen : ∀ cell ∈ visited, ∀ x ∈ cell.2, opened x = true := by
    intro cell hc x hx
    exact List.contains_iff_mem.mpr (List.mem_flatMap.mpr
      ⟨cell, hc, List.mem_map.mpr ⟨x, hx, rfl⟩⟩)
  have lower : ∀ x ∈ selected, opened x = false → bound ≤ distance x := by
    intro x hx miss
    obtain ⟨coverage, bounds⟩ := walk.covers (fun _ _ => Nat.zero_le _)
    obtain ⟨cell, hc, entry⟩ := coverage x (List.mem_filter.mp hx).1
    rcases List.mem_append.mp (schedule.mem_iff.mp hc) with done | later
    · have := seen cell done x entry
      simp [miss] at this
    · exact Nat.le_trans (frontier cell later) (bounds cell hc x entry)
  let hits := selected.filter fun x => opened x && decide (distance x < bound)
  let witnesses := firstStrict iid distance bound prior (visited.flatMap Prod.snd)
  obtain ⟨distinct, observed⟩ := first_strict_source iid distance bound prior (visited.flatMap Prod.snd)
  have subset : witnesses.filter scope ⊆ hits.map iid := by
    intro i member
    obtain ⟨witness, inside⟩ := List.mem_filter.mp member
    obtain ⟨_, x, entry, key, wins⟩ := observed i witness
    obtain ⟨cell, hc, hx⟩ := List.mem_flatMap.mp entry
    have source := walk.source cell (schedule.mem_iff.mpr (List.mem_append.mpr (.inl hc))) x hx
    exact List.mem_map.mpr ⟨x, List.mem_filter.mpr
      ⟨List.mem_filter.mpr ⟨source, by rw [key]; exact inside⟩,
       Bool.and_eq_true_iff.mpr ⟨seen cell hc x hx, decide_eq_true wins⟩⟩, key⟩
  have unique : (witnesses.filter scope).Nodup := distinct.sublist (by apply List.filter_sublist)
  have count := Nat.le_trans enough (unique.length_le_of_subset subset)
  rw [List.length_map] at count
  rw [sql_vector_prefix distance opened bound (offset + fetch) selected (sorted.filter _) lower count]

/-- The cover test runs only on a fresh in-scope IID. A miss leaves
the next posting eligible. This models successful reads and grants. -/
def spatialInsert (scope : Nat → Bool) (seen : List Nat) (entry : Nat × Bool) :=
  if scope entry.1 = true ∧ entry.1 ∉ seen ∧ entry.2 = true then entry.1 :: seen else seen

theorem spatial_insert_iff (scope : Nat → Bool) (entries : List (Nat × Bool))
    (seen : List Nat) (i : Nat) :
    i ∈ entries.foldl (spatialInsert scope) seen ↔
      i ∈ seen ∨ (scope i = true ∧ (i, true) ∈ entries) := by
  induction entries generalizing seen with
  | nil => simp
  | cons entry rest ih =>
    obtain ⟨j, hit⟩ := entry
    rw [List.foldl_cons, ih]
    by_cases same : i = j
    · subst j
      cases hit <;> cases h : scope i <;> by_cases prior : i ∈ seen <;>
        simp [spatialInsert, h, prior]
    · cases hit <;> cases h : scope j <;> by_cases prior : j ∈ seen <;>
        simp [spatialInsert, h, prior, same]

/-- A cover can nominate one IID many times in either traversal order.
The residual still runs over the original occurrences, including aliases. -/
theorem scoped_posting_projection {β : Type} (iid : α → Nat) (scope : Nat → Bool)
    (keep : α → Bool) (project : α → β) (rows : List α) (postings reordered : List (Nat × Bool))
    (slots : List Nat) (load : Nat → Option (Except RTDB.Core.Temporal.ReadFailure Unit))
    (schedule : postings.Perm reordered)
    (coverage : ∀ x ∈ rows, scope (iid x) = true → keep x = true → (iid x, true) ∈ postings) :
    let accepted := fun x => scope (iid x) && keep x
    let candidates := reordered.foldl (spatialInsert scope) []
    (SearchVisibility.slotsReady load slots).map (fun _ =>
      ((rows.filter fun x => candidates.contains (iid x)).filter accepted).map project) =
      .ok ((rows.filter accepted).map project) ↔ ∀ i ∈ slots, load i = some (.ok ()) := by
  intro accepted candidates
  have same : (rows.filter fun x => candidates.contains (iid x)).filter accepted =
      rows.filter accepted := by
    apply (SearchVisibility.filter_exact_iff _ _ _).mpr
    intro x hx pass
    obtain ⟨inside, hit⟩ := Bool.and_eq_true_iff.mp pass
    exact List.contains_iff_mem.mpr ((spatial_insert_iff scope reordered [] (iid x)).mpr
      (.inr ⟨inside, schedule.mem_iff.mp (coverage x hx inside hit)⟩))
  rw [same, ← SearchVisibility.slotsReady_iff load slots]
  cases SearchVisibility.slotsReady load slots <;> simp [Except.map]

theorem scoped_probe_controls :
    let inside := fun i : Nat => decide (2 ≤ i ∧ i ≤ 4)
    let rows := [1, 2, 2, 4]
    [(2, false), (2, true), (2, true), (1, true)].foldl (spatialInsert inside) [] = [2] ∧
    firstStrict Prod.fst Prod.snd 4 [3] [(2, 4), (2, 1), (3, 0), (4, 3)] = [4] ∧
    firstStrict Prod.fst Prod.snd 4 [3] [(2, 1), (2, 4), (3, 0), (4, 3)] = [2, 4] ∧
    firstStrict Prod.fst Prod.snd 0 [] [(2, 0)] = [] ∧
    ((rows.take 1).filter inside) = [] ∧
    (rows.filter inside).take 1 = [2] ∧
    ([1, 2, 2].filter inside).eraseDups.length = 1 ∧
    ((rows.filter inside).drop 1).take 1 = [2] ∧
    ([4, 2, 2].filter inside).eraseDups.length = 2 ∧
    (List.min? [7, 1]) = some 1 ∧
    (List.head? [7, 1]) = some 7 := by decide

/-- Empty pending lists discharge exclusion vacuously. A nonempty
suffix needs strict exclusion, even if a tie would fill the page. -/
theorem routed_vector_exact (distance : α → Nat) (opened : α → Bool)
    (ceiling : Nat) (ordered : List α) (cells visited pending : List (Nat × List α))
    (walk : ProbeLeaves distance ordered 0 cells)
    (schedule : cells.Perm (visited ++ pending))
    (joined : ∀ cell ∈ visited, ∀ x ∈ cell.2, opened x = true)
    (eligible : ∀ x ∈ ordered, distance x ≤ ceiling)
    (outside : ∀ cell ∈ pending, ceiling < cell.1) :
    ordered.filter opened = ordered := by
  obtain ⟨covers, bounds⟩ := walk.covers (fun _ _ => Nat.zero_le _)
  apply List.filter_eq_self.mpr
  intro x mem
  obtain ⟨cell, member, entry⟩ := covers x mem
  rcases List.mem_append.mp (schedule.mem_iff.mp member) with seen | later
  · exact joined cell seen x entry
  · exact False.elim ((Nat.not_le_of_lt (outside cell later))
      (Nat.le_trans (bounds cell member x entry) (eligible x mem)))

/-- A successful opened-cell join scores its qualifying occurrences.
Sorting and splitting the traversal leaves no unaccounted suffix.
Only the prefix paid for by the encoded recall fraction follows. -/
theorem routed_vector_prefix (distance image : α → Nat) (opened : α → Bool)
    (numerator scale limit bytes : Nat) (ordered : List α)
    (cells visited : List (Nat × List α)) (first : Nat × List α) (rest : List (Nat × List α))
    (positive : 0 < numerator) (valid : 0 < scale)
    (sorted : ordered.Pairwise (fun a b => distance a ≤ distance b))
    (walk : ProbeLeaves distance ordered 0 cells)
    (schedule : cells.Perm (visited ++ (first :: rest)))
    (probe : (first :: rest).Pairwise (fun a b => a.1 ≤ b.1))
    (joined : ∀ cell ∈ visited, ∀ x ∈ cell.2, opened x = true)
    (enough : numerator ≤ ((chargedPrefix image limit bytes (ordered.filter opened)).1.filter
      (fun x => decide (distance x < first.1))).length * scale) :
    (chargedPrefix image limit bytes (ordered.filter opened)).1.take ((numerator - 1) / scale + 1) =
      ordered.take ((numerator - 1) / scale + 1) := by
  obtain ⟨covers, bounds⟩ := walk.covers (fun _ _ => Nat.zero_le _)
  refine retained_vector_prefix distance image opened _ limit bytes ordered first rest sorted probe
    (fun cell hc => bounds cell (schedule.mem_iff.mpr (List.mem_append.mpr (.inr hc)))) ?_
    ((recall_hits_iff _ _ _ positive valid).mpr enough)
  intro x mem missing
  obtain ⟨cell, member, entry⟩ := covers x mem
  rcases List.mem_append.mp (schedule.mem_iff.mp member) with seen | pending
  · have := joined cell seen x entry
    simp [missing] at this
  · exact ⟨cell, pending, entry⟩

/-- No spatial work stop. Recover the exact charged prefix and continuation
from the actual successful width search, including late metadata. -/
private theorem issued_width (order : Order α) (image cursor : α → Nat)
    (base side limit bytes : Nat) (rows unseen : List α) (page : List α × Option α)
    (issued : finishCharged order image cursor base side limit bytes none
      (rows, unseen.head?) = some page) :
    ∃ n, page.1 = rows.take n ∧
      (if (rows.drop n ++ unseen).isEmpty then page.2 = none
       else ∃ last, page.2 = some last ∧ page.1.getLast? = some last) := by
  let position := fun n => if n < rows.length ∨ unseen.head?.isSome = true
    then (rows.take n).getLast? else none
  let fits := fun n =>
    decide (base + side + ((rows.take n).map image).sum + ((position n).map cursor).getD 0 ≤ bytes)
      && (n != 0 || (rows.isEmpty && !unseen.head?.isSome))
  let widths := (List.range (min limit rows.length + 1)).reverse
  have trivialCut : rows.filter (fun x => (none : Option α).all (order.le x)) = rows :=
    List.filter_eq_self.mpr fun _ _ => rfl
  have extra : unseen.head?.any (fun x => (none : Option α).all (order.le x)) =
      unseen.head?.isSome := by cases unseen <;> rfl
  simp only [finishCharged, trivialCut, extra] at issued
  change (widths.find? fits).map (fun n => (rows.take n, position n)) = some page at issued
  cases found : widths.find? fits with
  | none => simp [found] at issued
  | some n =>
    have same : (rows.take n, position n) = page := by simpa [found] using issued
    have progress := (Bool.and_eq_true_iff.mp (show fits n = true from List.find?_some found)).2
    have bound : n < min limit rows.length + 1 := by
      simpa only [widths, List.mem_reverse, List.mem_range] using List.mem_of_find?_eq_some found
    rw [← same]
    refine ⟨n, rfl, ?_⟩
    change if (rows.drop n ++ unseen).isEmpty then position n = none
      else ∃ last, position n = some last ∧ (rows.take n).getLast? = some last
    by_cases more : n < rows.length ∨ unseen.head?.isSome = true
    · have pending : rows.drop n ++ unseen ≠ [] := by
        intro h
        have gone : rows.drop n = [] := by
          cases e : rows.drop n with
          | nil => rfl
          | cons x xs => simp [e] at h
        have empty : unseen = [] := by simpa [gone] using h
        have full := List.drop_eq_nil_iff.mp gone
        rcases more with short | remains
        · omega
        · simp [empty] at remains
      rw [ite_eq_right (fun h => pending (List.isEmpty_iff.mp h))]
      have present : rows.take n ≠ [] := by
        intro empty
        cases rows with
        | nil =>
          have zero : n = 0 := by simp at bound; omega
          subst n
          cases unseen <;> simp at progress more
        | cons x xs =>
          cases n with
          | zero => simp at progress
          | succ n => simp at empty
      cases last : (rows.take n).getLast? with
      | none => exact False.elim (present (List.getLast?_eq_none_iff.mp last))
      | some x => exact ⟨x, by simp only [position, ite_eq_left more, last], rfl⟩
    · have full : rows.length ≤ n := Nat.le_of_not_gt (fun h => more (.inl h))
      have empty : unseen = [] := by
        cases unseen with
        | nil => rfl
        | cons y ys => exact False.elim (more (.inr rfl))
      have done : rows.drop n ++ unseen = [] := by simp [List.drop_eq_nil_iff.mpr full, empty]
      rw [ite_eq_left (List.isEmpty_iff.mpr done)]
      simp only [position, ite_eq_right more]

def checkedRanked (order : Order α) (image cursor : α → Nat)
    (base side limit bytes : Nat) (hits : List α) :=
  let kept := popWorst image limit (bytes - base)
    (retainBest order image limit (bytes - base) hits).reverse none
  if distinctFront order kept.1 kept.2 then
    finishCharged order image cursor base side limit bytes none kept
  else none

/-- The scan proves uniqueness only across the examined boundary.
Sortedness rules out a second occurrence deeper in the unopened suffix.
A terminal success delivers the entire selection, including zero hits. -/
theorem exact_emission (order : Order α) (image cursor : α → Nat)
    (base side limit bytes : Nat) (hits : List α) (page : List α × Option α)
    (issued : checkedRanked order image cursor base side limit bytes hits = some page) :
    match page.2 with
    | none => hits.mergeSort order.le = page.1
    | some last => page.1.getLast? = some last ∧
        ∃ tail, tail ≠ [] ∧ hits.mergeSort order.le = page.1 ++ tail ∧
          afterPosition order (some last) (hits.mergeSort order.le) = tail := by
  simp only [checkedRanked, heap_frontier] at issued
  obtain ⟨unseen, whole, first⟩ := charged_split image (hits.mergeSort order.le) limit (bytes - base)
  let rows := (chargedPrefix image limit (bytes - base) (hits.mergeSort order.le)).1
  have kept : chargedPrefix image limit (bytes - base) (hits.mergeSort order.le) =
      (rows, unseen.head?) := Prod.ext rfl first
  rw [kept] at issued
  split at issued
  next distinct =>
    obtain ⟨n, selected, status⟩ := issued_width _ _ _ _ _ _ _ _ _ _ issued
    have splitRows : rows = page.1 ++ rows.drop n := by rw [selected, List.take_append_drop]
    have splitAll : hits.mergeSort order.le = page.1 ++ (rows.drop n ++ unseen) := by
      rw [← List.append_assoc, ← splitRows]
      exact whole
    split at status
    next empty =>
      have done : rows.drop n ++ unseen = [] := List.isEmpty_iff.mp empty
      rw [status]
      simpa [done] using splitAll
    next pending =>
      obtain ⟨last, cursorAt, delivered⟩ := status
      rw [cursorAt]
      refine ⟨delivered, rows.drop n ++ unseen, ?_, splitAll, ?_⟩
      · intro empty
        simp [empty] at pending
      obtain ⟨front, ending⟩ := List.getLast?_eq_some_iff.mp delivered
      have localSplit : rows = front ++ last :: rows.drop n := by
        simpa [ending, List.append_assoc] using splitRows
      have strict := next_strict order front last (rows.drop n) unseen
        (by rw [← localSplit]; exact distinct)
      have allSplit : hits.mergeSort order.le = front ++ last :: (rows.drop n ++ unseen) := by
        simpa [ending, List.append_assoc] using splitAll
      apply resume_tail order hits front _ last allSplit
      have sorted := List.pairwise_mergeSort order.trans order.total hits
      rw [allSplit] at sorted
      have suffix := (List.pairwise_cons.mp (List.pairwise_append.mp sorted).2.1).2
      generalize rows.drop n ++ unseen = tail at strict suffix ⊢
      cases tail with
      | nil => simp
      | cons x xs =>
        intro member
        have le : order.le x last = true := by
          rcases List.mem_cons.mp member with same | later
          · subst x
            simpa using order.total last last
          · exact (List.pairwise_cons.mp suffix).1 last later
        simp [le] at strict
  next => contradiction

/-- Each opened group is the complete timeline for one nominated
version. Signs come from the physical splice, with the version and edit
masks applied to both sides. A group can hydrate several valid pieces. -/
def signedPieces {Doc Event : Type} (advance : List Doc → Event → List Doc)
    (owns : Event → Bool) (eligible edited : Doc → Bool) (events : List Event) :=
  let admit := fun x => eligible x && !edited x
  let signs := outputSigns advance owns (fun x => if admit x then 1 else 0) [] events
  let net := weight Prod.snd (signs.filter Prod.fst) +
    weight Prod.snd (signs.filter (fun x => !x.1))
  if 0 < net then (events.foldl advance []).filter admit else []

theorem all_signed_pieces {Doc Event : Type} (advance : List Doc → Event → List Doc)
    (owns : Event → Bool) (eligible edited : Doc → Bool) (runs : List (List Event)) :
    runs.flatMap (signedPieces advance owns eligible edited) =
      runs.flatMap (fun events => (events.foldl advance []).filter (fun x => eligible x && !edited x)) := by
  have one (events : List Event) : signedPieces advance owns eligible edited events =
      (events.foldl advance []).filter (fun x => eligible x && !edited x) := by
    dsimp only [signedPieces]
    have net := output_candidates advance owns (fun x => eligible x && !edited x) events
    dsimp only at net
    rw [net]
    cases (events.foldl advance []).filter (fun x => eligible x && !edited x) <;> simp
  exact congrArg (fun f => runs.flatMap f) (funext one)

/-- One entry per unseen IID, scored from every selected piece before
residual filtering. An IID can name several versions or repeated pieces. -/
def unseenBest (iid : α → Nat) (score : α → Int) (opened : Nat → Bool) (corpus : List α) :=
  ((corpus.map iid).eraseDups.filter (fun i => !opened i)).filterMap fun i =>
    ((corpus.filter (fun row => iid row == i)).map score).max?

/-- A scored occurrence supplies its own per-IID witness. No inventory of
row-to-bound inequalities is an input to the cutoff. -/
theorem unseen_best_covers (iid : α → Nat) (score : α → Int) (opened : Nat → Bool)
    (corpus : List α) (row : α) (member : row ∈ corpus) (pending : opened (iid row) = false) :
    ∃ best ∈ unseenBest iid score opened corpus, score row ≤ best := by
  let scores := ((corpus.filter (fun entry => iid entry == iid row)).map score)
  have here : score row ∈ scores :=
    List.mem_map.mpr ⟨row, List.mem_filter.mpr ⟨member, by simp⟩, rfl⟩
  cases found : scores.max? with
  | none => simp [List.max?_eq_none_iff.mp found] at here
  | some best =>
    refine ⟨best, List.mem_filterMap.mpr ⟨iid row, ?_, found⟩,
      (List.max?_eq_some_iff.mp found).2 _ here⟩
    exact List.mem_filter.mpr ⟨List.mem_eraseDups.mpr (List.mem_map.mpr ⟨row, member, rfl⟩),
      by simp [pending]⟩

/-- The selected histories determine both the scorer's corpus and the
unseen bounds. Ordering may refine equal scores by any secondary key.
The permutation keeps every residual occurrence, including split pieces. -/
theorem signed_text_prefix {Event : Type} (advance : List α → Event → List α)
    (owns : Event → Bool) (visible edited residual : α → Bool) (runs : List (List Event))
    (iid : α → Nat) (rank : List α → α → Int) (delivered : α → Bool)
    (order : Order α) (count : Nat) (windows : List Int) (frontier : Int) :
    let corpus := runs.flatMap (fun events =>
      (events.foldl advance []).filter (fun x => visible x && !edited x))
    let posted := runs.flatMap (signedPieces advance owns visible edited)
    let score := rank corpus
    let selected := corpus.filter residual
    let seen := selected.filter delivered
    let complete := fun i => (selected.filter (fun x => iid x == i)).all delivered
    (∀ a b, order.le a b = true → score b ≤ score a) →
    RankCutoff.rankFrontier (unseenBest iid (rank posted) complete posted) windows = some frontier →
    count ≤ (seen.filter (fun x => decide (frontier < score x))).length →
    (seen.mergeSort order.le).take count = (selected.mergeSort order.le).take count := by
  intro corpus posted score selected seen complete refines bound enough
  let ordered := selected.mergeSort order.le
  have perm := List.mergeSort_perm selected order.le
  have sorted := List.pairwise_mergeSort order.trans order.total selected
  have seenPerm : (ordered.filter delivered).Perm seen := perm.filter delivered
  have selection : seen.mergeSort order.le = ordered.filter delivered := by
    apply List.Perm.eq_of_pairwise (le := fun a b => order.le a b = true)
    · exact fun a b _ _ => order.antisymm a b
    · exact List.pairwise_mergeSort order.trans order.total seen
    · exact List.Pairwise.filter delivered sorted
    · exact (List.mergeSort_perm seen order.le).trans seenPerm.symm
  rw [selection]
  have same : posted = corpus := all_signed_pieces advance owns visible edited runs
  rw [same] at bound
  let strict := fun x => decide (frontier < score x)
  have covered : SearchVisibility.Covers ordered strict delivered := by
    intro x member wins
    have above : frontier < score x := of_decide_eq_true wins
    have selectedRow : x ∈ selected := perm.mem_iff.mp member
    cases state : complete (iid x) with
    | true =>
      exact List.all_eq_true.mp state x (List.mem_filter.mpr ⟨selectedRow, by simp⟩)
    | false =>
      have here : x ∈ corpus := (List.mem_filter.mp selectedRow).1
      obtain ⟨best, present, higher⟩ := unseen_best_covers iid score complete corpus x here state
      obtain ⟨actual, found, upper⟩ := RankCutoff.frontier_covers_supported_row
        (unseenBest iid score complete corpus) windows (score x) ⟨best, Or.inl present, higher⟩
      have eq : actual = frontier := Option.some.inj (found.symm.trans bound)
      exact False.elim ((Int.not_lt_of_ge (eq ▸ upper : score x ≤ frontier)) above)
  refine strict_occurrence_prefix delivered strict count ordered ?_ covered ?_
  · exact sorted.imp fun {a b} later wins =>
      decide_eq_true (Int.lt_of_lt_of_le (of_decide_eq_true wins) (refines a b later))
  · rw [← (SearchVisibility.filter_exact_iff _ _ _).mpr covered]
    exact Nat.le_trans enough (Nat.le_of_eq (seenPerm.filter strict).length_eq.symm)

theorem lost_text_page :
    let a := textKey 8 1 1 0 1 0
    let b := textKey 8 2 1 0 1 0
    let c := textKey 8 2 1 3 1 0
    let page := fun after => checkedRanked hitOrder (fun _ => 1) (fun _ => 1) 0 0 1 4
      (afterPosition hitOrder after [c, b, a])
    page none = some ([a], some a) ∧
    page (some a) = some ([b], some b) ∧
    page (some b) = some ([c], none) ∧
    unseenBest Prod.fst Prod.snd (fun _ => false) [(1, 2), (1, 8), (1, 8)] = [8] := by cbv

/-- The typed scorer is partial (absent column, width or norm).
Resolve signs, masks and staged replacement before scoring. The full
origin suffix orders equal distances, including split valid pieces. -/
theorem signed_vector_page {Doc Event : Type} (advance : List Doc → Event → List Doc)
    (owns : Event → Bool) (visible edited matchesRow : Doc → Bool)
    (runs : List (List Event)) (staged : List Doc)
    (score : Doc → Option Nat) (suffix : Doc → Int × Int × Int × Int × Nat)
    (within : Option Nat) (image cursor : HitKey → Nat) (base side limit bytes : Nat) :
    let rank := fun (d : Doc) => if matchesRow d then
      (score d).bind (fun distance => if within.all (distance ≤ ·) then
        some ((Int.ofNat distance, 0, suffix d) : HitKey) else none) else none
    let indexed := (staged ++ runs.flatMap (signedPieces advance owns visible edited)).filterMap rank
    let primary := (staged ++ runs.flatMap (fun events =>
      (events.foldl advance []).filter (fun d => visible d && !edited d))).filterMap rank
    finishRanked hitOrder image cursor base side limit bytes none
        (retainBest hitOrder image limit (bytes - base) indexed) =
      eval hitOrder (.ranked base side none) image cursor limit bytes primary := by
  dsimp only
  rw [all_signed_pieces, ranked_eval]

/-- A successful exact page, from the independently resolved places to
the encoded answer. The scorer sees even residual misses. The reference
side uses the point histories directly, without posting decisions, heap
state, a supplied output split or a cursor uniqueness premise. -/
theorem selected_emission {Doc Event : Type} (named members : List Nat)
    (admits whole : Nat → Bool) (placed : Bool)
    (cut : Nat) (head : Option (Nat × (Nat → Option (List (List Event)))))
    (advance : List Doc → Event → List Doc) (owns : Event → Bool)
    (eligible edited residual : Doc → Bool) (staged : List Doc)
    (score : List Doc → Doc → α) (order : Order α) (after : Option α)
    (image cursor : α → Nat) (base side limit bytes transport : Nat)
    (encode : List α × Option α → List UInt8) (page : List α × Option α)
    (sent : encodedPage encode transport
      ((openHeld placed cut (rankedPlaces named members admits whole) head).bind
        fun runs =>
          let corpus := staged ++ runs.flatMap (signedPieces advance owns eligible edited)
          checkedRanked order image cursor base side limit bytes
            (afterPosition order after ((corpus.filter residual).map (score corpus)))) = some page) :
    placed = false ∧
    (rankedPlaces named members admits whole).Nodup ∧
    ∃ read parts, head = some (cut, read) ∧
      (rankedPlaces named members admits whole).mapM read = some parts ∧
      (∀ p, (p ∈ named ∨ (p ∈ members ∧ admits p = true)) → whole p = true →
        ∃ localRuns, read p = some localRuns ∧ ∀ run ∈ localRuns, run ∈ parts.flatten) ∧
      base + side + (page.1.map image).sum + (page.2.map cursor).getD 0 ≤ bytes ∧
      (encode page).length ≤ transport ∧
      (let corpus := staged ++ parts.flatten.flatMap (fun events =>
          (events.foldl advance []).filter (fun x => eligible x && !edited x))
       let hits := afterPosition order after ((corpus.filter residual).map (score corpus))
       eval order (.ranked base side none) image cursor limit bytes hits = some page ∧
       match page.2 with
       | none => hits.mergeSort order.le = page.1
       | some last => page.1.getLast? = some last ∧
           ∃ tail, tail ≠ [] ∧ hits.mergeSort order.le = page.1 ++ tail ∧
             afterPosition order (some last) (hits.mergeSort order.le) = tail) := by
  obtain ⟨selected, wire⟩ := (encoded_delivery _ _ _ _).mp sent
  cases opened : openHeld placed cut (rankedPlaces named members admits whole) head with
  | none => simp [opened] at selected
  | some runs =>
    obtain ⟨a, read, pin, parts, loaded, flat⟩ := held_domain _ _ _ _ _ opened
    obtain ⟨_, other, pin', coverage⟩ :=
      ranked_opening named members admits whole placed cut head runs opened
    have same := Option.some.inj (pin.symm.trans pin')
    have eq : read = other := congrArg Prod.snd same
    subst other
    subst runs
    simp only [opened, Option.bind_some, all_signed_pieces] at selected
    refine ⟨a, ranked_places_once _ _ _ _, read, parts, pin, loaded, coverage, ?_, wire, ?_,
      exact_emission _ _ _ _ _ _ _ _ _ selected⟩
    · dsimp only [checkedRanked] at selected
      split at selected
      · exact (charged_delivery order image cursor base side limit bytes transport none _ encode page
          ((encoded_delivery encode transport _ page).mpr ⟨selected, wire⟩)).1
      · contradiction
    · simp only [checkedRanked, heap_frontier] at selected
      split at selected
      · exact selected
      · contradiction

/-- The mask and label select the scoring corpus before the phrase or
other residuals. The same complete position, cursor and charges therefore
give the same page (including refusal) as resolution without nomination. -/
theorem phrase_page (t : Int) (owns : NativeEdit (List Nat) → Bool)
    (mask : Nat → List Nat) (history : Nat → List (NativeEdit (List Nat)))
    (phrase domain : List Nat) (label residual : Nat → Bool)
    (score : List (List Nat) → Nat → α) (order : Order α) (after : Option α)
    (image cursor : α → Nat) (base side limit bytes : Nat) :
    let visible := fun iid => ((RTDB.Read.VisibleWindow.show_ (history iid) t).toList.flatMap
      assertedAt).filter (fun x => label iid && !(mask iid).contains x.1)
    let corpus := domain.flatMap fun iid => (visible iid).map Prod.snd
    let keep := fun iid => (label iid && residual iid) &&
      @decide (phraseMatch t (mask iid) (history iid) phrase) (Classical.propDecidable _)
    let nominate := fun iid => (phraseCandidates t owns mask history phrase domain).contains iid
    let page := fun rows : List Nat => checkedRanked order image cursor base side limit bytes
      (afterPosition order after (rows.map (score corpus)))
    page ((domain.filter nominate).filter keep) = page (domain.filter keep) := by
  intro visible corpus keep nominate page
  apply congrArg page
  apply (SearchVisibility.filter_exact_iff domain keep nominate).mpr
  intro iid member accepted
  simp only [keep, Bool.and_eq_true, decide_eq_true_eq] at accepted
  exact List.contains_iff_mem.mpr
    ((phrase_domain t owns mask history phrase domain iid).mpr ⟨member, accepted.2⟩).1

theorem selected_controls :
    let domain := rankedPlaces [3, 1] [1, 2, 4] (· != 4) (· != 3)
    let issue := fun (side : Nat) (xs : List Nat) =>
      checkedRanked positionOrder (fun _ => 2) (fun _ => 1) 1 side 2 6 xs
    domain = [1, 2] ∧
    openHeld false 9 domain
      (some (9, fun p => if p = 1 then some [[7]] else none)) = none ∧
    openHeld false 9 domain
      (some (9, fun p => if p = 1 then some [[7]] else some [])) = some [[7]] ∧
    openHeld (α := Nat) true 9 [] (some (9, fun _ => some [])) = none ∧
    issue 0 [2, 1] = some ([1, 2], none) ∧ issue 2 [2, 1] = some ([1], some 1) ∧
    issue 2 [1, 1] = none ∧ issue 2 [1, 2, 2] = none ∧
    issue 2 [] = some ([], none) ∧ issue 6 [] = none ∧
    issue 2 [2] ≠ issue 2 [1, 2] := by cbv <;> simp

/-- A layout change may reorder resolved occurrences, including tied
scores. Filtering by any full cursor preserves their multiplicities. -/
theorem ranked_permutation (order : Order α) (image cursor : α → Nat)
    (base side limit bytes : Nat) (after : Option α) (left right : List α)
    (layout : left.Perm right) :
    checkedRanked order image cursor base side limit bytes (afterPosition order after left) =
      checkedRanked order image cursor base side limit bytes (afterPosition order after right) := by
  have perm : (afterPosition order after left).Perm (afterPosition order after right) :=
    layout.filter (fun hit => after.all (fun last => !order.le hit last))
  have sorted : (afterPosition order after left).mergeSort order.le =
      (afterPosition order after right).mergeSort order.le := by
    apply List.Perm.eq_of_pairwise (le := fun a b => order.le a b = true)
    · exact fun a b _ _ => order.antisymm a b
    · exact List.pairwise_mergeSort order.trans order.total _
    · exact List.pairwise_mergeSort order.trans order.total _
    · exact (List.mergeSort_perm _ order.le).trans (perm.trans (List.mergeSort_perm _ order.le).symm)
  simp only [checkedRanked, heap_frontier, sorted]

/-- Count overflow needs one bit. Earlier byte overflow encounters the
same first non-fitting row even if the remaining lengths differ. -/
private theorem charged_frontier (image : α → Nat) (n b : Nat) (xs ys : List α)
    (front : xs.take n = ys.take n) (more : n < xs.length ↔ n < ys.length) :
    (chargedPrefix image n b xs).1 = (chargedPrefix image n b ys).1 ∧
    (chargedPrefix image n b xs).2.isSome = (chargedPrefix image n b ys).2.isSome := by
  induction n generalizing b xs ys with
  | zero => cases xs <;> cases ys <;> simp [chargedPrefix] at more ⊢
  | succ n ih =>
    cases xs with
    | nil => cases ys <;> simp [chargedPrefix] at front ⊢
    | cons x xs =>
      cases ys with
      | nil => simp at front
      | cons y ys =>
        simp only [List.take_succ_cons, List.cons.injEq] at front
        obtain ⟨same, rest⟩ := front
        subst y
        obtain ⟨rows, extra⟩ := ih (b - image x) xs ys rest (by simpa using more)
        by_cases fits : image x ≤ b <;> simp [chargedPrefix, fits, rows, extra]

/-- One successful exact page, after independent opening, scoring,
residual selection and cursor exclusion at each endpoint.
The count prefix can come from signed_text_prefix.
Only boundary validity survives from the new excluded position.
The encoder and charges are fixed, and the projection includes scores.
The scope travels with the answer even on exhaustion. -/
theorem ranked_frontier_delivery {Scope Value : Type} (order : Order α)
    (image cursor : α → Nat) (base side limit bytes transport : Nat)
    (encode : List α × Option α → List UInt8) (old now : List α)
    (before current : Scope) (project replay : α → Value) (page : List α × Option α)
    (sent : encodedPage encode transport
      (checkedRanked order image cursor base side limit bytes old) = some page)
    (scope : before = current)
    (front : (old.mergeSort order.le).take limit = (now.mergeSort order.le).take limit)
    (more : limit < old.length ↔ limit < now.length)
    (distinct : let kept := chargedPrefix image limit (bytes - base) (now.mergeSort order.le)
                distinctFront order kept.1 kept.2 = true)
    (values : ∀ x ∈ page.1, project x = replay x) :
    encodedPage encode transport (checkedRanked order image cursor base side limit bytes now) =
      some page ∧
    (before, page.1.map project, page.2) = (current, page.1.map replay, page.2) := by
  refine ⟨?_, by rw [scope, List.map_congr_left values]⟩
  obtain ⟨issued, wire⟩ := (encoded_delivery _ _ _ _).mp sent
  refine (encoded_delivery _ _ _ _).mpr ⟨?_, wire⟩
  obtain ⟨rows, extra⟩ := charged_frontier image limit (bytes - base)
    (old.mergeSort order.le) (now.mergeSort order.le) front
    (by rw [(List.mergeSort_perm old order.le).length_eq,
      (List.mergeSort_perm now order.le).length_eq]; exact more)
  have present (excluded : Option α) :
      excluded.any (fun x => (none : Option α).all (order.le x)) = excluded.isSome := by
    cases excluded <;> rfl
  simp only [checkedRanked, heap_frontier] at issued ⊢
  dsimp only at distinct
  simp only [distinct, ite_true]
  split at issued
  · simpa only [finishCharged, present, rows, extra] using issued
  · contradiction

/-- After an equal-score insertion the first logical position survives
but a second request at each respective ranking distinguishes them.
A smaller IID wins outright. Losing the last outsider removes the cursor,
and duplicating the boundary refuses before final trimming. -/
theorem tied_ranked_changes :
    let a := textKey 9 2 1 0 1 0
    let b := textKey 9 4 1 0 1 0
    let middle := textKey 9 3 1 0 1 0
    let winner := textKey 9 1 1 0 1 0
    let readAt := fun pos hits => checkedRanked hitOrder (fun _ => 1) (fun _ => 1) 0 0 1 2
      (afterPosition hitOrder pos hits)
    readAt none [b, a] = some ([a], some a) ∧
    readAt none [middle, b, a] = some ([a], some a) ∧
    readAt (some a) [b, a] = some ([b], none) ∧
    readAt (some a) [middle, b, a] = some ([middle], some middle) ∧
    readAt none [winner, b, a] = some ([winner], some winner) ∧
    readAt none [a] = some ([a], none) ∧
    readAt none [a, b, a] = none := by cbv

#print axioms ranked_permutation
#print axioms ranked_frontier_delivery
#print axioms tied_ranked_changes

/-- For signed text replay, one extra resolved occurrence suffices even
when that occurrence does not beat the pending score bound.
Only the count prefix must beat it. Recheck the charged boundary on
the complete selection, since a repeated position can still refuse.
Here residual includes any exclusive incoming position, and the order
and projections use the same complete corpus on both paths. -/
theorem signed_text_delivery {Event Scope Value : Type}
    (advance : List α → Event → List α) (owns : Event → Bool)
    (visible edited residual : α → Bool) (runs : List (List Event))
    (iid : α → Nat) (rank : List α → α → Int) (delivered : α → Bool)
    (order : Order α) (windows : List Int) (frontier : Int)
    (image cursor : α → Nat) (base side limit bytes transport : Nat)
    (encode : List α × Option α → List UInt8)
    (before current : Scope) (project replay : α → Value) (page : List α × Option α) :
    let corpus := runs.flatMap (fun events =>
      (events.foldl advance []).filter (fun x => visible x && !edited x))
    let posted := runs.flatMap (signedPieces advance owns visible edited)
    let score := rank corpus
    let selected := corpus.filter residual
    let seen := selected.filter delivered
    let complete := fun i => (selected.filter (fun x => iid x == i)).all delivered
    let kept := chargedPrefix image limit (bytes - base) (selected.mergeSort order.le)
    (∀ a b, order.le a b = true → score b ≤ score a) →
    RankCutoff.rankFrontier (unseenBest iid (rank posted) complete posted) windows = some frontier →
    limit ≤ (seen.filter (fun x => decide (frontier < score x))).length →
    limit < seen.length →
    distinctFront order kept.1 kept.2 = true →
    before = current →
    (∀ x ∈ page.1, project x = replay x) →
    encodedPage encode transport (checkedRanked order image cursor base side limit bytes seen) =
      some page →
    encodedPage encode transport (checkedRanked order image cursor base side limit bytes selected) =
      some page ∧
    (before, page.1.map project, page.2) = (current, page.1.map replay, page.2) := by
  intro corpus posted score selected seen complete kept refines bound enough extra distinct scope values sent
  have front := signed_text_prefix advance owns visible edited residual runs iid rank delivered
    order limit windows frontier refines bound enough
  have full : limit < selected.length :=
    Nat.lt_of_lt_of_le extra (List.length_filter_le delivered selected)
  exact ranked_frontier_delivery order image cursor base side limit bytes transport encode seen selected
    before current project replay page sent scope front ⟨fun _ => full, fun _ => extra⟩ distinct values

#print axioms signed_text_delivery

end RTDB.Query
