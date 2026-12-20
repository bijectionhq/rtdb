import RTDB.Read.Sections
import RTDB.Repr.Layout.OrderedRead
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

/-- RankedWindow::finish_bounded removes the worst hit until the final
footprint, side data, images and actual continuation fit. A spatial work
cut may resume an empty page. Dropping every eligible hit instead refuses. -/
def finishRanked (order : Order α) (image cursor : α → Nat) (fixed limit bytes : Nat)
    (workCut byteCut : Option α) (best : List α) : Option (List α × Option α) :=
  let within := fun x => workCut.all (order.le x)
  let eligible := best.filter within
  let truncated := byteCut.any within
  let position := fun n =>
    if n < eligible.length ∨ truncated then (eligible.take n).getLast? else workCut
  let fits := fun n =>
    let used := fixed + ((eligible.take n).map image).sum + ((position n).map cursor).getD 0
    decide (used ≤ bytes) && (n != 0 || (eligible.isEmpty && !truncated))
  ((List.range (min limit eligible.length + 1)).reverse.find? fits).map
    (fun n => (eligible.take n, position n))

/-- The ordered walk tests residuals in key order. Ranked windows receive
only resolved hits after the residual and exclusive cursor comparison.
Approximate recall is not an exact plan. -/
inductive ExactPlan (α : Type) where
  | ordered (admit : α → Bool)
  | ranked (fixed : Nat) (workCut byteCut : Option α)

/-- Full positions include the tie suffix and identify the projected image at the pin.
The reference sorts the whole input, independently of arrival or run layout. -/
def eval (order : Order α) (plan : ExactPlan α) (image cursor : α → Nat)
    (limit bytes : Nat) (candidates : List α) : Option (List α × Option α) :=
  match plan with
  | .ordered admit =>
    (observePage admit image cursor limit bytes (candidates.mergeSort order.le)).map
      (fun p => (p.1, p.2.1))
  | .ranked fixed workCut byteCut =>
    let competitive := candidates.filter (fun x => byteCut.all (fun endPos => !order.le endPos x))
    finishRanked order image cursor fixed limit bytes workCut byteCut
      ((competitive.mergeSort order.le).take (limit + 1))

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

/-- Extensional state of RankedWindow after each insertion: the best
positions including a single count lookahead, in finalization order. -/
def retainBest (order : Order α) (count : Nat) : List α → List α
  | [] => []
  | x :: xs => (List.merge [x] (retainBest order count xs) order.le).take count

private theorem insert_prefix (order : Order α) (x : α) (xs : List α) (n : Nat) :
    (List.merge [x] (xs.take n) order.le).take n =
      (List.merge [x] xs order.le).take n := by
  induction n generalizing xs with
  | zero => simp
  | succ n ih =>
    cases xs with
    | nil => simp
    | cons y ys =>
      cases h : order.le x y with
      | false => simp [List.merge, h, ih ys]
      | true =>
        simp only [List.take_succ_cons, List.merge, h, if_true]
        cases n with
        | zero => rfl
        | succ k => simp [List.take_take, Nat.min_eq_left (Nat.le_succ k)]

theorem best_is_prefix (order : Order α) (count : Nat) (xs : List α) :
    retainBest order count xs = (xs.mergeSort order.le).take count := by
  induction xs with
  | nil => simp [retainBest]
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
    rw [retainBest, ih, insert_prefix, step]

/-- Newest exclusion first. The list is the event history, never retained
by the reader. Both oversized admissions and cumulative evictions feed
the same one-position reduction. -/
def byteFrontier (order : Order α) : List α → Option α
  | [] => none
  | x :: xs =>
    match byteFrontier order xs with
    | none => some x
    | some prior => if order.le prior x then some prior else some x

/-- For every possible spatial stop, the one retained position answers
whether any byte exclusion requires a continuation inside that stop. -/
theorem frontier_at_cut (order : Order α) (cut : Option α) (losses : List α) :
    let within := fun x => cut.all (order.le x)
    (byteFrontier order losses).any within = losses.any within := by
  induction losses with
  | nil => rfl
  | cons x xs ih =>
    dsimp only at ih ⊢
    rw [byteFrontier, List.any_cons, ← ih]
    cases h : byteFrontier order xs with
    | none => simp
    | some prior =>
      cases cut with
      | none => cases before : order.le prior x <;> simp [before]
      | some stop =>
        cases before : order.le prior x with
        | true =>
          cases inside : order.le x stop with
          | false => simp [before, inside]
          | true => simp [before, inside, order.trans prior x stop before inside]
        | false =>
          have reverse : order.le x prior = true := by
            simpa [before] using order.total prior x
          cases inside : order.le prior stop with
          | false => simp [before, inside]
          | true => simp [before, inside, order.trans x prior stop reverse inside]

/-- The order-independent count window suffices even for the final
byte trim and spatial work cursor. The byte frontier is a full position.
Only positions before that frontier compete for retained image slots. -/
theorem ranked_eval (order : Order α) (resolved : List α)
    (image cursor : α → Nat) (fixed limit bytes : Nat) (workCut : Option α) (losses : List α) :
    let byteCut := byteFrontier order losses
    let competitive := resolved.filter (fun x => byteCut.all (fun endPos => !order.le endPos x))
    finishRanked order image cursor fixed limit bytes workCut byteCut
        (retainBest order (limit + 1) competitive) =
      eval order (.ranked fixed workCut byteCut) image cursor limit bytes resolved := by
  simp only [best_is_prefix, eval]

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

theorem ranked_controls :
    eval positionOrder (.ranked 1 none none) (fun _ => 2) (fun _ => 1) 3 4 [3,1,2] =
      some ([1], some 1) ∧
    eval positionOrder (.ranked 1 (some 2) (some 3)) (fun _ => 2) (fun _ => 1) 3 4 [3] =
      some ([], some 2) ∧
    eval positionOrder (.ranked 1 (some 2) (some 1)) (fun _ => 2) (fun _ => 1) 3 4 [1] =
      none := by decide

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

end RTDB.Query
