import Std
import RTDB.Recovery.OrderedIndex
import RTDB.Query.Relational

namespace RTDB.Query.ScalarTrace

inductive Failure where
  | divisionByZero
  | overflow
  deriving DecidableEq

inductive Event where
  | root (row projection : Nat)
  | effect (row slot : Nat)
  deriving DecidableEq

inductive Step where
  | reach (event : Event)
  | refuse (failure : Failure)

def observe : List Step → List Event × Option Failure
  | [] => ([], none)
  | .refuse failure :: _ => ([], some failure)
  | .reach event :: rest =>
    let (observed, failure) := observe rest
    (event :: observed, failure)

/-- The first refusal absorbs every continuation. Otherwise the interpreter
continues after exactly the events already reached. -/
theorem observe_append (run rest : List Step) :
    observe (run ++ rest) =
      match observe run with
      | (events, some failure) => (events, some failure)
      | (events, none) => (events ++ (observe rest).1, (observe rest).2) := by
  induction run with
  | nil => simp [observe]
  | cons step run ih =>
    cases step with
    | refuse => rfl
    | reach event =>
      simp only [List.cons_append, observe, ih]
      cases h : observe run with
      | mk events failure => cases failure <;> rfl

theorem substitution_iff (native interpreter : List Step) :
    (∀ rest, observe (native ++ rest) = observe (interpreter ++ rest)) ↔
      observe native = observe interpreter := by
  constructor
  · intro same
    simpa using same []
  · intro same rest
    rw [observe_append, observe_append interpreter, same]

/-- Every Step is observable. A private computation contributes no Step. -/
theorem restart_interpreter_iff (trial : List Step) :
    (∀ rest, observe (trial ++ rest) = observe rest) ↔ trial = [] := by
  constructor
  · intro same
    have empty : observe trial = ([], none) := by simpa [observe] using same []
    cases trial with
    | nil => rfl
    | cons step tail =>
      cases step with
      | refuse _ => simp [observe] at empty
      | reach event =>
        cases h : observe tail with
        | mk events failure => simp [observe, h] at empty
  · rintro rfl rest
    rfl

#print axioms substitution_iff
#print axioms restart_interpreter_iff

private def firstRoot : List Step := [.reach (.root 0 0)]

private def division : List Step := [.reach (.root 0 1), .refuse .divisionByZero]

private def overflow : List Step := [.reach (.root 1 0), .reach (.effect 1 0), .refuse .overflow]

theorem projection_finishes_the_first_row_before_later_effects :
    observe (firstRoot ++ division ++ overflow) =
      ([.root 0 0, .root 0 1], some .divisionByZero) := by
  decide

theorem column_major_projection_changes_the_first_failure_and_trace :
    observe (firstRoot ++ overflow ++ division) ≠ observe (firstRoot ++ division ++ overflow) := by
  decide

/-- SQL truth and negation are those of `RTDB.Query.Relational`; `none` is unknown. -/
abbrev Truth := RTDB.Query.Relational.Truth

abbrev negate : Truth → Truth := RTDB.Query.Relational.neg

def membership (next : Nat) (miss : Truth) : List (Except Failure Truth) → List Nat × Except Failure Truth
  | [] => ([], .ok miss)
  | .ok (some true) :: _ => ([next], .ok (some true))
  | .error failure :: _ => ([next], .error failure)
  | .ok none :: rest =>
    let (reached, outcome) := membership (next + 1) none rest
    (next :: reached, outcome)
  | .ok (some false) :: rest =>
    let (reached, outcome) := membership (next + 1) miss rest
    (next :: reached, outcome)

/-- Before the first match or failure, every comparison is read in order.
The next comparison inherits the disjunction of the whole prefix, including any unknown. -/
theorem membership_prefix (prior : List Truth) (later : List (Except Failure Truth)) :
    ∀ (next : Nat) (miss : Truth), some true ∉ prior → miss ≠ some true →
      membership next miss (prior.map Except.ok ++ later) =
        let tail := membership (next + prior.length) (prior.foldl Relational.disj miss) later
        (List.range' next prior.length ++ tail.1, tail.2) := by
  induction prior with
  | nil => intro next miss _ _; rfl
  | cons equal prior ih =>
    intro next miss unmatched live
    have rest : some true ∉ prior := fun h => unmatched (List.mem_cons.mpr (.inr h))
    have advance : next + (prior.length + 1) = next + 1 + prior.length := by omega
    simp only [List.map_cons, List.cons_append, List.foldl_cons, List.length_cons, List.range'_succ, advance]
    cases equal with
    | none =>
      have raised : Relational.disj miss none = none :=
        (by decide : ∀ t : Relational.Truth, t ≠ some true → Relational.disj t none = none) miss live
      rw [membership, ih (next + 1) none rest (by decide), raised]
    | some b =>
      cases b with
      | false =>
        have kept : Relational.disj miss (some false) = miss :=
          (by decide : ∀ t : Relational.Truth, Relational.disj t (some false) = t) miss
        rw [membership, ih (next + 1) miss rest live, kept]
      | true => exact (unmatched (List.mem_cons.mpr (.inl rfl))).elim

/-- A match hides a later conversion failure and a conversion failure hides a later match. -/
theorem membership_first_decisive (next : Nat) (prior : List Truth) (stop : Except Failure Truth)
    (later : List (Except Failure Truth)) (unmatched : some true ∉ prior)
    (decisive : stop = .ok (some true) ∨ ∃ reason, stop = .error reason) :
    membership next (some false) (prior.map Except.ok ++ (stop :: later)) =
      (List.range' next prior.length ++ [next + prior.length], stop) := by
  rw [membership_prefix prior (stop :: later) next (some false) unmatched (by decide)]
  rcases decisive with rfl | ⟨reason, rfl⟩ <;> rfl

theorem membership_exhausted (next : Nat) (prior : List Truth) (unmatched : some true ∉ prior) :
    membership next (some false) (prior.map Except.ok) =
      (List.range' next prior.length, .ok (prior.foldl Relational.disj (some false))) := by
  simpa [membership] using membership_prefix prior [] next (some false) unmatched (by decide)

#print axioms membership_prefix
#print axioms membership_first_decisive
#print axioms membership_exhausted

theorem membership_stops_before_a_later_failure :
    membership 0 (some false) [.ok none, .ok (some true), .error .overflow] = ([0, 1], .ok (some true)) := by
  rfl

theorem membership_keeps_unknown_through_an_unmatched_negation :
    (membership 0 (some false) [.ok none, .ok (some false)]).2.map negate = .ok none := by
  rfl

#print axioms projection_finishes_the_first_row_before_later_effects
#print axioms column_major_projection_changes_the_first_failure_and_trace
#print axioms membership_stops_before_a_later_failure
#print axioms membership_keeps_unknown_through_an_unmatched_negation

/-- The complete residual on the ascending stock candidate stream. -/
def above (floor value : Int) : Bool := decide (floor < value)

variable {R : Type}

/-- An invalid Arrow lane still has a physical payload. A selected source
may be absent altogether, in which case Column::value returns SQL null. -/
inductive StockColumn (R : Type) where
  | flat (lane : R → Int64 × Bool)
  | selected (source : R → Option (Option Int64))

def StockColumn.read (column : StockColumn R) (row : R) : Option Int64 :=
  match column with
  | .flat lane => if (lane row).2 then some (lane row).1 else none
  | .selected source => (source row).join

def stockTruth (floor : Int64) (cell : Option Int64) : Truth :=
  match cell with
  | none => none
  | some value => some (above floor.toInt value.toInt)

def stockReference (floor : Int64) (column : StockColumn R) (rows : List R) : List R :=
  rows.filter fun row => decide (stockTruth floor (column.read row) = some true)

/-- Bit zero belongs to the first occurrence. Unused high bits are zero. -/
private def pack (bit : R → Bool) : List R → Nat
  | [] => 0
  | row :: rest => (if bit row then 1 else 0) + 2 * pack bit rest

theorem pack_fits (bit : R → Bool) (rows : List R) :
    pack bit rows < 2 ^ rows.length := by
  induction rows with
  | nil => simp [pack]
  | cons row rest ih =>
    rw [pack, List.length_cons, Nat.pow_succ]
    split <;> omega

/-- Consume the intersection of comparison and validity in low-bit order.
No count or sortedness hypothesis on the incoming handles is required. -/
private def retainWord : List R → Nat → Nat → List R
  | [], _, _ => []
  | row :: rest, values, valid =>
    let tail := retainWord rest (values / 2) (valid / 2)
    if values % 2 = 1 ∧ valid % 2 = 1 then row :: tail else tail

private def word (floor : Int64) (lane : R → Int64 × Bool) (rows : List R) : List R :=
  retainWord rows (pack (fun r => decide (floor.toInt < (lane r).1.toInt)) rows)
    (pack (fun r => (lane r).2) rows)

private theorem word_exact (floor : Int64) (lane : R → Int64 × Bool) (rows : List R) :
    word floor lane rows = stockReference floor (.flat lane) rows := by
  unfold word stockReference
  induction rows with
  | nil => rfl
  | cons row rest ih =>
    have shift (b : Bool) (y : Nat) : ((if b then 1 else 0) + 2 * y) / 2 = y := by
      cases b <;> simp <;> omega
    have low (b : Bool) (y : Nat) : ((if b then 1 else 0) + 2 * y) % 2 = 1 ↔ b = true := by
      cases b <;> simp <;> omega
    simp only [retainWord, pack, shift, low, ih, List.filter_cons]
    cases valid : (lane row).2 <;> by_cases gt : floor.toInt < (lane row).1.toInt <;>
      simp [valid, gt, stockTruth, StockColumn.read, above]

/-- eval_i64_scalar advances in chunks of 64, including a short last word. -/
def stockWords (floor : Int64) (lane : R → Int64 × Bool) : List R → List R
  | [] => []
  | row :: rest =>
    word floor lane ((row :: rest).take 64) ++ stockWords floor lane (rest.drop 63)
termination_by rows => rows.length
decreasing_by simp <;> omega

theorem stock_words_exact (floor : Int64) (lane : R → Int64 × Bool) (rows : List R) :
    stockWords floor lane rows = stockReference floor (.flat lane) rows := by
  cases rows with
  | nil => rw [stockWords]; rfl
  | cons row rest =>
    rw [stockWords, word_exact, stock_words_exact floor lane (rest.drop 63)]
    unfold stockReference
    rw [← List.filter_append]
    have join : (row :: rest).take 64 ++ rest.drop 63 = row :: rest :=
      List.take_append_drop 64 (row :: rest)
    rw [join]
termination_by rows.length
decreasing_by simp <;> omega

def bitmap (n : Nat) := (n + 7) / 8 + 256

def truthBytes (lane : R → Int64 × Bool) (rows : List R) :=
  ((rows.length + 63) / 64) * 8 * (if rows.any (fun r => !(lane r).2) then 2 else 1)

/-- Stable free bytes at the limiting budget. ProgramRun reserves one bitmap
and twice that for scratch before the additional evaluation peak. -/
def stockSelection (floor : Int64) (column : StockColumn R) (rows : List R)
    (free extra : Nat) : Option (List R) :=
  let fallback := if 3 * bitmap rows.length + extra ≤ free then
      some (stockReference floor column rows) else none
  match column with
  | .selected _ => fallback
  | .flat lane =>
    let held := truthBytes lane rows
    if held ≤ free then
      if bitmap rows.length - held ≤ free - held then some (stockWords floor lane rows)
      else fallback
    else fallback

theorem stock_selection_exact (floor : Int64) (column : StockColumn R) (rows : List R)
    (free extra : Nat) :
    stockSelection floor column rows free extra =
      if (match column with
          | .flat lane => max (truthBytes lane rows) (bitmap rows.length)
          | .selected _ => 3 * bitmap rows.length + extra) ≤ free then
        some (stockReference floor column rows) else none := by
  cases column with
  | selected => rfl
  | flat lane =>
    simp only [stockSelection, stock_words_exact]
    have bound : truthBytes lane rows ≤ 3 * bitmap rows.length + extra := by
      unfold truthBytes bitmap
      split <;> omega
    by_cases fits : max (truthBytes lane rows) (bitmap rows.length) ≤ free
    · have held : truthBytes lane rows ≤ free := by omega
      have growth : bitmap rows.length - truthBytes lane rows ≤ free - truthBytes lane rows := by omega
      rw [ite_eq_left held, ite_eq_left growth, ite_eq_left fits]
    · have denied : ¬ 3 * bitmap rows.length + extra ≤ free := by omega
      rw [ite_eq_right fits]
      split
      · split
        · omega
        · rfl
      · rfl

open RTDB.Recovery.OrderedIndex (Hit admitted eventsFor indexedRows indexed_eq_scan indexed_mem
  resume scanRows tableAt)

/-- An unbounded ordered nomination at this point, permission checked before
the residual. The physical Int64 is tied only to authorized live cells. -/
theorem ordered_stock_selection
    (log : List (Nat × RTDB.Recovery.OrderedIndex.Event Int))
    (systemAt : Nat) (validAt : Int) (permit : Nat → Int → Bool)
    (floor : Int64) (cursor : Option Hit) (payload : Nat → Int64)
    (physical : ∀ id value, tableAt (eventsFor log id) systemAt validAt = some value →
      permit id value = true → (payload id).toInt = value)
    (free extra : Nat) :
    let rows := indexedRows (log.map Prod.fst) (eventsFor log) systemAt validAt
      (fun _ => true) permit none
    let lane := fun row : Hit => (payload row.2, true)
    (stockSelection floor (.flat lane) rows free extra).map (resume cursor) =
      if max (truthBytes lane rows) (bitmap rows.length) ≤ free then
        some (scanRows (log.map Prod.fst) (eventsFor log) systemAt validAt
          (above floor.toInt) permit cursor)
      else none := by
  intro rows lane
  have residual : stockReference floor (.flat lane) rows =
      rows.filter (fun row => above floor.toInt row.1) := by
    unfold stockReference
    apply List.filter_congr
    intro row member
    have facts := (indexed_mem (log.map Prod.fst) (eventsFor log) systemAt validAt
      (fun _ => true) permit none row).mp member
    have value := physical row.2 row.1 facts.1.1.2 facts.1.2.2
    cases truth : above floor.toInt row.1 <;>
      simp [StockColumn.read, stockTruth, lane, value, truth]
  rw [stock_selection_exact, residual, ← indexed_eq_scan]
  by_cases fits : max (truthBytes lane rows) (bitmap rows.length) ≤ free
  · simp only [ite_eq_left fits, Option.map_some, Option.some.injEq]
    unfold rows indexedRows
    apply congrArg (resume cursor)
    have htrue : ∀ (xs : List Hit), List.filter (fun _ => true) xs = xs :=
      fun xs => List.filter_eq_self.mpr fun _ _ => rfl
    simp only [resume, Option.all_none, htrue, List.filter_filter]
    apply List.filter_congr
    intro row _
    simp [admitted, Bool.and_comm]
  · simp [fits]

#print axioms ordered_stock_selection

theorem stock_controls :
    let flat : StockColumn Nat := .flat fun i => (if i = 0 then 1 else 2, i != 3)
    let sparse : StockColumn Nat := .selected fun i =>
      if i = 0 then none else if i = 3 then some none else some (some 2)
    stockSelection 1 flat [2, 0, 3, 1, 2] 257 0 = some [2, 1, 2] ∧
    stockSelection 1 flat [2, 0, 3, 1, 2] 256 0 = none ∧
    stockSelection 1 flat [] 256 0 = some [] ∧
    stockSelection 1 sparse [2, 0, 3, 1, 2] 771 0 = some [2, 1, 2] ∧
    stockSelection 1 sparse [2, 0, 3, 1, 2] 771 1 = none := by
  simp only [stock_selection_exact]
  decide

#print axioms pack_fits
#print axioms stock_words_exact
#print axioms stock_selection_exact
#print axioms stock_controls

end RTDB.Query.ScalarTrace
