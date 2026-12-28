import RTDB.Query.Plan

set_option autoImplicit false

/-!
# A rewrite of a query that can fail

`Plan.Rule` speaks of the rows of a plan whose predicates have a truth value for every row. In production a predicate,
the condition of a join and an output column can fail for a row: a division, a cast, an overflow.

* `Fallible` is a plan of such predicates (`Plan.Test`). `settled` is the plan of `Plan` that it is where nothing fails.
* `Fails q` says that the query as written can fail: an expression has no value for a row that some allowed run of the
  plan beneath gives it. The conjuncts of one WHERE or ON are one predicate that fails where one of them does and all others are
  true (`every`), so their order decides nothing (`every_comm`, `every_assoc`), and a condition that is run whole fails
  for the rows that the split one fails for (`split_fails_alike`). An AND whose value is asked for fails also beside an
  unknown operand (`both`). A selection above another one asks only the rows that this one passes (`andThen`).
* BETWEEN, IN, ANY and ALL are the AND and the OR of their comparisons (`allOf`, `anyOf`), so a comparison that decides lets
  the failure of another one go, in any order (`anyOf_fails`, `anyOf_perm`).
* `Faithful new old` is the law of a rewrite: each answer of `new` is an allowed answer of `old`, and `new` fails only if
  `old` could.
* `Step` lists the rules with what production asks of a predicate that can fail (`can_fail::infallible`,
  `selection_step::moves_below`), and `step_faithful` proves each. `Steps` makes them anywhere and in any number.

That each rule of `rules.rs` builds the plan of its `Step` is by reading and by test.
-/

namespace RTDB.Query.Failures

open RTDB.Query.Relational
open RTDB.Query.OuterJoin (JoinKind)
open RTDB.Query.Semantics
open RTDB.Query.Plan

variable {Row : Type} [DecidableEq Row]

/-! ## Two predicates as one -/

/-- What is read of an expression: a failure has no truth value, so it admits no row. -/
def value (t : Option Truth) : Truth := t.getD none

/-- An AND whose value is asked for: false wins over a failure, whichever of the two it is (Rust `Connective::And`). -/
def both : Option Truth → Option Truth → Option Truth
  | some (some false), _ => some (some false)
  | _, some (some false) => some (some false)
  | some s, some t => some (conj s t)
  | _, _ => none

theorem both_comm (a b : Option Truth) : both a b = both b a := by
  rcases a with _ | (_ | (_ | _)) <;> rcases b with _ | (_ | (_ | _)) <;> rfl

theorem both_assoc (a b c : Option Truth) : both (both a b) c = both a (both b c) := by
  rcases a with _ | (_ | (_ | _)) <;> rcases b with _ | (_ | (_ | _)) <;> rcases c with _ | (_ | (_ | _)) <;> rfl

/-- An OR whose value is asked for: true wins over a failure, whichever of the two it is (Rust `truth::connected`). -/
def either : Option Truth → Option Truth → Option Truth
  | some (some true), _ => some (some true)
  | _, some (some true) => some (some true)
  | some s, some t => some (disj s t)
  | _, _ => none

theorem either_comm (a b : Option Truth) : either a b = either b a := by
  rcases a with _ | (_ | (_ | _)) <;> rcases b with _ | (_ | (_ | _)) <;> rfl

theorem either_assoc (a b c : Option Truth) : either (either a b) c = either a (either b c) := by
  rcases a with _ | (_ | (_ | _)) <;> rcases b with _ | (_ | (_ | _)) <;> rcases c with _ | (_ | (_ | _)) <;> rfl

/-- NOT of an operand that can fail. -/
def opposite (t : Option Truth) : Option Truth := t.map neg

theorem opposite_both (a b : Option Truth) : opposite (both a b) = either (opposite a) (opposite b) := by
  rcases a with _ | (_ | (_ | _)) <;> rcases b with _ | (_ | (_ | _)) <;> rfl

theorem opposite_either (a b : Option Truth) : opposite (either a b) = both (opposite a) (opposite b) := by
  rcases a with _ | (_ | (_ | _)) <;> rcases b with _ | (_ | (_ | _)) <;> rfl

theorem either_true (a b : Option Truth) : either a b = some (some true) ↔ a = some (some true) ∨ b = some (some true) := by
  rcases a with _ | (_ | (_ | _)) <;> rcases b with _ | (_ | (_ | _)) <;> decide

theorem either_fails (a b : Option Truth) :
    either a b = none ↔ (a = none ∨ b = none) ∧ a ≠ some (some true) ∧ b ≠ some (some true) := by
  rcases a with _ | (_ | (_ | _)) <;> rcases b with _ | (_ | (_ | _)) <;> decide

/-! ## BETWEEN, IN, ANY and ALL

They mean what they mean when they are written out, also where a comparison fails. `x BETWEEN low AND high` is
`both (x ≥ low) (x ≤ high)`. `x IN (…)` and `x = ANY (…)` are the OR of the comparisons with the entries of the list or the
rows of the subquery, and ALL is the AND of them. -/

/-- The OR of comparisons that can fail. -/
def anyOf : List (Option Truth) → Option Truth
  | [] => some (some false)
  | c :: rest => either c (anyOf rest)

/-- The AND of comparisons that can fail. -/
def allOf : List (Option Truth) → Option Truth
  | [] => some (some true)
  | c :: rest => both c (allOf rest)

/-- A comparison that is true decides, whatever stands beside it. -/
theorem anyOf_true (cs : List (Option Truth)) : anyOf cs = some (some true) ↔ some (some true) ∈ cs := by
  induction cs with
  | nil => simp [anyOf]
  | cons c rest ih =>
    rw [anyOf, either_true, ih, List.mem_cons]
    exact or_congr_left ⟨Eq.symm, Eq.symm⟩

/-- An IN fails only where a comparison fails and none is true. -/
theorem anyOf_fails (cs : List (Option Truth)) : anyOf cs = none ↔ none ∈ cs ∧ some (some true) ∉ cs := by
  induction cs with
  | nil => simp [anyOf]
  | cons c rest ih =>
    rw [anyOf, either_fails]
    constructor
    · rintro ⟨fails, notTrue, restNotTrue⟩
      refine ⟨?_, ?_⟩
      · rcases fails with e | e
        · exact List.mem_cons.2 (Or.inl e.symm)
        · exact List.mem_cons.2 (Or.inr (ih.1 e).1)
      · intro m
        rcases List.mem_cons.1 m with e | m
        · exact notTrue e.symm
        · exact restNotTrue ((anyOf_true rest).2 m)
    · rintro ⟨fails, noneTrue⟩
      refine ⟨?_, fun e => noneTrue (List.mem_cons.2 (Or.inl e.symm)),
        fun e => noneTrue (List.mem_cons.2 (Or.inr ((anyOf_true rest).1 e)))⟩
      rcases List.mem_cons.1 fails with e | m
      · exact Or.inl e.symm
      · exact Or.inr (ih.2 ⟨m, fun t => noneTrue (List.mem_cons.2 (Or.inr t))⟩)

/-- The order of a list, or of the rows of a subquery, decides nothing. -/
theorem anyOf_perm {cs ds : List (Option Truth)} (h : cs.Perm ds) : anyOf cs = anyOf ds := by
  induction h with
  | nil => rfl
  | cons c _ ih => rw [anyOf, anyOf, ih]
  | swap c d rest =>
    rw [anyOf, anyOf, anyOf, anyOf, ← either_assoc, either_comm d c, either_assoc]
  | trans _ _ ih ih' => exact ih.trans ih'

/-- `x <> ALL (…)` is `NOT (x = ANY (…))`: NOT IN fails and is unknown where IN is. -/
theorem allOf_opposite (cs : List (Option Truth)) : allOf (cs.map opposite) = opposite (anyOf cs) := by
  induction cs with
  | nil => rfl
  | cons c rest ih => rw [List.map_cons, allOf, anyOf, ih, opposite_either]

/-- The comparisons read one after the other behind `read`, up to one that is true (Rust `truth::joined` in a loop). -/
def readUntil : Option Truth → List (Option Truth) → Option Truth
  | some (some true), _ => some (some true)
  | read, [] => read
  | read, c :: rest => readUntil (either read c) rest

/-- To stop there gives the OR of them all. -/
theorem readUntil_anyOf (read : Option Truth) (cs : List (Option Truth)) : readUntil read cs = either read (anyOf cs) := by
  induction cs generalizing read with
  | nil => rcases read with _ | (_ | (_ | _)) <;> rfl
  | cons c rest ih =>
    rcases read with _ | (_ | (_ | _)) <;>
      first | rfl | (rw [readUntil, ih, anyOf, either_assoc]; all_goals simp)

/-- `x BETWEEN 1/0 AND 5` is false where `x` is greater than 5. -/
theorem a_failing_bound_is_let_go : both none (some (some false)) = some (some false) := rfl

/-- Planted error: a bound that fails at once. It is another answer than the written-out form has. -/
theorem a_bound_that_fails_at_once_is_another_answer :
    ((none : Option Truth).bind fun lower => (some (some false) : Option Truth).map (conj lower)) ≠
      both none (some (some false)) := by
  decide

theorem either_left_comm (a b c : Option Truth) : either a (either b c) = either b (either a c) := by
  rw [← either_assoc, either_comm a b, either_assoc]

/-- The comparisons that a table answers, and then the others, give the answer of the list as it is written, whichever go to
the table: a match wins over every failure, and a failure over unknown (Rust `failing_candidates_apart`). -/
theorem a_split_list_is_the_written_one (table : Option Truth → Bool) : ∀ cs : List (Option Truth),
    either (anyOf (cs.filter table)) (anyOf (cs.filter fun c => !table c)) = anyOf cs
  | [] => rfl
  | c :: rest => by
    have ih := a_split_list_is_the_written_one table rest
    cases h : table c with
    | true =>
      have kept : (c :: rest).filter table = c :: rest.filter table := List.filter_cons_of_pos h
      have left : (c :: rest).filter (fun c => !table c) = rest.filter fun c => !table c :=
        List.filter_cons_of_neg (by simp [h])
      rw [kept, left]
      exact (either_assoc _ _ _).trans (congrArg (either c) ih)
    | false =>
      have left : (c :: rest).filter table = rest.filter table := List.filter_cons_of_neg (by simp [h])
      have kept : (c :: rest).filter (fun c => !table c) = c :: rest.filter fun c => !table c :=
        List.filter_cons_of_pos (by simp [h])
      rw [kept, left]
      exact (either_left_comm _ _ _).trans (congrArg (either c) ih)

/-- A mark that asks only the pairs that `met` keeps is the mark of all pairs, where each other pair is false (Rust
`mark::SharedBatchMark`, which finds the pairs by the hash of a key; Verus `mark_pairs`). -/
theorem a_hashed_mark_is_the_mark {β : Type} (met : β → Bool) (pair : β → Option Truth)
    (left : ∀ b, met b = false → pair b = some (some false)) : ∀ rows : List β,
    anyOf ((rows.filter met).map pair) = anyOf (rows.map pair)
  | [] => rfl
  | b :: rest => by
    have ih := a_hashed_mark_is_the_mark met pair left rest
    cases h : met b with
    | true =>
      have kept : (b :: rest).filter met = b :: rest.filter met := List.filter_cons_of_pos h
      rw [kept]
      exact congrArg (either (pair b)) ih
    | false =>
      have dropped : (b :: rest).filter met = rest.filter met := List.filter_cons_of_neg (by simp [h])
      rw [dropped, ih]
      show anyOf (rest.map pair) = either (pair b) (anyOf (rest.map pair))
      rw [left b h]
      rcases anyOf (rest.map pair) with _ | (_ | (_ | _)) <;> rfl

theorem a_table_that_cannot_fail_is_its_mark {α β : Type} (on : α → β → Truth) (a : α) : ∀ rows : List β,
    anyOf (rows.map fun b => some (on a b)) = some (markOf on a rows)
  | [] => rfl
  | b :: rest => by
    show either (some (on a b)) (anyOf (rest.map fun b => some (on a b))) = some (disj (on a b) (markOf on a rest))
    rw [a_table_that_cannot_fail_is_its_mark on a rest]
    rcases on a b with _ | (_ | _) <;> rcases markOf on a rest with _ | (_ | _) <;> rfl

/-- A table that holds a failing candidate fails beside a match, where the list written out is true. -/
theorem a_failing_candidate_leaves_the_table : anyOf [some (some true), none] = some (some true) := rfl

/-- Planted error: a pair whose comparison is unknown is left out, because its key is NULL. -/
theorem an_unknown_pair_counts : anyOf [some none] ≠ anyOf [] := by decide

/-- Planted error: a pair that fails is left out. -/
theorem a_failing_pair_counts : anyOf [none] ≠ anyOf [] := by decide

/-- `b` is tested only where `a` admits the row (Rust `can_fail::tested_in_order`). -/
def andThen (a b : Option Truth) : Option Truth := a.bind fun s =>
  match admits s with
  | true => b
  | false => some (some false)

/-- Two conjuncts of one WHERE or ON, of which only true counts: one that is false or unknown wins over a failure (Rust
`Connective::Every`). -/
def every : Option Truth → Option Truth → Option Truth
  | some s, some t => some (conj s t)
  | some (some true), none => none
  | some _, none => some (some false)
  | none, some (some true) => none
  | none, some _ => some (some false)
  | none, none => none

/-- A pair is false where an equality of the condition that cannot fail is not true, whatever the other conjuncts and the
comparison give, a failure included. So a key may leave it out (`a_hashed_mark_is_the_mark`). -/
theorem a_pair_without_its_key_is_false (key : Truth) (rest comparison : Option Truth) (h : admits key = false) :
    andThen (every (some key) rest) comparison = some (some false) := by
  rcases key with _ | (_ | _) <;> rcases rest with _ | (_ | (_ | _)) <;>
    first | rfl | exact absurd h (by decide)

theorem every_comm (a b : Option Truth) : every a b = every b a := by
  rcases a with _ | (_ | (_ | _)) <;> rcases b with _ | (_ | (_ | _)) <;> rfl

theorem every_assoc (a b c : Option Truth) : every (every a b) c = every a (every b c) := by
  rcases a with _ | (_ | (_ | _)) <;> rcases b with _ | (_ | (_ | _)) <;> rcases c with _ | (_ | (_ | _)) <;> rfl

/-- Once a join key fails, each remaining conjunct may veto the pair with false or unknown. -/
theorem failed_key_cons (a b : Option Truth) :
    every none (every a b) = none ↔
      (a = none ∨ a = some (some true)) ∧ every none b = none := by
  rcases a with _ | (_ | (_ | _)) <;> rcases b with _ | (_ | (_ | _)) <;> decide

/-- Skipping other failed keys preserves the first error exactly when every valued conjunct passes. -/
theorem failed_key_pair (rest : List (Option Truth)) :
    every none (rest.foldr every (some (some true))) = none ↔
      ∀ test ∈ rest, test = none ∨ test = some (some true) := by
  induction rest with
  | nil => simp [every]
  | cons a rest ih =>
    rw [List.foldr_cons, failed_key_cons, ih]
    simp

/-- Separating hash keys from residual comparisons may reorder the ON conjuncts. -/
theorem every_perm {cs ds : List (Option Truth)} (h : cs.Perm ds) (tail : Option Truth) :
    cs.foldr every tail = ds.foldr every tail := by
  induction h with
  | nil => rfl
  | cons c _ ih => rw [List.foldr_cons, List.foldr_cons, ih]
  | swap c d rest =>
    simp only [List.foldr_cons]
    rw [← every_assoc, every_comm d c, every_assoc]
  | trans _ _ ih ih' => exact ih.trans ih'

/-- For a failed projection, both the remaining keys and the residuals must let the error through.
The failed key may occur anywhere in the original condition. -/
theorem failed_key_and_residuals {condition keys residuals : List (Option Truth)}
    (split : condition.Perm (none :: (keys ++ residuals))) :
    condition.foldr every (some (some true)) = none ↔
      (∀ key ∈ keys, key = none ∨ key = some (some true)) ∧
      (∀ test ∈ residuals, test = none ∨ test = some (some true)) := by
  rw [every_perm split, List.foldr_cons, failed_key_pair]
  constructor
  · intro pass
    exact ⟨fun k hk => pass k (List.mem_append.mpr (Or.inl hk)),
      fun t ht => pass t (List.mem_append.mpr (Or.inr ht))⟩
  · rintro ⟨left, right⟩ t ht
    exact (List.mem_append.mp ht).elim (left t) (right t)

/-- Failed rows are gathered from a single page with their original coordinates and first errors. -/
def failedRow {E : Type} (row : Nat) (failure : Option E) : Option ((Nat × Nat) × E) :=
  failure.map fun first => ((0, row), first)

theorem compact_failed_rows {E : Type} (rows : List (Nat × Option E)) (page row : Nat) (error : E) :
    ((page, row), error) ∈ rows.filterMap (fun entry => failedRow entry.1 entry.2) ↔
      page = 0 ∧ (row, some error) ∈ rows := by
  constructor
  · intro retained
    obtain ⟨⟨source, failure⟩, included, kept⟩ := List.mem_filterMap.mp retained
    cases failure with
    | none => cases kept
    | some first =>
      change some ((0, source), first) = some ((page, row), error) at kept
      obtain ⟨coordinate, rfl⟩ := Prod.mk.inj (Option.some.inj kept)
      obtain ⟨rfl, rfl⟩ := Prod.mk.inj coordinate
      exact ⟨rfl, included⟩
  · rintro ⟨rfl, included⟩
    exact List.mem_filterMap.mpr ⟨(row, some error), included, rfl⟩

/-- Renumbering after a successful row would attribute the next error to that success. -/
theorem compacting_does_not_renumber :
    [(0, none), (1, some true)].filterMap (fun entry => failedRow entry.1 entry.2) ≠
      [((0, 0), true)] := by decide

/-- Only row-local failures of fallible key projections enter the retry path. -/
def retryKeyRows (fallible localError : Bool) : Bool := fallible && localError

/-- Comparisons after the projected keys can veto a failed pair. -/
def needResidual (left right : Bool) (comparisons keys : Nat) : Bool :=
  (left || right) && decide (keys < comparisons)

/-- The residual evaluator takes a single predicate following the key prefix. -/
def singleResidual (comparisons keys : Nat) : Bool := decide (comparisons = keys + 1)

theorem single_residual_iff {α : Type} (keys tail : List α) :
    singleResidual (keys ++ tail).length keys.length = true ↔ ∃ test, tail = [test] := by
  simp only [singleResidual, decide_eq_true_eq, List.length_append, Nat.add_left_cancel_iff]
  cases tail with
  | nil => simp
  | cons test rest => cases rest <;> simp

/-- A retried key must keep the predicate accepted by the residual evaluator. -/
theorem retry_keeps_single_residual {comparisons keys : Nat} {left right : Bool}
    (retry : (left || right) = true) (one : singleResidual comparisons keys = true) :
    needResidual left right comparisons keys = true := by
  have size : comparisons = keys + 1 := by simpa [singleResidual] using one
  simp [needResidual, retry, size]

/-- At a retried pair, retaining the residual only when the layout asks for it preserves
the failure of the original ON, including when the failed key moved. -/
theorem retry_preserves_failure {condition keys residuals : List (Option Truth)}
    (split : condition.Perm (none :: (keys ++ residuals))) (left right localError : Bool)
    (retry : retryKeyRows left localError = true ∨ retryKeyRows right localError = true) :
    let kept := if needResidual left right condition.length (keys.length + 1) then residuals else []
    condition.foldr every (some (some true)) = none ↔
      (∀ key ∈ keys, key = none ∨ key = some (some true)) ∧
      (∀ test ∈ kept, test = none ∨ test = some (some true)) := by
  have fallible : (left || right) = true := by
    cases left <;> cases right <;> simp_all [retryKeyRows]
  have retained : (if needResidual left right condition.length (keys.length + 1) then residuals else []) =
      residuals := by
    rw [split.length_eq]
    cases residuals with
    | nil => simp
    | cons test tail =>
      have more : keys.length + 1 < (none :: (keys ++ test :: tail)).length := by
        simp only [List.length_cons, List.length_append]
        omega
      rw [needResidual, fallible, decide_eq_true more] <;> rfl
  dsimp only
  rw [retained]
  exact failed_key_and_residuals split

/-- A page of the opposite input witnesses that an error can affect a cross product. -/
def crossWitness (rows : Nat) : Bool := decide (0 < rows)

theorem cross_failure_observed {A B : Type} (row : A) (pages : List (List B)) :
    pages.any (fun page => crossWitness page.length) = true ↔ cross [row] pages.flatten ≠ [] := by
  induction pages with
  | nil => simp [cross]
  | cons page rest ih =>
    cases page with
    | nil => simpa [List.any_cons, crossWitness] using ih
    | cons first tail =>
      constructor
      · intro _
        simp [cross]
      · intro _
        simp [List.any_cons, crossWitness]

/-- On right failure the buffered input stands on the left of the product.
Empty pages are harmless in either position. -/
theorem buffered_cross_failure_observed {A B : Type} (pages : List (List A)) (row : B) :
    pages.any (fun page => crossWitness page.length) = true ↔ cross pages.flatten [row] ≠ [] := by
  rw [cross_failure_observed row pages]
  cases pages.flatten <;> simp [cross]

/-- Equivalently a streaming probe can stop at the first page with a row.
The suffix after that page never needs to be read. -/
theorem cross_failure_first_witness {A B : Type} (row : A) (pages : List (List B)) :
    cross [row] pages.flatten ≠ [] ↔
      ∃ (before : List (List B)) (page : List B) (after : List (List B)), pages = before ++ (page :: after) ∧
        (∀ p ∈ before, p = []) ∧ crossWitness page.length = true := by
  rw [← cross_failure_observed]
  constructor
  · induction pages with
    | nil => simp
    | cons page rest ih =>
      cases page with
      | nil =>
        intro h
        obtain ⟨before, page, after, split, empty, found⟩ :=
          ih (by simpa [List.any_cons, crossWitness] using h)
        refine ⟨[] :: before, page, after, ?_, ?_, found⟩
        · simp [split]
        · intro p hp
          rcases List.mem_cons.mp hp with rfl | mem
          · rfl
          · exact empty p mem
      | cons first tail =>
        intro _
        exact ⟨[], first :: tail, rest, rfl, by simp, by simp [crossWitness]⟩
  · rintro ⟨before, page, after, rfl, _, found⟩
    exact List.any_eq_true.mpr ⟨page, by simp, found⟩

/-- An unmatched anti or preserved probe row contributes to an empty build. -/
def readsProbeAlone (anti kept : Bool) : Bool :=
  if anti then OuterJoin.keepsMember false false else OuterJoin.extendsProbe kept false

def ignoresProbeError (buildRows : Nat) (alone : Bool) : Bool := buildRows == 0 && !alone

/-- Discarding a probe error requires an empty build and no observable output for the probe row. -/
theorem empty_build_probe_error {Left Right : Type} (on : Left → Right → Truth)
    (row : Left) (build : List Right) (anti kept : Bool) :
    ignoresProbeError build.length (readsProbeAlone anti kept) = true ↔
      build = [] ∧ (if anti then OuterJoin.antiJoin on [row] build = []
        else OuterJoin.probeOutput kept on row build = []) := by
  cases build <;> cases anti <;> cases kept <;>
    simp [ignoresProbeError, readsProbeAlone, OuterJoin.keepsMember, OuterJoin.extendsProbe,
      OuterJoin.antiJoin, OuterJoin.matched, OuterJoin.probeOutput]

/-- A false residual must still be checked when a later key fails. -/
theorem discarding_a_residual_exposes_a_failure :
    [some (some false), none].foldr every (some (some true)) ≠
      [none].foldr every (some (some true)) := by decide

/-- SQL NULL vetoes a pair even in the presence of two failed keys. -/
theorem unknown_vetoes_failed_keys :
    every none ([none, some none].foldr every (some (some true))) = some (some false) := by
  rfl

theorem admits_every (a b : Option Truth) : admits (value (every a b)) = admits (conj (value a) (value b)) := by
  rcases a with _ | (_ | (_ | _)) <;> rcases b with _ | (_ | (_ | _)) <;> rfl

theorem admits_andThen (a b : Option Truth) : admits (value (andThen a b)) = admits (conj (value a) (value b)) := by
  rcases a with _ | (_ | (_ | _)) <;> rcases b with _ | (_ | (_ | _)) <;> rfl

/-- A failure beside a predicate that admits the row is a failure of the two. -/
theorem every_fails_beside {a b : Option Truth} (h : a = none) (passes : admits (value b) = true) : every a b = none := by
  subst h
  rcases b with _ | (_ | (_ | _))
  · rfl
  · exact absurd passes (by decide)
  · exact absurd passes (by decide)
  · rfl

theorem every_fails {a b : Option Truth} (h : every a b = none) : a = none ∨ b = none := by
  cases a with
  | none => exact Or.inl rfl
  | some s =>
    cases b with
    | none => exact Or.inr rfl
    | some t =>
      change some (conj s t) = none at h
      exact nomatch h

/-- A condition fails only where the value of its AND would. -/
theorem every_fails_as_both {a b : Option Truth} (h : every a b = none) : both a b = none := by
  rcases a with _ | (_ | (_ | _)) <;> rcases b with _ | (_ | (_ | _)) <;> first | rfl | exact (Option.some_ne_none _ h).elim

theorem andThen_fails {a b : Option Truth} (h : andThen a b = none) :
    a = none ∨ (admits (value a) = true ∧ b = none) := by
  rcases a with _ | (_ | (_ | _))
  · exact Or.inl rfl
  · change some (some false) = none at h
    exact nomatch h
  · change some (some false) = none at h
    exact nomatch h
  · exact Or.inr ⟨rfl, h⟩

/-! ## Plans that can fail -/

/-- The operators of `Plan.Logical`, where a selection, a condition and a projection can fail. `ok r` says that a
projection has a value for each of its columns. -/
inductive Fallible (Row : Type) where
  | rows (stored : List Row)
  | select (p : Test Row) (input : Fallible Row)
  | project (f : Row → Row) (ok : Row → Bool) (input : Fallible Row)
  | expand (source : Row → List Row) (input : Fallible Row)
  | join (kind : JoinKind) (on : Row → Row → Option Truth) (make : Option Row × Option Row → Row)
      (left right : Fallible Row)
  | append (left right : Fallible Row)
  | set (op : SetOperator) (left right : Fallible Row)
  | distinct (input : Fallible Row)
  | group (g : Grouping Row) (input : Fallible Row)
  | total (t : Total Row) (input : Fallible Row)
  | sort (le : Row → Row → Bool) (input : Fallible Row)
  | slice (offset : Nat) (fetch : Option Nat) (input : Fallible Row)

/-- The plan where nothing fails. -/
def Fallible.settled : Fallible Row → Logical Row
  | .rows stored => .rows stored
  | .select p q => .select (fun r => value (p r)) q.settled
  | .project f _ q => .project f q.settled
  | .expand source q => .expand source q.settled
  | .join kind on make l r => .join ⟨kind, fun a b => value (on a b), make⟩ l.settled r.settled
  | .append l r => .append l.settled r.settled
  | .set op l r => .set op l.settled r.settled
  | .distinct q => .distinct q.settled
  | .group g q => .group g q.settled
  | .total t q => .total t q.settled
  | .sort le q => .sort le q.settled
  | .slice offset fetch q => .slice offset fetch q.settled

/-- Whether the query as written can fail. The condition of a join is asked for each pair of rows. -/
def Fallible.Fails : Fallible Row → Prop
  | .rows _ => False
  | .select p q => q.Fails ∨ ∃ x r, Allows q.settled x ∧ r ∈ x ∧ p r = none
  | .project _ ok q => q.Fails ∨ ∃ x r, Allows q.settled x ∧ r ∈ x ∧ ok r = false
  | .join _ on _ l r => (l.Fails ∨ r.Fails) ∨
      ∃ x y a b, Allows l.settled x ∧ Allows r.settled y ∧ a ∈ x ∧ b ∈ y ∧ on a b = none
  | .append l r | .set _ l r => l.Fails ∨ r.Fails
  | .expand _ q | .distinct q | .group _ q | .total _ q | .sort _ q | .slice _ _ q => q.Fails

/-- The law of a rewrite. -/
structure Faithful (new old : Fallible Row) : Prop where
  rows : Refines new.settled old.settled
  failures : new.Fails → old.Fails

theorem Faithful.refl (q : Fallible Row) : Faithful q q := ⟨Refines.refl _, id⟩

theorem Faithful.trans {a b c : Fallible Row} (h : Faithful a b) (k : Faithful b c) : Faithful a c :=
  ⟨h.rows.trans k.rows, fun f => k.failures (h.failures f)⟩

/-! ## A step may be made anywhere -/

theorem faithful_select (p : Test Row) {a b : Fallible Row} (h : Faithful a b) :
    Faithful (.select p a) (.select p b) := by
  refine ⟨refines_select _ h.rows, ?_⟩
  rintro (f | ⟨x, r, hx, m, e⟩)
  · exact Or.inl (h.failures f)
  · exact Or.inr ⟨x, r, h.rows x hx, m, e⟩

theorem faithful_project (f : Row → Row) (ok : Row → Bool) {a b : Fallible Row} (h : Faithful a b) :
    Faithful (.project f ok a) (.project f ok b) := by
  refine ⟨refines_project f h.rows, ?_⟩
  rintro (g | ⟨x, r, hx, m, e⟩)
  · exact Or.inl (h.failures g)
  · exact Or.inr ⟨x, r, h.rows x hx, m, e⟩

theorem faithful_join (kind : JoinKind) (on : Row → Row → Option Truth) (make : Option Row × Option Row → Row)
    {a a' b b' : Fallible Row} (h : Faithful a a') (k : Faithful b b') :
    Faithful (.join kind on make a b) (.join kind on make a' b') := by
  refine ⟨refines_join _ h.rows k.rows, ?_⟩
  rintro ((f | f) | ⟨x, y, u, v, hx, hy, mu, mv, e⟩)
  · exact Or.inl (Or.inl (h.failures f))
  · exact Or.inl (Or.inr (k.failures f))
  · exact Or.inr ⟨x, y, u, v, h.rows x hx, k.rows y hy, mu, mv, e⟩

theorem faithful_expand (source : Row → List Row) {a b : Fallible Row} (h : Faithful a b) :
    Faithful (.expand source a) (.expand source b) := ⟨refines_expand source h.rows, h.failures⟩

theorem faithful_append {a a' b b' : Fallible Row} (h : Faithful a a') (k : Faithful b b') :
    Faithful (.append a b) (.append a' b') := ⟨refines_append h.rows k.rows, Or.imp h.failures k.failures⟩

theorem faithful_set (op : SetOperator) {a a' b b' : Fallible Row} (h : Faithful a a') (k : Faithful b b') :
    Faithful (.set op a b) (.set op a' b') := ⟨refines_set op h.rows k.rows, Or.imp h.failures k.failures⟩

theorem faithful_distinct {a b : Fallible Row} (h : Faithful a b) : Faithful (.distinct a) (.distinct b) :=
  ⟨refines_distinct h.rows, h.failures⟩

theorem faithful_group (g : Grouping Row) {a b : Fallible Row} (h : Faithful a b) : Faithful (.group g a) (.group g b) :=
  ⟨refines_group g h.rows, h.failures⟩

theorem faithful_total (t : Total Row) {a b : Fallible Row} (h : Faithful a b) : Faithful (.total t a) (.total t b) :=
  ⟨refines_total t h.rows, h.failures⟩

theorem faithful_sort (le : Row → Row → Bool) {a b : Fallible Row} (h : Faithful a b) :
    Faithful (.sort le a) (.sort le b) := ⟨refines_sort le h.rows, h.failures⟩

theorem faithful_slice (offset : Nat) (fetch : Option Nat) {a b : Fallible Row} (h : Faithful a b) :
    Faithful (.slice offset fetch a) (.slice offset fetch b) := ⟨refines_slice offset fetch h.rows, h.failures⟩

/-! ## The steps -/

/-- Production's `infallible`: a truth value for each row. -/
def Never (p : Test Row) : Prop := ∀ r, p r ≠ none

/-- Like `unnest_step::row_output`, outer expansion emits the parent with absent child columns
when the list is empty. -/
def outerExpansion (source : Row → List Row) (absent : Row → Row) (a : Row) : List Row :=
  match source a with
  | [] => [absent a]
  | b :: rest => b :: rest

omit [DecidableEq Row] in
theorem outer_expansion_has_output (source : Row → List Row) (absent : Row → Row) (a : Row) :
    ∃ b, b ∈ outerExpansion source absent a := by
  unfold outerExpansion
  cases source a with
  | nil => exact ⟨absent a, List.mem_cons_self⟩
  | cons b rest => exact ⟨b, List.mem_cons_self⟩

/-- `Step new old` puts `new` in the place of `old`. The names are those of `Plan.Rule`. -/
inductive Step : Fallible Row → Fallible Row → Prop where
  /-- The projection then computes fewer rows. -/
  | selectBelowProject (p : Test Row) (f : Row → Row) (ok : Row → Bool) (q : Fallible Row) :
      Step (.project f ok (.select (fun r => p (f r)) q)) (.select p (.project f ok q))
  /-- The upper predicate stays behind the lower one. -/
  | mergeSelections (p p' : Test Row) (q : Fallible Row) :
      Step (.select (fun r => andThen (p' r) (p r)) q) (.select p (.select p' q))
  /-- The lower conjunct meets rows for which the upper one is false, so it is one that cannot fail. Those that can stay
  one selection, in any order (`restateSelection`, `every_comm`). -/
  | splitSelection (p p' : Test Row) (never : Never p') (q : Fallible Row) :
      Step (.select p (.select p' q)) (.select (fun r => every (p r) (p' r)) q)
  /-- The upper predicate then meets the rows that the lower one leaves out. -/
  | swapSelections (p p' : Test Row) (never : Never p') (q : Fallible Row) :
      Step (.select p (.select p' q)) (.select p' (.select p q))
  | restateSelection (p p' : Test Row) (same : ∀ r, admits (value (p r)) = admits (value (p' r)))
      (failing : ∀ r, p' r = none → p r = none) (q : Fallible Row) : Step (.select p' q) (.select p q)
  | selectAll (p : Test Row) (all : ∀ r, admits (value (p r)) = true) (q : Fallible Row) : Step q (.select p q)
  | selectNone (p : Test Row) (none' : ∀ r, admits (value (p r)) = false) (rows : List Row) :
      Step (.rows []) (.select p (.rows rows))
  | restrictBelowProject (p weaker : Test Row) (never : Never weaker) (f : Row → Row) (ok : Row → Bool)
      (kept : ∀ r, admits (value (p (f r))) = true → admits (value (weaker r)) = true) (q : Fallible Row) :
      Step (.select p (.project f ok (.select weaker q))) (.select p (.project f ok q))
  /-- The join leaves out the rows that no row of the other side matches. -/
  | selectBelowJoinLeft (kind : JoinKind) (allowed : kind.selectionMoves true = true) (on : Row → Row → Option Truth)
      (make : Option Row × Option Row → Row) (p : Test Row) (never : Never p) (own : Option Row → Option Truth)
      (reads : ∀ x, p (make x) = own x.1) (l r : Fallible Row) :
      Step (.join kind on make (.select (fun a => own (some a)) l) r) (.select p (.join kind on make l r))
  | selectBelowJoinRight (kind : JoinKind) (notSemi : kind ≠ .semi) (notAnti : kind ≠ .anti)
      (allowed : kind.selectionMoves false = true) (on : Row → Row → Option Truth)
      (make : Option Row × Option Row → Row) (p : Test Row) (never : Never p) (own : Option Row → Option Truth)
      (reads : ∀ x, p (make x) = own x.2) (l r : Fallible Row) :
      Step (.join kind on make l (.select (fun b => own (some b)) r)) (.select p (.join kind on make l r))
  /-- A left join leaves out no left row, so a predicate that can fail meets the rows that it met before. The right side
  must have an answer, as every plan of production has. -/
  | selectBelowKept (on : Row → Row → Option Truth) (make : Option Row × Option Row → Row) (p : Test Row)
      (own : Option Row → Option Truth) (reads : ∀ x, p (make x) = own x.1) (l r : Fallible Row)
      (answers : ∃ y, Allows r.settled y) :
      Step (.join .left on make (.select (fun a => own (some a)) l) r) (.select p (.join .left on make l r))
  /-- The other side can have no row, and then no pair asks the condition. -/
  | conditionIntoLeft (kind : JoinKind) (allowed : kind.conditionMoves true = true) (on : Row → Row → Option Truth)
      (p : Test Row) (never : Never p) (make : Option Row × Option Row → Row) (l r : Fallible Row) :
      Step (.join kind on make (.select p l) r) (.join kind (fun a b => every (on a b) (p a)) make l r)
  | conditionIntoRight (kind : JoinKind) (allowed : kind.conditionMoves false = true) (on : Row → Row → Option Truth)
      (p : Test Row) (never : Never p) (make : Option Row × Option Row → Row) (l r : Fallible Row) :
      Step (.join kind on make l (.select p r)) (.join kind (fun a b => every (on a b) (p b)) make l r)
  /-- A predicate that can fail joins no condition that leaves out a pair. -/
  | selectIntoCondition (on : Row → Row → Option Truth) (make : Option Row × Option Row → Row) (p : Test Row)
      (own : Row → Row → Option Truth) (reads : ∀ a b, p (make (some a, some b)) = own a b)
      (asked : ∀ a b, own a b = none → admits (value (on a b)) = true) (l r : Fallible Row) :
      Step (.join .inner (fun a b => every (own a b) (on a b)) make l r) (.select p (.join .inner on make l r))
  | restateCondition (kind : JoinKind) (on on' : Row → Row → Option Truth)
      (same : ∀ a b, admits (value (on a b)) = admits (value (on' a b))) (failing : ∀ a b, on' a b = none → on a b = none)
      (make : Option Row × Option Row → Row) (l r : Fallible Row) :
      Step (.join kind on' make l r) (.join kind on make l r)
  | selectBelowExpand (source : Row → List Row) (p own : Test Row) (never : Never own)
      (reads : ∀ a, ∀ b ∈ source a, p b = own a) (q : Fallible Row) :
      Step (.expand source (.select own q)) (.select p (.expand source q))
  /-- An outer UNNEST gives the upper predicate a witness for every input, including a failed test. -/
  | selectBelowOuterExpand (source : Row → List Row) (absent : Row → Row) (p own : Test Row)
      (reads : ∀ a, ∀ b ∈ outerExpansion source absent a, p b = own a) (q : Fallible Row) :
      Step (.expand (outerExpansion source absent) (.select own q))
        (.select p (.expand (outerExpansion source absent) q))
  | selectBelowSort (le : Row → Row → Bool) (trans : ∀ a b c, le a b = true → le b c = true → le a c = true)
      (total : ∀ a b, (le a b || le b a) = true) (p : Test Row) (never : Never p) (q : Fallible Row) :
      Step (.sort le (.select p q)) (.select p (.sort le q))
  /-- The projection then computes only the page. -/
  | sliceBelowProject (offset : Nat) (fetch : Option Nat) (f : Row → Row) (ok : Row → Bool) (q : Fallible Row) :
      Step (.project f ok (.slice offset fetch q)) (.slice offset fetch (.project f ok q))
  | fuseSlices (outer inner fetch count : Option Nat)
      (allowed : boundsFuse outer.isSome inner.isSome count.isSome = true) (q : Fallible Row) :
      Step (.slice ((outer.or inner).getD 0) fetch q) (.slice (outer.getD 0) fetch (.slice (inner.getD 0) count q))
  | crossIsInner (on : Row → Row → Option Truth) (make : Option Row × Option Row → Row) (l r : Fallible Row) :
      Step (.join .cross on make l r) (.join .inner on make l r)
  | innerIsCross (on : Row → Row → Option Truth) (make : Option Row × Option Row → Row) (l r : Fallible Row) :
      Step (.join .inner on make l r) (.join .cross on make l r)
  | sliceNothing (q : Fallible Row) : Step (.slice 0 none q) q
  | joinComm (on : Row → Row → Option Truth) (make : Option Row × Option Row → Row) (l r : Fallible Row) :
      Step (.join .inner (fun b a => on a b) (fun x => make (x.2, x.1)) r l) (.join .inner on make l r)
  /-- The other order asks its conditions for pairs that the first one never forms. -/
  | joinAssoc (first second first' second' : Row → Row → Option Truth) (never : ∀ a b, first' a b ≠ none)
      (never' : ∀ a b, second' a b ≠ none) (make outer make' outer' : Option Row × Option Row → Row)
      (accepts : ∀ a b c, (admits (value (first a b)) && admits (value (second (make (some a, some b)) c))) =
        (admits (value (first' b c)) && admits (value (second' a (make' (some b, some c))))))
      (builds : ∀ a b c, outer' (some a, some (make' (some b, some c))) = outer (some (make (some a, some b)), some c))
      (l m r : Fallible Row) :
      Step (.join .inner second' outer' l (.join .inner first' make' m r))
        (.join .inner second outer (.join .inner first make l m) r)
  | fuseProjects (f g : Row → Row) (ok ok' : Row → Bool) (q : Fallible Row) :
      Step (.project (fun r => f (g r)) (fun r => ok' r && ok (g r)) q) (.project f ok (.project g ok' q))
  /-- Each side drops only rows of no pair that the selection passes, so neither may fail for a row of its own. -/
  | selectBelowInner (on : Row → Row → Option Truth) (make : Option Row × Option Row → Row) (p left right : Test Row)
      (never : Never left) (never' : Never right)
      (splits : ∀ a b, admits (value (on a b)) = true → admits (value (p (make (some a, some b)))) =
        (admits (value (left a)) && admits (value (right b)))) (l r : Fallible Row) :
      Step (.join .inner on make (.select left l) (.select right r)) (.select p (.join .inner on make l r))
  /-- Both sides give all their rows to the selection, so it may be one that can fail. Each side must have an answer, as
  every plan of production has. -/
  | selectBelowAppend (p : Test Row) (l r : Fallible Row) (answers : ∃ x, Allows l.settled x)
      (answers' : ∃ y, Allows r.settled y) :
      Step (.append (.select p l) (.select p r)) (.select p (.append l r))
  | selectMembership (on : Row → Row → Option Truth) (make : Option Row × Option Row → Row) (member : Test Row)
      (never : Never member) (list : List Row)
      (says : ∀ a, admits (value (member a)) = RTDB.Query.OuterJoin.matched (fun a b => value (on a b)) a list)
      (l : Fallible Row) :
      Step (.project (fun a => make (some a, none)) (fun _ => true) (.select member l))
        (.join .semi on make l (.rows list))
  | distinctOnce (q : Fallible Row) : Step (.distinct q) (.distinct (.distinct q))

/-- Every step keeps the rows, and its plan fails only if the query could. -/
theorem step_faithful {new old : Fallible Row} (step : Step new old) : Faithful new old := by
  cases step with
  | selectBelowProject p f ok q =>
    refine ⟨rule_refines (.selectBelowProject (fun r => value (p r)) f q.settled), ?_⟩
    rintro ((h | ⟨x, r, hx, m, e⟩) | ⟨_, r, ⟨x, hx, rfl⟩, m, e⟩)
    · exact Or.inl (Or.inl h)
    · exact Or.inr ⟨x.map f, f r, ⟨x, hx, rfl⟩, List.mem_map.mpr ⟨r, m, rfl⟩, e⟩
    · exact Or.inl (Or.inr ⟨x, r, hx, (List.mem_filter.mp m).1, e⟩)
  | mergeSelections p p' q =>
    constructor
    · exact (rule_refines (.restateSelection (fun r => conj (value (p r)) (value (p' r)))
        (fun r => value (andThen (p' r) (p r))) (fun r => (congrArg admits (conj_comm _ _)).trans
          (admits_andThen (p' r) (p r)).symm) q.settled)).trans
          (rule_refines (.mergeSelections (fun r => value (p r)) (fun r => value (p' r)) q.settled))
    · rintro (h | ⟨x, r, hx, m, e⟩)
      · exact Or.inl (Or.inl h)
      · rcases andThen_fails e with below | ⟨passes, above⟩
        · exact Or.inl (Or.inr ⟨x, r, hx, m, below⟩)
        · exact Or.inr ⟨_, r, ⟨x, hx, rfl⟩, List.mem_filter.mpr ⟨m, passes⟩, above⟩
  | splitSelection p p' never q =>
    constructor
    · exact (rule_refines (.splitSelection (fun r => value (p r)) (fun r => value (p' r)) q.settled)).trans
        (rule_refines (.restateSelection (fun r => value (every (p r) (p' r)))
          (fun r => conj (value (p r)) (value (p' r))) (fun r => admits_every (p r) (p' r)) q.settled))
    · rintro ((h | ⟨x, r, hx, m, e⟩) | ⟨_, r, ⟨x, hx, rfl⟩, m, e⟩)
      · exact Or.inl h
      · exact absurd e (never r)
      · exact Or.inr ⟨x, r, hx, (List.mem_filter.mp m).1, every_fails_beside e (List.mem_filter.mp m).2⟩
  | swapSelections p p' never q =>
    refine ⟨rule_refines (.swapSelections (fun r => value (p r)) (fun r => value (p' r)) q.settled), ?_⟩
    rintro ((h | ⟨_, r, _, _, e⟩) | ⟨_, r, ⟨x, hx, rfl⟩, m, e⟩)
    · exact Or.inl (Or.inl h)
    · exact absurd e (never r)
    · exact Or.inl (Or.inr ⟨x, r, hx, (List.mem_filter.mp m).1, e⟩)
  | restateSelection p p' same failing q =>
    refine ⟨rule_refines (.restateSelection (fun r => value (p r)) (fun r => value (p' r)) same q.settled), ?_⟩
    rintro (h | ⟨x, r, hx, m, e⟩)
    · exact Or.inl h
    · exact Or.inr ⟨x, r, hx, m, failing r e⟩
  | selectAll p all q => exact ⟨rule_refines (.selectAll (fun r => value (p r)) all _), fun h => Or.inl h⟩
  | selectNone p none' rows =>
    exact ⟨rule_refines (.selectNone (fun r => value (p r)) none' rows), fun h => False.elim h⟩
  | restrictBelowProject p weaker never f ok kept q =>
    refine ⟨rule_refines (.restrictBelowProject (fun r => value (p r)) (fun r => value (weaker r)) f kept q.settled), ?_⟩
    rintro (((h | ⟨_, r, _, _, e⟩) | ⟨_, r, ⟨x, hx, rfl⟩, m, e⟩) | ⟨_, r, ⟨_, ⟨x, hx, rfl⟩, rfl⟩, m, e⟩)
    · exact Or.inl (Or.inl h)
    · exact absurd e (never r)
    · exact Or.inl (Or.inr ⟨x, r, hx, (List.mem_filter.mp m).1, e⟩)
    · obtain ⟨s, ms, rfl⟩ := List.mem_map.mp m
      exact Or.inr ⟨x.map f, f s, ⟨x, hx, rfl⟩, List.mem_map.mpr ⟨s, (List.mem_filter.mp ms).1, rfl⟩, e⟩
  | selectBelowJoinLeft kind allowed on make p never own reads l r =>
    constructor
    · exact rule_refines (.selectBelowJoinLeft ⟨kind, fun a b => value (on a b), make⟩ allowed (fun r => value (p r))
        (fun o => value (own o)) (fun x => congrArg value (reads x)) l.settled r.settled)
    · rintro (((h | ⟨_, a, _, _, e⟩) | h) | ⟨_, y, a, b, ⟨x, hx, rfl⟩, hy, ma, mb, e⟩)
      · exact Or.inl (Or.inl (Or.inl h))
      · exact absurd ((reads (some a, none)).trans e) (never _)
      · exact Or.inl (Or.inl (Or.inr h))
      · exact Or.inl (Or.inr ⟨x, y, a, b, hx, hy, (List.mem_filter.mp ma).1, mb, e⟩)
  | selectBelowJoinRight kind notSemi notAnti allowed on make p never own reads l r =>
    constructor
    · exact rule_refines (.selectBelowJoinRight ⟨kind, fun a b => value (on a b), make⟩ notSemi notAnti allowed
        (fun r => value (p r)) (fun o => value (own o)) (fun x => congrArg value (reads x)) l.settled r.settled)
    · rintro ((h | (h | ⟨_, b, _, _, e⟩)) | ⟨x, _, a, b, hx, ⟨y, hy, rfl⟩, ma, mb, e⟩)
      · exact Or.inl (Or.inl (Or.inl h))
      · exact Or.inl (Or.inl (Or.inr h))
      · exact absurd ((reads (none, some b)).trans e) (never _)
      · exact Or.inl (Or.inr ⟨x, y, a, b, hx, hy, ma, (List.mem_filter.mp mb).1, e⟩)
  | selectBelowKept on make p own reads l r answers =>
    constructor
    · exact rule_refines (.selectBelowJoinLeft ⟨.left, fun a b => value (on a b), make⟩ rfl (fun r => value (p r))
        (fun o => value (own o)) (fun x => congrArg value (reads x)) l.settled r.settled)
    · rintro (((h | ⟨x, a, hx, ma, e⟩) | h) | ⟨_, y, a, b, ⟨x, hx, rfl⟩, hy, ma, mb, e⟩)
      · exact Or.inl (Or.inl (Or.inl h))
      · obtain ⟨y, hy⟩ := answers
        obtain ⟨o, found⟩ :=
          RTDB.Query.OuterJoin.left_join_keeps_every_left_row (fun a b => value (on a b)) x y a ma
        have emitted : (some a, o) ∈ joined .left (fun a b => value (on a b)) x y := by
          show (some a, o) ∈ (RTDB.Query.OuterJoin.leftJoin (fun a b => value (on a b)) x y).map fun z => (some z.1, z.2)
          exact List.mem_map.mpr ⟨(a, o), found, rfl⟩
        exact Or.inr ⟨_, make (some a, o), ⟨x, y, hx, hy, List.Perm.refl _⟩, List.mem_map.mpr ⟨_, emitted, rfl⟩,
          (reads (some a, o)).trans e⟩
      · exact Or.inl (Or.inl (Or.inr h))
      · exact Or.inl (Or.inr ⟨x, y, a, b, hx, hy, (List.mem_filter.mp ma).1, mb, e⟩)
  | conditionIntoLeft kind allowed on p never make l r =>
    constructor
    · exact (rule_refines (.conditionIntoLeft kind allowed (fun a b => value (on a b)) (fun a => value (p a)) make
        l.settled r.settled)).trans (rule_refines (.restateCondition kind (fun a b => value (every (on a b) (p a)))
          (fun a b => conj (value (on a b)) (value (p a))) (fun a b => admits_every (on a b) (p a)) make
            l.settled r.settled))
    · rintro (((h | ⟨_, a, _, _, e⟩) | h) | ⟨_, y, a, b, ⟨x, hx, rfl⟩, hy, ma, mb, e⟩)
      · exact Or.inl (Or.inl h)
      · exact absurd e (never a)
      · exact Or.inl (Or.inr h)
      · exact Or.inr ⟨x, y, a, b, hx, hy, (List.mem_filter.mp ma).1, mb, every_fails_beside e (List.mem_filter.mp ma).2⟩
  | conditionIntoRight kind allowed on p never make l r =>
    constructor
    · exact (rule_refines (.conditionIntoRight kind allowed (fun a b => value (on a b)) (fun b => value (p b)) make
        l.settled r.settled)).trans (rule_refines (.restateCondition kind (fun a b => value (every (on a b) (p b)))
          (fun a b => conj (value (on a b)) (value (p b))) (fun a b => admits_every (on a b) (p b)) make
            l.settled r.settled))
    · rintro ((h | (h | ⟨_, b, _, _, e⟩)) | ⟨x, _, a, b, hx, ⟨y, hy, rfl⟩, ma, mb, e⟩)
      · exact Or.inl (Or.inl h)
      · exact Or.inl (Or.inr h)
      · exact absurd e (never b)
      · exact Or.inr ⟨x, y, a, b, hx, hy, ma, (List.mem_filter.mp mb).1, every_fails_beside e (List.mem_filter.mp mb).2⟩
  | selectIntoCondition on make p own reads asked l r =>
    constructor
    · exact (rule_refines (.restateCondition .inner (fun a b => conj (value (own a b)) (value (on a b)))
        (fun a b => value (every (own a b) (on a b))) (fun a b => (admits_every (own a b) (on a b)).symm) make
          l.settled r.settled)).trans (rule_refines (.selectIntoCondition (fun a b => value (on a b)) make
            (fun r => value (p r)) (fun a b => value (own a b)) (fun a b => congrArg value (reads a b))
              l.settled r.settled))
    · rintro (h | ⟨x, y, a, b, hx, hy, ma, mb, e⟩)
      · exact Or.inl (Or.inl h)
      · rcases every_fails e with mine | under
        · have emitted : make (some a, some b) ∈ (joined .inner (fun a b => value (on a b)) x y).map make := by
            rw [inner_rows]
            exact List.mem_flatMap.mpr
              ⟨a, ma, List.mem_map.mpr ⟨b, List.mem_filter.mpr ⟨mb, asked a b mine⟩, rfl⟩⟩
          exact Or.inr ⟨_, _, ⟨x, y, hx, hy, List.Perm.refl _⟩, emitted, (reads a b).trans mine⟩
        · exact Or.inl (Or.inr ⟨x, y, a, b, hx, hy, ma, mb, under⟩)
  | crossIsInner on make l r =>
    refine ⟨rule_refines (.crossIsInner (fun a b => value (on a b)) make l.settled r.settled), ?_⟩
    rintro (h | ⟨x, y, a, b, hx, hy, ma, mb, e⟩)
    · exact Or.inl h
    · exact Or.inr ⟨x, y, a, b, hx, hy, ma, mb, e⟩
  | innerIsCross on make l r =>
    refine ⟨rule_refines (.innerIsCross (fun a b => value (on a b)) make l.settled r.settled), ?_⟩
    rintro (h | ⟨x, y, a, b, hx, hy, ma, mb, e⟩)
    · exact Or.inl h
    · exact Or.inr ⟨x, y, a, b, hx, hy, ma, mb, e⟩
  | restateCondition kind on on' same failing make l r =>
    refine ⟨rule_refines (.restateCondition kind (fun a b => value (on a b)) (fun a b => value (on' a b)) same make
      l.settled r.settled), ?_⟩
    rintro (h | ⟨x, y, a, b, hx, hy, ma, mb, e⟩)
    · exact Or.inl h
    · exact Or.inr ⟨x, y, a, b, hx, hy, ma, mb, failing a b e⟩
  | selectBelowExpand source p own never reads q =>
    refine ⟨rule_refines (.selectBelowExpand source (fun r => value (p r)) (fun r => value (own r))
      (fun a b m => congrArg value (reads a b m)) q.settled), ?_⟩
    rintro (h | ⟨_, r, _, _, e⟩)
    · exact Or.inl h
    · exact absurd e (never r)
  | selectBelowOuterExpand source absent p own reads q =>
    refine ⟨rule_refines (.selectBelowExpand (outerExpansion source absent)
      (fun r => value (p r)) (fun r => value (own r))
      (fun a b m => congrArg value (reads a b m)) q.settled), ?_⟩
    rintro (h | ⟨x, a, hx, ma, e⟩)
    · exact Or.inl h
    · obtain ⟨b, mb⟩ := outer_expansion_has_output source absent a
      exact Or.inr ⟨x.flatMap (outerExpansion source absent), b, ⟨x, hx, List.Perm.refl _⟩,
        List.mem_flatMap.mpr ⟨a, ma, mb⟩, (reads a b mb).trans e⟩
  | selectBelowSort le trans total p never q =>
    refine ⟨rule_refines (.selectBelowSort le trans total (fun r => value (p r)) q.settled), ?_⟩
    rintro (h | ⟨_, r, _, _, e⟩)
    · exact Or.inl h
    · exact absurd e (never r)
  | sliceBelowProject offset fetch f ok q =>
    refine ⟨rule_refines (.sliceBelowProject offset fetch f q.settled), ?_⟩
    rintro (h | ⟨_, r, ⟨x, hx, rfl⟩, m, e⟩)
    · exact Or.inl h
    · refine Or.inr ⟨x, r, hx, ?_, e⟩
      cases fetch with
      | none => exact List.mem_of_mem_drop m
      | some count => exact List.mem_of_mem_drop (List.mem_of_mem_take m)
  | fuseSlices outer inner fetch count allowed q =>
    exact ⟨rule_refines (.fuseSlices outer inner fetch count allowed q.settled), fun h => h⟩
  | sliceNothing => exact ⟨rule_refines (.sliceNothing old.settled), fun h => h⟩
  | joinComm on make l r =>
    refine ⟨rule_refines (.joinComm (fun a b => value (on a b)) make l.settled r.settled), ?_⟩
    rintro ((h | h) | ⟨y, x, b, a, hy, hx, mb, ma, e⟩)
    · exact Or.inl (Or.inr h)
    · exact Or.inl (Or.inl h)
    · exact Or.inr ⟨x, y, a, b, hx, hy, ma, mb, e⟩
  | joinAssoc first second first' second' never never' make outer make' outer' accepts builds l m r =>
    refine ⟨rule_refines (.joinAssoc (fun a b => value (first a b)) (fun a b => value (second a b))
      (fun a b => value (first' a b)) (fun a b => value (second' a b)) make outer make' outer' accepts builds
        l.settled m.settled r.settled), ?_⟩
    rintro ((h | ((h | h) | ⟨_, _, a, b, _, _, _, _, e⟩)) | ⟨_, _, a, b, _, _, _, _, e⟩)
    · exact Or.inl (Or.inl (Or.inl (Or.inl h)))
    · exact Or.inl (Or.inl (Or.inl (Or.inr h)))
    · exact Or.inl (Or.inr h)
    · exact absurd e (never a b)
    · exact absurd e (never' a b)
  | fuseProjects f g ok ok' q =>
    refine ⟨rule_refines (.fuseProjects f g q.settled), ?_⟩
    rintro (h | ⟨x, r, hx, m, e⟩)
    · exact Or.inl (Or.inl h)
    · cases first : ok' r with
      | false => exact Or.inl (Or.inr ⟨x, r, hx, m, first⟩)
      | true =>
        have second : ok (g r) = false := by
          have e : (ok' r && ok (g r)) = false := e
          rwa [first, Bool.true_and] at e
        exact Or.inr ⟨x.map g, g r, ⟨x, hx, rfl⟩, List.mem_map.mpr ⟨r, m, rfl⟩, second⟩
  | selectBelowInner on make p left right never never' splits l r =>
    refine ⟨rule_refines (.selectBelowInner (fun a b => value (on a b)) make (fun r => value (p r))
      (fun a => value (left a)) (fun b => value (right b)) splits l.settled r.settled), ?_⟩
    rintro (((h | ⟨_, a, _, _, e⟩) | (h | ⟨_, b, _, _, e⟩)) | ⟨_, _, a, b, ⟨x, hx, rfl⟩, ⟨y, hy, rfl⟩, ma, mb, e⟩)
    · exact Or.inl (Or.inl (Or.inl h))
    · exact absurd e (never a)
    · exact Or.inl (Or.inl (Or.inr h))
    · exact absurd e (never' b)
    · exact Or.inl (Or.inr ⟨x, y, a, b, hx, hy, (List.mem_filter.mp ma).1, (List.mem_filter.mp mb).1, e⟩)
  | selectBelowAppend p l r answers answers' =>
    refine ⟨rule_refines (.selectBelowAppend (fun r => value (p r)) l.settled r.settled), ?_⟩
    rintro ((h | ⟨x, a, hx, m, e⟩) | (h | ⟨y, b, hy, m, e⟩))
    · exact Or.inl (Or.inl h)
    · obtain ⟨y, hy⟩ := answers'
      exact Or.inr ⟨x ++ y, a, ⟨x, y, hx, hy, List.Perm.refl _⟩, List.mem_append_left y m, e⟩
    · exact Or.inl (Or.inr h)
    · obtain ⟨x, hx⟩ := answers
      exact Or.inr ⟨x ++ y, b, ⟨x, y, hx, hy, List.Perm.refl _⟩, List.mem_append_right x m, e⟩
  | selectMembership on make member never list says l =>
    refine ⟨rule_refines (.selectMembership (fun a b => value (on a b)) make (fun a => value (member a)) list says
      l.settled), ?_⟩
    rintro ((h | ⟨_, a, _, _, e⟩) | ⟨_, _, _, _, e⟩)
    · exact Or.inl (Or.inl h)
    · exact absurd e (never a)
    · exact nomatch e
  | distinctOnce q => exact ⟨rule_refines (.distinctOnce q.settled), fun h => h⟩

/-- Steps made one after the other, each anywhere in the plan (Rust `Rewrite::then`, `Rewrite::beneath`). -/
inductive Steps : Fallible Row → Fallible Row → Prop where
  | refl (q : Fallible Row) : Steps q q
  | trans {a b c : Fallible Row} : Steps a b → Steps b c → Steps a c
  | step {new old : Fallible Row} : Step new old → Steps new old
  | select (p : Test Row) {a b : Fallible Row} : Steps a b → Steps (.select p a) (.select p b)
  | project (f : Row → Row) (ok : Row → Bool) {a b : Fallible Row} : Steps a b →
      Steps (.project f ok a) (.project f ok b)
  | expand (source : Row → List Row) {a b : Fallible Row} : Steps a b → Steps (.expand source a) (.expand source b)
  | join (kind : JoinKind) (on : Row → Row → Option Truth) (make : Option Row × Option Row → Row)
      {a a' b b' : Fallible Row} : Steps a a' → Steps b b' → Steps (.join kind on make a b) (.join kind on make a' b')
  | append {a a' b b' : Fallible Row} : Steps a a' → Steps b b' → Steps (.append a b) (.append a' b')
  | set (op : SetOperator) {a a' b b' : Fallible Row} : Steps a a' → Steps b b' → Steps (.set op a b) (.set op a' b')
  | distinct {a b : Fallible Row} : Steps a b → Steps (.distinct a) (.distinct b)
  | group (g : Grouping Row) {a b : Fallible Row} : Steps a b → Steps (.group g a) (.group g b)
  | total (t : Total Row) {a b : Fallible Row} : Steps a b → Steps (.total t a) (.total t b)
  | sort (le : Row → Row → Bool) {a b : Fallible Row} : Steps a b → Steps (.sort le a) (.sort le b)
  | slice (offset : Nat) (fetch : Option Nat) {a b : Fallible Row} : Steps a b →
      Steps (.slice offset fetch a) (.slice offset fetch b)

theorem steps_faithful {new old : Fallible Row} (h : Steps new old) : Faithful new old := by
  induction h with
  | refl q => exact Faithful.refl q
  | trans _ _ first second => exact first.trans second
  | step s => exact step_faithful s
  | select p _ ih => exact faithful_select p ih
  | project f ok _ ih => exact faithful_project f ok ih
  | expand source _ ih => exact faithful_expand source ih
  | join kind on make _ _ left right => exact faithful_join kind on make left right
  | append _ _ left right => exact faithful_append left right
  | set op _ _ left right => exact faithful_set op left right
  | distinct _ ih => exact faithful_distinct ih
  | group g _ ih => exact faithful_group g ih
  | total t _ ih => exact faithful_total t ih
  | sort le _ ih => exact faithful_sort le ih
  | slice offset fetch _ ih => exact faithful_slice offset fetch ih

/-- A conjunction that is run whole and one that is split into two selections fail alike. -/
theorem split_fails_alike (p p' : Test Row) (never : Never p') (q : Fallible Row) :
    (Fallible.select (fun r => every (p r) (p' r)) q).Fails ↔ (Fallible.select p (.select p' q)).Fails := by
  refine ⟨?_, (step_faithful (.splitSelection p p' never q)).failures⟩
  rintro (h | ⟨x, r, hx, m, e⟩)
  · exact Or.inl (Or.inl h)
  · dsimp only at e
    rcases every_fails e with upper | lower
    · have passes : admits (value (p' r)) = true := by
        rcases known : p' r with _ | (_ | (_ | _))
        · exact absurd known (never r)
        · rw [upper, known] at e
          exact (Option.some_ne_none _ e).elim
        · rw [upper, known] at e
          exact (Option.some_ne_none _ e).elim
        · rfl
      exact Or.inr ⟨_, r, ⟨x, hx, rfl⟩, List.mem_filter.mpr ⟨m, passes⟩, upper⟩
    · exact absurd lower (never r)

/-- A query that cannot fail as it is written does not fail after the optimizer rewrote it, and the rows that the executor
emits are one of its answers. -/
theorem a_query_with_an_answer_keeps_it (query plan : Fallible Row) (rewritten : Steps plan query)
    (answers : ¬ query.Fails) (run : Physical Row) (implements : run.logical = plan.settled) (sound : run.Sound) :
    ¬ plan.Fails ∧ Allows query.settled run.run := by
  have law := steps_faithful rewritten
  exact ⟨fun f => answers (law.failures f), law.rows _ (by rw [← implements]; exact run_is_allowed run sound)⟩

/-! ## Controls -/

/-- `1 / n`, where zero has no value. -/
private def divides : Test Nat := fun n => if n = 0 then none else some (some true)

/-- `n <> 0`, which has a value for every row. -/
private def positive : Test Nat := fun n => some (some (n != 0))

/-- Inner UNNEST on an empty list leaves no output on which the original division could fail. -/
theorem a_failing_selection_cannot_cross_an_empty_expansion :
    ¬ Faithful (.expand (fun _ => []) (.select divides (.rows [0])))
      (.select divides (.expand (fun _ => []) (.rows [0]))) := by
  intro law
  have fails : (Fallible.expand (fun _ => []) (.select divides (.rows [0]))).Fails :=
    Or.inr ⟨[0], 0, List.Perm.refl _, List.mem_singleton.mpr rfl, rfl⟩
  rcases law.failures fails with h | ⟨_, r, ⟨x, _, perm⟩, m, _⟩
  · exact h
  · have member : r ∈ x.flatMap (fun _ => ([] : List Nat)) := (List.Perm.mem_iff perm).mp m
    obtain ⟨_, _, empty⟩ := List.mem_flatMap.mp member
    exact nomatch empty

/-- Without `Never`, `swapSelections` is no step: the query passes the row 0 to no division, and the plan divides by it. -/
theorem a_failing_selection_does_not_move_below_another :
    ¬ Faithful (.select positive (.select divides (.rows [0]))) (.select divides (.select positive (.rows [0]))) := by
  intro law
  have fails : (Fallible.select positive (.select divides (.rows [0]))).Fails :=
    Or.inl (Or.inr ⟨[0], 0, List.Perm.refl _, List.mem_singleton.mpr rfl, rfl⟩)
  rcases law.failures fails with (h | ⟨_, r, _, _, e⟩) | ⟨_, r, ⟨_, _, rfl⟩, m, e⟩
  · exact h
  · exact absurd e (by simp [positive])
  · have kept : (r != 0) = true := (List.mem_filter.mp m).2
    have zero : r = 0 := by
      cases r with
      | zero => rfl
      | succ n => simp [divides] at e
    subst zero
    exact absurd kept (by decide)

/-- Without `Never`, `splitSelection` is no step: `n <> 0` is false for the row 0, and the plan divides by it first. -/
theorem a_failing_conjunct_does_not_stand_below_another :
    ¬ Faithful (.select positive (.select divides (.rows [0])))
      (.select (fun r => every (positive r) (divides r)) (.rows [0])) := by
  intro law
  have fails : (Fallible.select positive (.select divides (.rows [0]))).Fails :=
    Or.inl (Or.inr ⟨[0], 0, List.Perm.refl _, List.mem_singleton.mpr rfl, rfl⟩)
  rcases law.failures fails with h | ⟨x, r, hx, m, e⟩
  · exact h
  · have zero : r = 0 := List.mem_singleton.mp ((List.Perm.mem_iff hx).mp m)
    subst zero
    change (some (some false) : Option Truth) = none at e
    exact nomatch e

/-- A condition that can fail does not run below a join whose other side has no row. -/
theorem a_failing_condition_does_not_move_below_a_join_without_pairs (make : Option Nat × Option Nat → Nat) :
    ¬ Faithful (.join .inner (fun _ _ => some (some true)) make (.select divides (.rows [0])) (.rows []))
      (.join .inner (fun a _ => every (some (some true)) (divides a)) make (.rows [0]) (.rows [])) := by
  intro law
  have fails : (Fallible.join .inner (fun _ _ => some (some true)) make (.select divides (.rows [0])) (.rows [])).Fails :=
    Or.inl (Or.inl (Or.inr ⟨[0], 0, List.Perm.refl _, List.mem_singleton.mpr rfl, rfl⟩))
  rcases law.failures fails with (h | h) | ⟨_, y, _, b, _, hy, _, mb, _⟩
  · exact h
  · exact h
  · have empty : y = [] := List.Perm.eq_nil hy
    subst empty
    exact nomatch mb

#print axioms failed_key_pair
#print axioms failed_key_and_residuals
#print axioms compact_failed_rows
#print axioms compacting_does_not_renumber
#print axioms retry_preserves_failure
#print axioms cross_failure_observed
#print axioms buffered_cross_failure_observed
#print axioms cross_failure_first_witness
#print axioms empty_build_probe_error
#print axioms discarding_a_residual_exposes_a_failure
#print axioms unknown_vetoes_failed_keys
#print axioms outer_expansion_has_output
#print axioms a_failing_selection_cannot_cross_an_empty_expansion
#print axioms step_faithful
#print axioms steps_faithful
#print axioms a_query_with_an_answer_keeps_it
#print axioms a_failing_selection_does_not_move_below_another
#print axioms a_failing_condition_does_not_move_below_a_join_without_pairs

end RTDB.Query.Failures
