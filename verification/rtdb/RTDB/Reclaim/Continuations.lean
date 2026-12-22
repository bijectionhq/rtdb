import RTDB.Core.Subset
import RTDB.Recovery.Charges

set_option autoImplicit false

/-!
The response cursor of a paged inventory is opaque. Here α ranges over
nonempty tokens. Missing and explicitly empty fields are distinct. A
traversal can receive any finite list of replies, including a partial
one and an out-of-protocol duplicate.
-/

namespace RTDB.Reclaim.Continuations

open RTDB.Core.Encoding

inductive Reply (α : Type) where
  | last
  | empty
  | next (token : α)

variable {α : Type} [DecidableEq α] {names xs ys : List α}

/-- Count only accepted nonterminal pages. An unfinished traversal
returns none. A final page returns true and a refusal returns false. -/
def follow (seen : List α) : List (Reply α) → Nat × Option Bool
  | [] => (0, none)
  | .last :: _ => (0, some true)
  | .empty :: _ => (0, some false)
  | .next x :: rest =>
    if x ∈ seen then (0, some false)
    else
      let p := follow (x :: seen) rest
      (p.1 + 1, p.2)

/-- The weak observer sees successful exhaustion only. -/
def complete (seen : List α) (input : List (Reply α)) : Bool :=
  (follow seen input).2 == some true

theorem pending (seen tokens : List α) :
    (follow seen (tokens.map Reply.next)).2 = none ↔
      tokens.Nodup ∧ ∀ x ∈ tokens, x ∉ seen := by
  induction tokens generalizing seen with
  | nil => simp [follow]
  | cons x rest ih =>
    rw [List.map_cons, follow]
    by_cases repeated : x ∈ seen
    · simp [repeated]
    · rw [List.forall_mem_cons]
      simp only [repeated, ite_false, ih, List.nodup_cons, not_false_eq_true, true_and, List.mem_cons, not_or]
      constructor
      · rintro ⟨unique, fresh⟩
        exact ⟨⟨fun h => (fresh x h).1 rfl, unique⟩, fun t h => (fresh t h).2⟩
      · rintro ⟨⟨no, unique⟩, fresh⟩
        exact ⟨unique, fun t h => ⟨fun same => no (same ▸ h), fresh t h⟩⟩

/-- After a legal prefix the guard needs just its tokens. Order of
receipt is irrelevant even to the exact position of the next error. -/
theorem append (seen tokens : List α) (input : List (Reply α))
    (ok : (follow seen (tokens.map Reply.next)).2 = none) :
    follow seen (tokens.map Reply.next ++ input) =
      let p := follow (tokens.reverse ++ seen) input
      (p.1 + tokens.length, p.2) := by
  induction tokens generalizing seen with
  | nil => simp
  | cons x rest ih =>
    rw [List.map_cons, follow] at ok
    by_cases repeated : x ∈ seen
    · simp [repeated] at ok
    · rw [ite_eq_right repeated] at ok
      rw [List.map_cons, List.cons_append, follow, ite_eq_right repeated, ih (x :: seen) ok]
      simp [Nat.add_assoc]

def Same (xs ys : List α) := ∀ x, x ∈ xs ↔ x ∈ ys

theorem sufficient (same : Same xs ys) : follow xs = follow ys := by
  funext input
  induction input generalizing xs ys with
  | nil => rfl
  | cons token rest ih =>
    cases token with
    | last | empty => rfl
    | next x =>
      rw [follow, follow]
      by_cases seen : x ∈ xs
      · rw [ite_eq_left seen, ite_eq_left ((same x).mp seen)]
      · rw [ite_eq_right seen, ite_eq_right (fun m => seen ((same x).mpr m))]
        have step : Same (x :: xs) (x :: ys) := fun y => by simp only [List.mem_cons, same y]
        rw [ih step]

/-- Retrying one token followed by an explicit last page
distinguishes any discrepancy in the set of earlier tokens. -/
theorem quotient : complete xs = complete ys ↔ Same xs ys := by
  constructor
  · intro eq x
    have answer := congrFun eq [.next x, .last]
    by_cases left : x ∈ xs <;> by_cases right : x ∈ ys <;>
      simp [complete, follow, left, right] at answer ⊢
  · intro same
    funext input
    rw [complete, complete, sufficient same]

theorem exact : follow xs = follow ys ↔ Same xs ys := by
  refine ⟨fun eq => quotient.mp ?_, sufficient⟩
  funext input
  rw [complete, complete, eq]

/-- Arbitrary order is allowed. All and only these token histories
are prefixes that could leave an inventory unfinished. -/
def Allowed (names xs : List α) := xs ⊆ names ∧ xs.Nodup

theorem reached : Allowed names xs ↔
    xs ⊆ names ∧ (follow [] (xs.map Reply.next)).2 = none := by
  simp [Allowed, pending]

open RTDB.Recovery

private theorem canonical_same (ok : Allowed names xs) : Same xs (Subset.chosen names xs) := by
  intro x
  simp only [Subset.chosen, List.mem_filter, decide_eq_true_eq]
  exact ⟨fun h => ⟨ok.1 h, h⟩, And.right⟩

private theorem size (distinct : names.Nodup) (ok : Allowed names xs) :
    (Subset.chosen names xs).length = xs.length := by
  have sub : (Subset.chosen names xs).Nodup := List.filter_sublist.nodup distinct
  have same := canonical_same ok
  exact Nat.le_antisymm
    (Subset.length_le sub (fun x mem => (same x).mpr mem))
    (Subset.length_le ok.2 (fun x mem => (same x).mp mem))

/-- The caller may know any condition on the number of accepted tokens
before pausing the traversal. Count exactly the subsets it permits. -/
theorem capacity {A : Type} (observe : List α → A)
    (observable : ∀ a b, observe a = observe b ↔ Same a b)
    (distinct : names.Nodup) (p : Nat → Bool) (possible : 0 < Subset.count names.length p)
    (width : Nat) :
    Fits (fun xs => Allowed names xs ∧ p xs.length) observe width ↔
      Subset.count names.length p ≤ width := by
  refine (Subset.ranking distinct p possible).quotient_iff (Subset.chosen names) observe ?_ ?_ ?_
  · rintro a ⟨ok, length⟩
    exact ⟨Subset.filtered .., by rw [size distinct ok]; exact length⟩
  · intro chosen valid
    have sub : chosen.Sublist names := by
      conv => lhs; rw [← valid.1]
      exact List.filter_sublist
    exact ⟨chosen, ⟨⟨sub.subset, sub.nodup distinct⟩, valid.2⟩, valid.1⟩
  · intro a b left right
    rw [observable]
    constructor
    · intro same
      exact List.filter_congr (fun x _ => by simp only [same x])
    · intro eq x
      rw [canonical_same left.1 x, canonical_same right.1 x, eq]

theorem exact_codes (distinct : names.Nodup) (width : Nat) :
    (Fits (Allowed names) complete width ↔ 2 ^ names.length ≤ width) ∧
    (Fits (Allowed names) follow width ↔ 2 ^ names.length ≤ width) := by
  have n := Subset.all names.length (fun _ => true) (fun _ _ => rfl)
  have room : 0 < Subset.count names.length (fun _ => true) := by rw [n]; exact Nat.pow_pos (by decide)
  simpa only [n, and_true] using And.intro
    (capacity complete (fun _ _ => quotient) distinct _ room width)
    (capacity follow (fun _ _ => exact) distinct _ room width)

theorem bit_capacity (distinct : names.Nodup) (bits : Nat) :
    Fits (Allowed names) complete (2 ^ bits) ↔ names.length ≤ bits := by
  rw [(exact_codes distinct _).1, bits_order]

/-- With k prior tokens, exactly choose(n,k) codewords are required.
The binomial identity is `Charges.binomial`. -/
theorem known_count (distinct : names.Nodup) (k width : Nat) (room : k ≤ names.length) :
    let histories := fun xs => Allowed names xs ∧ xs.length = k
    let need := Charges.states (names.length - k) k
    (Fits histories complete width ↔ need ≤ width) ∧ (Fits histories follow width ↔ need ≤ width) := by
  have count := (Charges.subset_count names.length k).trans (ite_eq_left room)
  have positive : 0 < Subset.count names.length (Subset.hasSize k) := by
    rw [count]
    exact Charges.states_positive ..
  have both := And.intro
    (capacity complete (fun _ _ => quotient) distinct _ positive width)
    (capacity follow (fun _ _ => exact) distinct _ positive width)
  rw [count] at both
  simpa only [Subset.hasSize, decide_eq_true_eq] using both

/-- Without an alphabet bound there is no universal finite code,
even for a single previously accepted token. -/
theorem unbounded (width : Nat) :
    ¬ Fits (fun xs : List Nat => xs.length = 1) complete width := by
  rintro ⟨store, read, correct⟩
  apply Nat.not_succ_le_self width
  refine fit_codes (fun i => store [i.val]) ?_
  intro i j eq
  have same := quotient.mp
    ((correct [i.val] rfl).symm.trans ((congrArg read eq).trans (correct [j.val] rfl)))
  exact Fin.ext (List.mem_singleton.mp ((same i.val).mp (.head _)))

end RTDB.Reclaim.Continuations
