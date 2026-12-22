import RTDB.Core.Subset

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

private def canonical (names xs : List α) := names.filter (fun x => decide (x ∈ xs))

private theorem canonical_same (ok : Allowed names xs) : Same xs (canonical names xs) := by
  intro x
  simp only [canonical, List.mem_filter, decide_eq_true_eq]
  exact ⟨fun h => ⟨ok.1 h, h⟩, And.right⟩

private theorem capacity {A : Type} (observe : List α → A)
    (observable : ∀ a b, observe a = observe b ↔ Same a b)
    (distinct : names.Nodup) (width : Nat) :
    Fits (Allowed names) observe width ↔ 2 ^ names.length ≤ width := by
  refine (Subset.subsets distinct).quotient_iff (canonical names) observe
    (fun _ _ => Subset.filtered ..) ?_ ?_
  · intro chosen valid
    refine ⟨chosen, ?_, valid⟩
    have sub : chosen.Sublist names := by
      conv => lhs; rw [← valid]
      exact List.filter_sublist
    exact ⟨sub.subset, sub.nodup distinct⟩
  · intro a b left right
    rw [observable]
    constructor
    · intro same
      exact List.filter_congr (fun x _ => by simp only [same x])
    · intro eq x
      rw [canonical_same left x, canonical_same right x, eq]

theorem exact_codes (distinct : names.Nodup) (width : Nat) :
    (Fits (Allowed names) complete width ↔ 2 ^ names.length ≤ width) ∧
    (Fits (Allowed names) follow width ↔ 2 ^ names.length ≤ width) :=
  ⟨capacity complete (fun _ _ => quotient) distinct width, capacity follow (fun _ _ => exact) distinct width⟩

theorem bit_capacity (distinct : names.Nodup) (bits : Nat) :
    Fits (Allowed names) complete (2 ^ bits) ↔ names.length ≤ bits := by
  rw [(exact_codes distinct _).1, bits_order]

end RTDB.Reclaim.Continuations
