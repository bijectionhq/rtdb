import RTDB.Link.Generated
import RTDB.Query.Scoping

namespace RTDB.Link.sql_scoping

open RTDB.Query.Scoping

variable {N C : Type} [DecidableEq N]

/-- The Rust step returns the same column or the same specific refusal as the scope's answer. -/
theorem link_scoping [Nonempty C] (answer : Answer C) :
    RTDB.Link.sql_scoping.scoping answer = decision answer := by
  cases answer <;> rfl

theorem step_kind [Nonempty C] (answer : Answer C) :
    (RTDB.Link.sql_scoping.scoping answer).kind = RTDB.Query.Scoping.scoping answer.kind := by
  rw [link_scoping, decision_kind]

/-- Fold the linked Rust decision over the visible scopes, innermost first. -/
def search (n : N) : List (Scope N C) → Resolution C
  | [] => .unbound
  | s :: outer =>
    match decision (lookup s n) with
    | .next => search n outer
    | .resolve column => .column column
    | .refuse _ => .refused

theorem search_step [Nonempty C] (n : N) (s : Scope N C) (outer : List (Scope N C)) :
    search n (s :: outer) =
      match RTDB.Link.sql_scoping.scoping (lookup s n) with
      | .next => search n outer
      | .resolve column => .column column
      | .refuse _ => .refused := by
  simp only [search, link_scoping]

theorem search_eq (n : N) (scopes : List (Scope N C)) :
    search n scopes = resolve n scopes := by
  induction scopes with
  | nil => rfl
  | cons s rest ih =>
    cases h : lookup s n <;>
      simp [search, decision, h, resolve, Answer.kind, Answer.resolution, RTDB.Query.Scoping.scoping, ih]

/-- An entire inner query can be skipped precisely when none of its scopes answers. -/
theorem unbound_iff (n : N) (scopes : List (Scope N C)) :
    search n scopes = .unbound ↔ ∀ s ∈ scopes, lookup s n = .missing := by
  induction scopes with
  | nil => simp [search]
  | cons s rest ih =>
    cases h : lookup s n <;> simp [search, decision, h, ih]

/-- Extending a scope chain preserves both a binding and a refusal, including an ungrouped name. -/
theorem search_append (n : N) (inner outer : List (Scope N C)) :
    search n (inner ++ outer) =
      match search n inner with
      | .unbound => search n outer
      | .column c => .column c
      | .refused => .refused := by
  induction inner with
  | nil => rfl
  | cons s rest ih =>
    cases h : lookup s n <;> simp [search, decision, h, ih]

theorem bound_innermost (n : N) (c : C) (scopes : List (Scope N C))
    (bound : search n scopes = .column c) :
    ∃ pre s post, scopes = pre ++ s :: post ∧ search n pre = .unbound ∧ named s n = [c] := by
  rw [search_eq] at bound
  obtain ⟨pre, s, post, split, missing, only⟩ := resolve_innermost n c scopes bound
  exact ⟨pre, s, post, split, (unbound_iff n pre).mpr missing, only⟩

#print axioms link_scoping
#print axioms step_kind
#print axioms search_step
#print axioms search_append
#print axioms bound_innermost

end RTDB.Link.sql_scoping
