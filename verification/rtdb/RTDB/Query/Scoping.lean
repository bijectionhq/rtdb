set_option autoImplicit false

/-!
# The scoping rule of SQL name resolution

A column name is looked up in the query's own scope and then in each visible outer scope, outward.
`scoping` is the decision at one scope: only a missing name goes on outward.
`resolve` searches a list of scopes, innermost first, by that decision.

`inner_shadows`: a column in a scope is the name's, whatever outer scopes hold.
`ambiguity_does_not_escape` and `ungrouped_does_not_escape`: a name a scope refuses is never resolved outward.
`resolve_innermost`: a resolved column is the one column of that name in the innermost scope that has the name,
and every nearer scope lacks it.

Rust refinement: `rtdb_sql::scoping::scoping` (Verus area `sql_scoping`, link area `sql_scoping`),
which `ColumnBindings::resolve_column` applies scope by scope.
-/

namespace RTDB.Query.Scoping

/-- What one scope says about a name. -/
inductive Lookup where
  | found
  | missing
  | ambiguous
  | ungrouped
  deriving DecidableEq

/-- Where the search for a name goes after one scope. -/
inductive Scoping where
  | next
  | resolve
  | refuse
  deriving DecidableEq

/-- The decision at one scope: only a missing name goes on outward. -/
def scoping : Lookup → Scoping
  | .found => .resolve
  | .missing => .next
  | .ambiguous => .refuse
  | .ungrouped => .refuse

/-- A scope: its visible columns by name, and the names of the grouped input that are not grouped. -/
structure Scope (N C : Type) where
  columns : List (N × C)
  ungrouped : List N

/-- A scope's answer for a name, with the column when it has exactly one. -/
inductive Answer (C : Type) where
  | found (c : C)
  | missing
  | ambiguous
  | ungrouped

def Answer.kind {C : Type} : Answer C → Lookup
  | .found _ => .found
  | .missing => .missing
  | .ambiguous => .ambiguous
  | .ungrouped => .ungrouped

inductive ScopeError where
  | ambiguous
  | ungrouped

/-- A binding carries its column and a refusal carries its reason. -/
inductive Decision (C : Type) where
  | next
  | resolve (column : C)
  | refuse (reason : ScopeError)

def decision {C : Type} : Answer C → Decision C
  | .found column => .resolve column
  | .missing => .next
  | .ambiguous => .refuse .ambiguous
  | .ungrouped => .refuse .ungrouped

def Decision.kind {C : Type} : Decision C → Scoping
  | .next => .next
  | .resolve _ => .resolve
  | .refuse _ => .refuse

theorem decision_kind {C : Type} (answer : Answer C) :
    (decision answer).kind = scoping answer.kind := by
  cases answer <;> rfl

theorem decision_resolves_iff {C : Type} (answer : Answer C) (column : C) :
    decision answer = .resolve column ↔ answer = .found column := by
  cases answer <;> simp [decision]

/-- How a name resolves: to a column, to nothing, or to an error. -/
inductive Resolution (C : Type) where
  | column (c : C)
  | unbound
  | refused

def Answer.resolution {C : Type} : Answer C → Resolution C
  | .found c => .column c
  | _ => .refused

variable {N C : Type} [DecidableEq N]

/-- The columns of a scope that have the name. -/
def named (s : Scope N C) (n : N) : List C := (s.columns.filter (fun e => e.1 == n)).map Prod.snd

def lookup (s : Scope N C) (n : N) : Answer C :=
  match named s n with
  | [c] => .found c
  | [] => if s.ungrouped.contains n then .ungrouped else .missing
  | _ => .ambiguous

/-- Resolve a name in scopes listed innermost first, deciding at each scope by `scoping`. -/
def resolve (n : N) : List (Scope N C) → Resolution C
  | [] => .unbound
  | s :: outer =>
    match scoping (lookup s n).kind with
    | .next => resolve n outer
    | .resolve => (lookup s n).resolution
    | .refuse => .refused

theorem inner_shadows (n : N) (s : Scope N C) (outer : List (Scope N C)) (c : C) (h : lookup s n = .found c) :
    resolve n (s :: outer) = .column c := by
  show (match scoping (lookup s n).kind with
    | .next => resolve n outer
    | .resolve => (lookup s n).resolution
    | .refuse => .refused) = .column c
  rw [h]
  rfl

theorem missing_goes_outward (n : N) (s : Scope N C) (outer : List (Scope N C)) (h : lookup s n = .missing) :
    resolve n (s :: outer) = resolve n outer := by
  show (match scoping (lookup s n).kind with
    | .next => resolve n outer
    | .resolve => (lookup s n).resolution
    | .refuse => .refused) = resolve n outer
  rw [h]
  rfl

theorem ambiguity_does_not_escape (n : N) (s : Scope N C) (outer : List (Scope N C)) (h : lookup s n = .ambiguous) :
    resolve n (s :: outer) = .refused := by
  show (match scoping (lookup s n).kind with
    | .next => resolve n outer
    | .resolve => (lookup s n).resolution
    | .refuse => .refused) = .refused
  rw [h]
  rfl

theorem ungrouped_does_not_escape (n : N) (s : Scope N C) (outer : List (Scope N C)) (h : lookup s n = .ungrouped) :
    resolve n (s :: outer) = .refused := by
  show (match scoping (lookup s n).kind with
    | .next => resolve n outer
    | .resolve => (lookup s n).resolution
    | .refuse => .refused) = .refused
  rw [h]
  rfl

/-- A found name has exactly one column of that name in its scope. -/
theorem found_named (s : Scope N C) (n : N) (c : C) (h : lookup s n = .found c) : named s n = [c] := by
  cases hn : named s n with
  | nil =>
    simp only [lookup, hn] at h <;> split at h <;> cases h
  | cons d rest =>
    cases rest with
    | nil => simp only [lookup, hn] at h <;> cases h <;> rfl
    | cons e rest => simp only [lookup, hn] at h <;> cases h

/-- A resolved column is the one column of that name in the innermost scope that has the name,
and every nearer scope lacks the name. -/
theorem resolve_innermost (n : N) (c : C) : ∀ scopes : List (Scope N C), resolve n scopes = .column c →
    ∃ pre s post, scopes = pre ++ s :: post ∧ (∀ t ∈ pre, lookup t n = .missing) ∧ named s n = [c]
  | [], h => by simp [resolve] at h
  | s :: outer, h => by
    cases hl : lookup s n with
    | found d =>
      rw [inner_shadows n s outer d hl] at h
      have same : d = c := Resolution.column.inj h
      exact ⟨[], s, outer, rfl, (fun t ht => by cases ht), same ▸ found_named s n d hl⟩
    | missing =>
      rw [missing_goes_outward n s outer hl] at h
      obtain ⟨pre, t, post, rfl, hpre, ht⟩ := resolve_innermost n c outer h
      refine ⟨s :: pre, t, post, rfl, ?_, ht⟩
      intro u hu
      cases hu with
      | head => exact hl
      | tail _ hu => exact hpre u hu
    | ambiguous =>
      rw [ambiguity_does_not_escape n s outer hl] at h
      cases h
    | ungrouped =>
      rw [ungrouped_does_not_escape n s outer hl] at h
      cases h

end RTDB.Query.Scoping
