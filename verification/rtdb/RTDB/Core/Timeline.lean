set_option autoImplicit false

/-!
The shape of a bound's timeline (`rust/crates/typed-model/src/bound/timeline.rs`).

A tree holds an ordered list of change points. A range with at most
`limit` points is one leaf. A fuller range is an inner node at the first
digit in which its points differ, with one child to each digit present.
The root alone lies at a fixed depth, whether or not its points differ
there. `Fits` states what the production decoder and its parent check
require of every node read.

Two trees that fit the same points are equal, so the stored rows of a
timeline depend only on its change points and not on the writes that
made them.
-/

namespace RTDB.Core.Timeline

inductive Tree (P : Type) where
  | absent
  | leaf (points : List P)
  | inner (depth : Nat) (child : Nat → Tree P)

variable {P : Type}

/-- `tree` holds exactly `held`, whose digits before `start` agree. -/
def Fits (digit : Nat → P → Nat) (limit : Nat) : Nat → Tree P → List P → Prop
  | _, .absent, held => held = []
  | _, .leaf points, held => points = held ∧ held ≠ [] ∧ held.length ≤ limit
  | start, .inner depth child, held =>
    limit < held.length ∧ start ≤ depth ∧
    (∀ k, start ≤ k → k < depth → ∀ x ∈ held, ∀ y ∈ held, digit k x = digit k y) ∧
    (∃ x ∈ held, ∃ y ∈ held, digit depth x ≠ digit depth y) ∧
    ∀ g, Fits digit limit (depth + 1) (child g) (held.filter fun x => digit depth x == g)

theorem canonical (digit : Nat → P → Nat) (limit : Nat) (tree : Tree P) :
    ∀ (start : Nat) (held : List P) (other : Tree P),
      Fits digit limit start tree held → Fits digit limit start other held → tree = other := by
  induction tree with
  | absent =>
    intro start held other left right
    simp only [Fits] at left
    subst left
    cases other with
    | absent => rfl
    | leaf points => simp [Fits] at right
    | inner depth child => simp [Fits] at right
  | leaf points =>
    intro start held other left right
    simp only [Fits] at left
    cases other with
    | absent =>
      simp only [Fits] at right
      exact absurd right left.2.1
    | leaf others =>
      simp only [Fits] at right
      rw [left.1, right.1]
    | inner depth child =>
      simp only [Fits] at right
      exact absurd right.1 (Nat.not_lt.mpr left.2.2)
  | inner depth child same =>
    intro start held other left right
    simp only [Fits] at left
    obtain ⟨full, reach, agree, ⟨x, hx, y, hy, apart⟩, below⟩ := left
    cases other with
    | absent =>
      simp only [Fits] at right
      subst right
      exact absurd full (Nat.not_lt_zero _)
    | leaf points =>
      simp only [Fits] at right
      exact absurd full (Nat.not_lt.mpr right.2.2)
    | inner depth' child' =>
      simp only [Fits] at right
      obtain ⟨_, reach', agree', ⟨x', hx', y', hy', apart'⟩, below'⟩ := right
      have meet : depth = depth' := by
        rcases Nat.lt_trichotomy depth depth' with less | equal | more
        · exact absurd (agree' depth reach less x hx y hy) apart
        · exact equal
        · exact absurd (agree depth' reach' more x' hx' y' hy') apart'
      subst meet
      have children : child = child' :=
        funext fun g => same g _ _ _ (below g) (below' g)
      rw [children]

/-- The root is absent, one leaf, or an inner node at the first digit. -/
def Root (digit : Nat → P → Nat) (limit : Nat) : Tree P → List P → Prop
  | .absent, held => held = []
  | .leaf points, held => points = held ∧ held ≠ [] ∧ held.length ≤ limit
  | .inner depth child, held =>
    limit < held.length ∧ depth = 0 ∧
    ∀ g, Fits digit limit 1 (child g) (held.filter fun x => digit 0 x == g)

/-- The stored tree is a function of the change points alone. -/
theorem root_canonical (digit : Nat → P → Nat) (limit : Nat) (tree other : Tree P) (held : List P)
    (left : Root digit limit tree held) (right : Root digit limit other held) : tree = other := by
  cases tree with
  | absent =>
    simp only [Root] at left
    subst left
    cases other with
    | absent => rfl
    | leaf points => simp [Root] at right
    | inner depth child => simp [Root] at right
  | leaf points =>
    simp only [Root] at left
    cases other with
    | absent =>
      simp only [Root] at right
      exact absurd right left.2.1
    | leaf others =>
      simp only [Root] at right
      rw [left.1, right.1]
    | inner depth child =>
      simp only [Root] at right
      exact absurd right.1 (Nat.not_lt.mpr left.2.2)
  | inner depth child =>
    simp only [Root] at left
    obtain ⟨full, first, below⟩ := left
    cases other with
    | absent =>
      simp only [Root] at right
      subst right
      exact absurd full (Nat.not_lt_zero _)
    | leaf points =>
      simp only [Root] at right
      exact absurd full (Nat.not_lt.mpr right.2.2)
    | inner depth' child' =>
      simp only [Root] at right
      obtain ⟨_, first', below'⟩ := right
      subst first
      subst first'
      have children : child = child' :=
        funext fun g => canonical digit limit _ _ _ _ (below g) (below' g)
      rw [children]

end RTDB.Core.Timeline
