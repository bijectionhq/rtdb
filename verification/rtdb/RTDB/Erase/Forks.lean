import Std

namespace RTDB.Erase.Forks

def inherited_bound (bound forkCut : Nat) : Nat := min bound (forkCut + 1)

theorem inherited_erase_exact {position bound forkCut : Nat} :
    position < inherited_bound bound forkCut ↔ position ≤ forkCut ∧ position < bound := by
  unfold inherited_bound
  omega

def admit_append [DecidableEq Erasure] (pending : List Erasure) (append : Option Erasure) : Bool :=
  decide (append = pending.head?)

theorem fork_append_waits [DecidableEq Erasure] (pending : List Erasure) (append : Option Erasure) :
    admit_append pending append = true ↔ append = pending.head? := by
  simp [admit_append]

def fork_domain (source : Incarnation) (members : List Incarnation)
    (reach : Incarnation → Bool) : List Incarnation := source :: members.filter reach

theorem fork_domain_exact (source : Incarnation) (members : List Incarnation)
    (reach : Incarnation → Bool) (incarnation : Incarnation) :
    incarnation ∈ fork_domain source members reach ↔ incarnation = source ∨
      (incarnation ∈ members ∧ reach incarnation = true) := by
  simp [fork_domain]

theorem inherit_by_pull {child writer observedOrigin : Incarnation}
    (ownsDestination : writer = child) (distinct : observedOrigin ≠ child) :
    writer ≠ observedOrigin := by
  subst writer
  exact Ne.symm distinct

def child_can_pull [DecidableEq Incarnation] (writer child source : Incarnation) : Bool :=
  decide (writer = child ∧ source ≠ child)

theorem child_pull_uses_its_own_writer [DecidableEq Incarnation] {writer child source : Incarnation}
    (admitted : child_can_pull writer child source = true) : writer = child ∧ writer ≠ source := by
  have ⟨owns, distinct⟩ := of_decide_eq_true admitted
  exact ⟨owns, inherit_by_pull owns distinct⟩

end RTDB.Erase.Forks
