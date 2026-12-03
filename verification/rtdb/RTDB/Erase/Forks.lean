import Std

namespace RTDB.Erase.Forks

def inherited_bound (bound forkCut : Nat) : Nat := min bound (forkCut + 1)

theorem inherited_erase_exact {position bound forkCut : Nat} :
    position < inherited_bound bound forkCut ↔ position ≤ forkCut ∧ position < bound := by
  unfold inherited_bound
  omega

theorem fork_retarget_exact (events : List Event) (position : Event → Nat)
    (inScope : Event → Bool) (bound forkCut : Nat) :
    (events.filter fun event => decide (position event ≤ forkCut)).filter
        (fun event => !(inScope event && decide (position event < inherited_bound bound forkCut))) =
      (events.filter fun event => !(inScope event && decide (position event < bound))).filter
        (fun event => decide (position event ≤ forkCut)) := by
  simp only [List.filter_filter]
  apply List.filter_congr
  intro event _
  by_cases captured : position event ≤ forkCut
  · have boundExact : (position event < inherited_bound bound forkCut) = (position event < bound) :=
      propext (inherited_erase_exact.trans (and_iff_right captured))
    simp [captured, boundExact]
  · simp [captured]

theorem postfork_material_leaves_capture_unchanged (events : List Event) (position : Event → Nat)
    (inScope : Event → Bool) (bound forkCut : Nat)
    (afterFork : ∀ event, inScope event = true → forkCut < position event) :
    (events.filter fun event => !(inScope event && decide (position event < bound))).filter
        (fun event => decide (position event ≤ forkCut)) =
      events.filter (fun event => decide (position event ≤ forkCut)) := by
  simp only [List.filter_filter]
  apply List.filter_congr
  intro event _
  by_cases hin : inScope event = true
  · simp [hin, Nat.not_le_of_lt (afterFork event hin)]
  · simp [hin]

theorem inherited_pull_preserves_refusal {held observed now : Int}
    (due : held ≤ now) : min held observed ≤ now :=
  Int.le_trans (Int.min_le_left held observed) due

theorem inherited_pulls_keep_refusal {held now : Int} (observations : List Int)
    (due : held ≤ now) : observations.foldl min held ≤ now := by
  induction observations generalizing held with
  | nil => exact due
  | cons observed rest ih => exact ih (inherited_pull_preserves_refusal (observed := observed) due)

def admit_append [DecidableEq Erasure] (pending : List Erasure) (append : Option Erasure) : Bool :=
  decide (append = pending.head?)

theorem fork_append_waits [DecidableEq Erasure] (pending : List Erasure) (append : Option Erasure) :
    admit_append pending append = true ↔ append = pending.head? := by
  simp [admit_append]

def fork_domain (issuer : Incarnation) (sharingDescendants : List Incarnation) : List Incarnation :=
  issuer :: sharingDescendants

theorem fork_domain_exact (issuer : Incarnation) (sharingDescendants : List Incarnation)
    (incarnation : Incarnation) :
    incarnation ∈ fork_domain issuer sharingDescendants ↔
      incarnation = issuer ∨ incarnation ∈ sharingDescendants := by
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
