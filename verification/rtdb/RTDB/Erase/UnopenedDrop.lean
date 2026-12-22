import Std

/-!
# An order over a database that nobody can open was issued after its last commit

A drop is ordered over a list of legal holds. Whoever reads that list needs every hold that was ever committed. A suspension
gives that: it freezes the writer, and the order names what was frozen. A database whose erase ledger lost an entry cannot be
opened, and a Hot one can then not be suspended.

Its End takes an order that names the head's epoch, if nothing was committed under that epoch. The epoch is told only after
the seal that began it, and that seal fences every writer before it. So an order that names it was issued after the seal, and
every commit came before.

* `an_order_over_an_empty_epoch_misses_no_commit`: no commit follows the order.
* `the_epoch_alone_misses_a_commit`: an order that names the right epoch can precede a commit of that epoch.
* `a_roll_hides_a_commit`: an empty last segment is not enough. A roll keeps the epoch, so an earlier segment of the same
  epoch can hold a commit that follows the order. That is why the End compares the version of the last seal with the epoch.

The premises are that a fence stops the writers of all earlier epochs, that no writer opens under the epoch once the ledger
lost an entry, and that nobody names an epoch before its seal.
-/

namespace RTDB.Erase.UnopenedDrop

/-- When a commit landed, and under which epoch and segment. -/
structure Commit where
  time : Nat
  epoch : Nat
  segment : Nat

/-- The head that a Drop judges: its epoch, and when the seal that began it landed. -/
structure Head where
  epoch : Nat
  sealed : Nat

/-- The seal of the head's epoch fenced every writer before it, and no writer has a later epoch. -/
def Fenced (head : Head) (commits : List Commit) : Prop :=
  ∀ commit ∈ commits, commit.epoch ≤ head.epoch ∧ (commit.epoch < head.epoch → commit.time < head.sealed)

/-- Nothing was committed under the head's epoch. -/
def Unwritten (head : Head) (commits : List Commit) : Prop :=
  ∀ commit ∈ commits, commit.epoch ≠ head.epoch

theorem an_order_over_an_empty_epoch_misses_no_commit (head : Head) (commits : List Commit) (ordered : Nat)
    (fenced : Fenced head commits) (unwritten : Unwritten head commits) (told : head.sealed ≤ ordered) :
    ∀ commit ∈ commits, commit.time < ordered := by
  intro commit member
  have bound := fenced commit member
  have other := unwritten commit member
  have before := bound.2 (Nat.lt_of_le_of_ne bound.1 other)
  exact Nat.lt_of_lt_of_le before told

theorem the_epoch_alone_misses_a_commit :
    ∃ (head : Head) (commits : List Commit) (ordered : Nat),
      Fenced head commits ∧ head.sealed ≤ ordered ∧ ∃ commit ∈ commits, ordered < commit.time := by
  refine ⟨⟨1, 0⟩, [⟨2, 1, 0⟩], 1, ?_, by decide, ⟨2, 1, 0⟩, by simp, by decide⟩
  intro commit member
  simp at member
  subst member
  exact ⟨by decide, fun lower => absurd lower (by decide)⟩

/-- The last segment is the second of its epoch and holds no commit. -/
theorem a_roll_hides_a_commit :
    ∃ (head : Head) (commits : List Commit) (last ordered : Nat),
      Fenced head commits ∧ (∀ commit ∈ commits, commit.segment ≠ last) ∧ head.sealed ≤ ordered ∧
        ∃ commit ∈ commits, ordered < commit.time := by
  refine ⟨⟨1, 0⟩, [⟨2, 1, 0⟩], 1, 1, ?_, ?_, by decide, ⟨2, 1, 0⟩, by simp, by decide⟩
  · intro commit member
    simp at member
    subst member
    exact ⟨by decide, fun lower => absurd lower (by decide)⟩
  · intro commit member
    simp at member
    subst member
    decide

end RTDB.Erase.UnopenedDrop
