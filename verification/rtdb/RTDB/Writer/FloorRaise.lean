import Std

set_option autoImplicit false

/-! A write records a raise once.
A retry still has to put the recorded floor in force at the head and in the published root. -/

namespace RTDB.Writer.FloorRaise

def boundaryLimit (recorded : Nat) (sealedEnd : Option Nat) : Nat := sealedEnd.getD recorded

theorem a_seal_fixes_the_search (live archived last : Nat) :
    boundaryLimit live (some last) = boundaryLimit archived (some last) ∧
    boundaryLimit live (some last) = last := by
  simp [boundaryLimit]

theorem without_a_seal_the_head_bounds_the_search (recorded : Nat) :
    boundaryLimit recorded none = recorded := rfl

def admitted (requested head : Nat) : Prop := requested ≤ head
def binding (held requested : Nat) : Prop := held < requested
def target (requested : Nat) (clamp : Option Nat) : Nat := min requested (clamp.getD requested)

def record (goal effective : Nat) (folded : Option Nat) : Prop :=
  max effective (folded.getD 0) < goal

def pending (goal effective : Nat) (root : Option Nat) : Prop :=
  ¬ (goal ≤ effective ∧ ∃ published, root = some published ∧ goal ≤ published)

def collect (collected goal effective : Nat) : Prop := collected < goal ∧ collected < effective

theorem clamp_keeps_head_and_hold {requested head held : Nat} (ok : admitted requested head) :
    target requested (some held) ≤ head ∧ target requested (some held) ≤ held ∧
    (target requested (some held) < requested ↔ binding held requested) := by
  simp [admitted, binding, target] at * <;> omega

theorem retry_after_fold {goal effective : Nat} (root : Option Nat) (behind : effective < goal) :
    ¬ record goal effective (some goal) ∧ pending goal effective root := by
  simp [record, pending, Nat.not_le.mpr behind] <;> omega

theorem missing_root_never_finishes (goal effective : Nat) : pending goal effective none := by
  simp [pending]

theorem collection_respects_hold {requested held effective collected : Nat}
    (due : collect collected (target requested (some held)) effective) :
    collected < held ∧ collected < requested ∧ collected < effective := by
  simp [collect, target] at due
  omega

end RTDB.Writer.FloorRaise
