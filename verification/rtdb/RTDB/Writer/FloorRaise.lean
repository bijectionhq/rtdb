import Std

set_option autoImplicit false

/-! A write records a raise once.
A retry still has to put the recorded floor in force at the head and in the published root. -/

namespace RTDB.Writer.FloorRaise

def measurementFloor (held : Nat) (recorded : Option Nat) : Nat :=
  max held (recorded.getD 0)

theorem scan_covers_exactly_the_observed_floors (held : Nat) (recorded : Option Nat) (limit : Nat) :
    measurementFloor held recorded ≤ limit ↔
      held ≤ limit ∧ ∀ atFloor, recorded = some atFloor → atFloor ≤ limit := by
  cases recorded <;> simp [measurementFloor, Nat.max_le]

theorem a_later_raise_invalidates_the_scan {held later : Nat} {recorded : Option Nat}
    (overtaken : measurementFloor held recorded < later) :
    held < later ∧ ∀ atFloor, recorded = some atFloor → atFloor < later := by
  have covered := (scan_covers_exactly_the_observed_floors held recorded _).mp (Nat.le_refl _)
  exact ⟨Nat.lt_of_le_of_lt covered.1 overtaken,
    fun _ h => Nat.lt_of_le_of_lt (covered.2 _ h) overtaken⟩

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

inductive PinReport where
  | outside
  | below
  | witness

def pinReport (held requested clamp : Nat) : PinReport :=
  if held < requested then (if held = clamp then .witness else .below) else .outside

theorem witness_is_the_clamped_cut (held requested clamp : Nat) :
    pinReport held requested clamp = .witness ↔
      binding held requested ∧ target requested (some held) = clamp := by
  by_cases h : held < requested
  · by_cases same : held = clamp
    · subst clamp
      simp [pinReport, binding, target, h, Nat.min_eq_right (Nat.le_of_lt h)]
    · simp [pinReport, binding, target, h, Nat.min_eq_right (Nat.le_of_lt h), same]
  · simp [pinReport, binding, h]

def rollover (cut : Option (Option Nat)) (raised : Option Nat) : Prop :=
  ∃ previous, cut = some previous ∧ previous ≠ raised

theorem a_missing_cut_cannot_roll (raised : Option Nat) : ¬ rollover none raised := by
  simp [rollover]

inductive ReactionWindow where
  | live (head floor : Nat)
  | checkpoint (cap : Nat)

def reactionWindow (head floor : Nat) : Option Nat → ReactionWindow
  | none => .live head floor
  | some cap => .checkpoint cap

theorem a_restore_is_independent_of_the_live_window (cap head floor later raised : Nat) :
    reactionWindow head floor (some cap) = reactionWindow later raised (some cap) := rfl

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
