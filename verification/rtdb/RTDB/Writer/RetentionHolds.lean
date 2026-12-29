import Std

set_option autoImplicit false

/-! All inputs refer to one applied prefix.
Missing time evidence neither retires a fence nor proves the last decision is inside the window. -/

namespace RTDB.Writer.RetentionHolds

def rootFor (named requested : Vector UInt8 16) : Prop := named = requested

def withinFrontier (position frontier : Nat) : Prop := position ≤ frontier

theorem a_root_cannot_serve_two_databases {named first second : Vector UInt8 16}
    (left : rootFor named first) (right : rootFor named second) : first = second :=
  Eq.trans (Eq.symm left) right

/-- A raise, collection boundary or committed restore already covered by the standing. -/
def alreadyRecorded (recorded : Option Nat) (requested : Nat) : Prop :=
  ∃ bound, recorded = some bound ∧ requested ≤ bound

theorem a_later_record_keeps_retries {prior current requested : Nat}
    (repeatable : alreadyRecorded (some prior) requested) (advance : prior ≤ current) :
    alreadyRecorded (some current) requested := by
  obtain ⟨bound, eq, le⟩ := repeatable
  cases eq
  exact ⟨current, rfl, Nat.le_trans le advance⟩

def retired (recorded : Option Int) (floor : Int) : Prop :=
  ∃ time, recorded = some time ∧ time < floor

def needBirths (recorded : Option Int) (opening : Int) : Prop :=
  ¬ ∃ time, recorded = some time ∧ opening ≤ time

def lower (cursor standing : Option Nat) : Option Nat :=
  match cursor, standing with
  | none, other => other
  | some v, none => some v
  | some v, some w => some (min v w)

def stands (fence : Nat) (raised : Option Nat) (expired : Bool) : Prop :=
  expired = false ∧ raised.getD fence ≤ fence

def fenced (fence : Nat) (raised : Option Nat) (expired : Bool) : Option Nat :=
  if expired = false ∧ raised.getD fence ≤ fence then some fence else none

def searchOpening (floor opening : Int) : Prop := floor < opening

def held (floor opening : Int) (recorded : Option Int) : Prop :=
  ∃ time, recorded = some time ∧ floor ≤ time ∧ time < opening

def ownFrame (position opening : Nat) (inherited : Option Nat) : Prop :=
  opening < position ∧ inherited.getD opening < position

theorem a_surviving_frame_is_local {position survivor opening frontier : Nat}
    {inherited : Option Nat} (localFrame : ownFrame position opening inherited)
    (advance : position ≤ survivor) (applied : withinFrontier survivor frontier) :
    ownFrame survivor opening inherited ∧ position ≤ frontier :=
  ⟨⟨Nat.lt_of_lt_of_le localFrame.1 advance, Nat.lt_of_lt_of_le localFrame.2 advance⟩,
    Nat.le_trans advance applied⟩

theorem unknown_time_protects_both (floor opening : Int) :
    ¬ retired none floor ∧ needBirths none opening := by
  simp [retired, needBirths]

theorem skip_births_requires_evidence {recorded : Option Int} {opening : Int}
    (skip : ¬ needBirths recorded opening) :
    ∃ time, recorded = some time ∧ opening ≤ time := by
  exact Classical.byContradiction skip

theorem no_opening_skipped {floor opening : Int} {recorded : Option Int}
    (keep : held floor opening recorded) : searchOpening floor opening ∧ ¬ retired recorded floor := by
  obtain ⟨time, rfl, readable, before⟩ := keep
  exact ⟨Int.lt_of_le_of_lt readable before, by simp [retired, Int.not_lt.mpr readable]⟩

theorem fence_and_window_both_hold (fence version : Nat)
    (raised : Option Nat) (expired : Bool) (live : stands fence raised expired) :
    ∃ v, lower (fenced fence raised expired) (some version) = some v ∧
      v ≤ fence ∧ v ≤ version := by
  unfold stands at live
  rw [fenced, ite_eq_left live]
  exact ⟨_, rfl, Nat.min_le_left .., Nat.min_le_right ..⟩

theorem no_frame_at_either_birth (opening birth : Nat) :
    ¬ ownFrame opening opening (some birth) ∧ ¬ ownFrame birth opening (some birth) := by
  simp [ownFrame]

end RTDB.Writer.RetentionHolds
