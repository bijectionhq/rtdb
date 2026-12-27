import Std

/-! Row deadline slots. Event identity is checked before edit capacity and time.
The version of a restore and the time of a firing use separate cuts. -/

namespace RTDB.Core.History.Slot

def editable (target : Option Int) (vacant full : Bool) : Prop :=
  ∀ t, target = some t → 0 ≤ t ∧ (vacant = true → full = false)

def fresh (event : Nat) (current : Option Nat) : Prop :=
  event ≠ 0 ∧ current ≠ some event

def due (held : Nat) (deadline : Int) (fired : Option Int) (event : Nat) (now : Int) : Prop :=
  fired = none ∧ held = event ∧ deadline ≤ now

def rearm (current : Option Nat) (event : Nat) (again : Bool) : Prop :=
  again = true ∧ current = some event

def from_cut (arming marker event cap : Nat) : Prop :=
  marker ≤ cap ∧ arming = event

def retained (fired : Option Int) (cap : Int) : Prop :=
  ∀ t, fired = some t → t ≤ cap

def reuse (deadline : Int) (fired : Bool) (now : Int) : Prop :=
  fired = false ∧ now < deadline

theorem full_row_replacement (t : Int) (valid : 0 ≤ t) : editable (some t) false true := by
  simp [editable, valid]

theorem replacement_cannot_end_old_interest {next old : Nat} (h : fresh next (some old)) :
    ¬ rearm (some next) old true := by
  simp [rearm, Ne.symm (show old ≠ next by simpa using h.2)]

theorem fired_once (held event : Nat) (deadline fired now : Int) :
    ¬ due held deadline (some fired) event now := by simp [due]

theorem due_never_reuses {held event : Nat} {deadline now : Int}
    (h : due held deadline none event now) (pending : Bool) :
    ¬ reuse deadline pending now := fun r => (Int.not_lt_of_ge h.2.2) r.2

theorem later_restore_excluded {marker cap : Nat} (later : cap < marker) (arming event : Nat) :
    ¬ from_cut arming marker event cap := fun h => (Nat.not_le_of_lt later) h.1

theorem firing_cut {fired cap : Int} :
    ¬ retained (some fired) cap ↔ cap < fired := by simp [retained]

end RTDB.Core.History.Slot
