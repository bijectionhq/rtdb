import Std

set_option autoImplicit false

/-! A keyed reaction observes signed rows at their coordinates.
An erase with no single coordinate ends each lane's feed (transaction.allium).
The writer combines all observations of a place before asking for its lane layout. -/

namespace RTDB.Writer.KeyedWake

inductive Wake where
  | one (coordinate : Nat)
  | every
  deriving DecidableEq

def enrolled (start frame : Nat) : Bool := decide (start ≤ frame)

theorem enrollment_reaches_later_frames {start frame later : Nat}
    (observes : enrolled start frame = true) (order : frame ≤ later) :
    enrolled start later = true := by
  simp [enrolled] at observes ⊢
  exact Nat.le_trans observes order

def visibleLayout (id generation observed : Nat) : Prop :=
  id ≠ 0 ∧ 0 < generation ∧ generation ≤ observed

theorem witnessed_generation_is_enrolled {id generation observed frame : Nat}
    (seen : visibleLayout id generation observed) (later : observed ≤ frame) :
    enrolled generation frame = true := by
  simp [enrolled]
  exact Nat.le_trans seen.2.2 later

def addressed (coordinate : Option Nat) (erase : Bool) : Option Wake :=
  match coordinate with
  | some h => some (.one h)
  | none => if erase then some .every else none

/-- A set of signed coordinates can be extended only while every observation names one.
An absent set means that every lane must wake. -/
def combined {H : Type} (held : Option H) (wake : Wake) : Option (H × Nat) :=
  match held, wake with
  | some seen, .one h => some (seen, h)
  | _, _ => none

def observe (held : Option (List Nat)) (wake : Wake) : Option (List Nat) :=
  (combined held wake).map fun (seen, h) => h :: seen

theorem all_lanes_stay_awake (later : List Wake) :
    later.foldl observe none = none := by
  induction later with
  | nil => rfl
  | cons wake rest ih => cases wake <;> exact ih

theorem an_erase_reaches_every_lane (earlier later : List Wake) (held : Option (List Nat)) :
    addressed none true = some .every ∧
      (earlier ++ (.every :: later)).foldl observe held = none := by
  constructor
  · rfl
  · rw [List.foldl_append, List.foldl_cons]
    cases earlier.foldl observe held <;> exact all_lanes_stay_awake later

end RTDB.Writer.KeyedWake
