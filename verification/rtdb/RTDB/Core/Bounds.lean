import Logkeeper.Contract

set_option autoImplicit false

/-!
A charge against a limit, and a witnessed instant against a deadline.
The log, the pins and the folded clock decide admission and expiry by these laws.
`RTDB.Log.Contract` states the runs of a log over them, and the declarations keep that namespace.
-/
namespace RTDB.Log.Contract

open _root_.Logkeeper.Contract

def admits (limit held requested : Nat) : Bool := decide (held + requested ≤ limit)

theorem admits_iff (limit held requested : Nat) :
    admits limit held requested = true ↔ held + requested ≤ limit := by
  simp [admits]

theorem admits_one (limit held : Nat) : admits limit held 1 = true ↔ held < limit := by
  rw [admits_iff]
  omega

theorem smaller_charge {limit held paid spent : Nat}
    (accepted : admits limit held paid = true) (part : spent ≤ paid) :
    admits limit held spent = true :=
  (admits_iff ..).mpr (Nat.le_trans (Nat.add_le_add_left part held) ((admits_iff ..).mp accepted))

def liveAt (floor deadline : Int) : Bool := decide (floor < deadline)
def passedAt (floor deadline : Int) : Bool := decide (deadline ≤ floor)

theorem liveAt_iff (floor deadline : Int) : liveAt floor deadline = true ↔ floor < deadline := by
  simp [liveAt]

theorem passedAt_iff (floor deadline : Int) : passedAt floor deadline = true ↔ deadline ≤ floor := by
  simp [passedAt]

/-- The issued floor and ceiling may refer to different instants of a call. -/
structure Observation (start finish : Int) where
  time : WitnessedTime
  valid : time.bounds start finish

theorem witnessed_expiry {start finish lo deadline : Int} (o : Observation start finish)
    (observed : o.time.floor = some lo) (past : passedAt lo deadline = true) :
    deadline ≤ finish :=
  WitnessedTime.passed_sound o.valid ⟨lo, observed, (passedAt_iff ..).mp past⟩

end RTDB.Log.Contract
