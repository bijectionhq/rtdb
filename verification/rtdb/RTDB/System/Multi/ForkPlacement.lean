/-! The attach of a prepared fork that is placed in another pool, from its claim to its end.

The claim records the placement, the owner and the name (`ForkPublication`). The attach then reserves the placement in the
route, moves the head there, publishes the route, marks the source and records `Attached`. The client, its control process
and any other control process send the steps, in any order, and each may stop between two of them. So a run here is any list
of `Act`, and a crash is a list that ends early.

Production correspondence (shell rules `route-journal`, by reading):
- `claim`: `LifecycleDesk::claim_attach`. `expire`: `LifecycleActs::expire_fork` before a claim. Each is a create-only write
  of the one disposition, so only one of them happens, and a claimed attach never expires.
- `reserve`, `publish`, `mark`, `finish`: the steps of `LifecycleDesk::complete_attach`. It reads what to do from the claim
  and takes nothing from its caller.
- `fence` and `adopt`: the two halves of `MovePool`. `refuse`: the source ends a quarantined fork that it cannot let go
  (`end_unplaceable_fork_locked`), and `release` gives its placement up.
- `quarantine`: `judge_incident` takes the fence off a source and leaves an adopted head to its move, as in `MoveStates`,
  which also covers a fence that is checked and lands later.
- One `retry` is one call of `complete_attach` that is not interrupted. `ControlPlane::recover_attaches` makes it for every
  claim that two scans in a row find, while a control process runs and the preparation pool has a live member.

A fork that stays in its preparation pool selects no move, and is not in this model. -/

set_option autoImplicit false

namespace RTDB.System.Multi.ForkPlacement

inductive Claim where
  | open_ | attaching | attached
  deriving DecidableEq

inductive Route where
  | vacant | reserved | routed
  deriving DecidableEq

/-- `source` and `fenced`: the preparation pool holds the head. `settled`: the destination holds it and it selects no move. -/
inductive Head where
  | source | fenced | adopted | settled
  deriving DecidableEq

inductive Condition where
  | clear | quarantined | ended
  deriving DecidableEq

structure State where
  claim : Claim
  /-- The claim says which pool the fork goes to. -/
  placed : Bool
  route : Route
  head : Head
  standing : Condition
  deriving DecidableEq

inductive Act where
  | claim | expire | reserve | fence | refuse | release | adopt | publish | mark | finish | quarantine | clear
  deriving DecidableEq

def step (s : State) : Act → State
  | .claim => if s.claim = .open_ ∧ s.standing ≠ .ended then { s with claim := .attaching, placed := true } else s
  | .expire => if s.claim = .open_ then { s with standing := .ended } else s
  | .reserve => if s.claim = .attaching ∧ s.placed = true ∧ s.route = .vacant then { s with route := .reserved } else s
  | .fence =>
    if s.claim = .attaching ∧ s.route = .reserved ∧ s.head = .source ∧ s.standing = .clear then { s with head := .fenced }
    else s
  | .refuse =>
    if s.claim = .attaching ∧ s.route = .reserved ∧ s.head = .source ∧ s.standing = .quarantined then
      { s with standing := .ended }
    else s
  | .release => if s.standing = .ended ∧ s.route = .reserved then { s with route := .vacant } else s
  | .adopt => if s.head = .fenced then { s with head := .adopted } else s
  | .publish => if s.claim = .attaching ∧ s.route = .reserved ∧ s.head = .adopted then { s with route := .routed } else s
  | .mark => if s.claim = .attaching ∧ s.route = .routed ∧ s.head = .adopted then { s with head := .settled } else s
  | .finish => if s.claim = .attaching ∧ s.head = .settled then { s with claim := .attached } else s
  | .quarantine =>
    if s.standing = .ended then s
    else { s with standing := .quarantined, head := if s.head = .fenced then .source else s.head }
  | .clear => if s.standing = .quarantined then { s with standing := .clear } else s

/-- The fork is prepared and nobody has asked for it yet. -/
def start : State := ⟨.open_, false, .vacant, .source, .clear⟩

def run (s : State) (acts : List Act) : State := acts.foldl step s

/-- The head selects the move of this attach. -/
def moving (s : State) : Bool := decide (s.head = .fenced ∨ s.head = .adopted)

/-- The attach is over: the fork is published where it was placed, or it ended and holds no placement. -/
def over (s : State) : Bool := decide (
  (s.claim = .attached ∧ s.route = .routed ∧ s.head = .settled) ∨
  (s.standing = .ended ∧ s.route = .vacant ∧ s.head = .source))

def sound (s : State) : Bool := decide (
  (s.claim ≠ .open_ → s.placed = true) ∧
  (s.route ≠ .vacant → s.claim ≠ .open_) ∧
  (s.head = .fenced → s.claim = .attaching ∧ s.route = .reserved) ∧
  (s.head = .adopted → s.claim = .attaching ∧ s.route ≠ .vacant) ∧
  (s.route = .routed → s.head = .adopted ∨ s.head = .settled) ∧
  (s.head = .settled → s.claim ≠ .open_ ∧ s.route = .routed) ∧
  (s.claim = .attached → s.head = .settled) ∧
  (s.standing = .ended → s.head = .source))

def everyState (p : State → Bool) : Bool :=
  [Claim.open_, .attaching, .attached].all fun claim => [false, true].all fun placed =>
  [Route.vacant, .reserved, .routed].all fun route => [Head.source, .fenced, .adopted, .settled].all fun head =>
  [Condition.clear, .quarantined, .ended].all fun standing => p ⟨claim, placed, route, head, standing⟩

theorem of_everyState {p : State → Bool} (all : everyState p = true) (s : State) : p s = true := by
  obtain ⟨claim, placed, route, head, standing⟩ := s
  simp only [everyState, List.all_eq_true] at all
  exact all claim (by cases claim <;> simp) placed (by cases placed <;> simp) route (by cases route <;> simp)
    head (by cases head <;> simp) standing (by cases standing <;> simp)

theorem of_everyStep {acts : List Act} {p : State → Act → Bool}
    (all : (everyState fun s => acts.all fun act => p s act) = true) (s : State) (act : Act) (among : act ∈ acts) :
    p s act = true :=
  List.all_eq_true.mp (of_everyState all s) act among

def acts : List Act :=
  [.claim, .expire, .reserve, .fence, .refuse, .release, .adopt, .publish, .mark, .finish, .quarantine, .clear]

theorem step_sound {s : State} (kept : sound s = true) (act : Act) : sound (step s act) = true := by
  have all : (everyState fun s => acts.all fun act => decide (sound s = true → sound (step s act) = true)) = true := by
    decide +kernel
  exact of_decide_eq_true (of_everyStep all s act (by cases act <;> simp [acts])) kept

theorem run_sound {s : State} (kept : sound s = true) (steps : List Act) : sound (run s steps) = true := by
  induction steps generalizing s with
  | nil => exact kept
  | cons act rest ih => exact ih (step_sound kept act)

theorem start_sound : sound start = true := by decide +kernel

/-- One call of `complete_attach`. A step that another process took already changes nothing. -/
def retry : List Act := [.reserve, .fence, .refuse, .release, .adopt, .publish, .mark, .finish]

/-- **Every claimed attach ends without its client.** Wherever the processes stopped, and whatever ran beside them, one call
that is not interrupted ends the attach, and no head selects its move any more. -/
theorem one_call_ends_a_claimed_attach (steps : List Act) (claimed : (run start steps).claim ≠ .open_) :
    over (run (run start steps) retry) = true := by
  have all : (everyState fun s => decide (sound s = true → s.claim ≠ .open_ → over (run s retry) = true)) = true := by
    decide +kernel
  exact of_decide_eq_true (of_everyState all (run start steps)) (run_sound start_sound steps) claimed

theorem an_ended_attach_selects_no_move {s : State} (done : over s = true) : moving s = false := by
  have all : (everyState fun s => decide (over s = true → moving s = false)) = true := by decide +kernel
  exact of_decide_eq_true (of_everyState all s) done

/-- **Every selected move is recorded with its placement.** So the recovery that lists the claims finds each of them, and
the claim says where the move goes. -/
theorem a_selected_move_has_a_claim_with_its_placement (steps : List Act) (selected : moving (run start steps) = true) :
    (run start steps).claim = .attaching ∧ (run start steps).placed = true := by
  have all : (everyState fun s => decide (sound s = true → moving s = true → s.claim = .attaching ∧ s.placed = true)) =
      true := by decide +kernel
  exact of_decide_eq_true (of_everyState all (run start steps)) (run_sound start_sound steps) selected

/-- An ended attach stays ended under further calls. A call that runs late finds nothing to do. -/
theorem a_late_call_changes_nothing (steps : List Act) (done : over (run start steps) = true) :
    over (run (run start steps) retry) = true := by
  have all : (everyState fun s => decide (sound s = true → over s = true → over (run s retry) = true)) = true := by
    decide +kernel
  exact of_decide_eq_true (of_everyState all (run start steps)) (run_sound start_sound steps) done

/-! ## The controls -/

/-- What reaches the fork when nobody finishes its attach: its own timer, a quarantine and its clearance. -/
def outside : List Act := [.expire, .quarantine, .clear]

/-- **Control (A).** Nothing but a call of `complete_attach` ends an adopted head's move. The fork's timer finds the claim
and changes nothing, so without the recovery one stopped client leaves the head closed for good. -/
theorem an_adopted_fork_waits_for_a_call {s : State} (held : s.head = .adopted) (claimed : s.claim = .attaching)
    (steps : List Act) (alone : ∀ act ∈ steps, act ∈ outside) : (run s steps).head = .adopted := by
  have all : (everyState fun s => outside.all fun act => decide (s.head = .adopted → s.claim = .attaching →
      (step s act).head = .adopted ∧ (step s act).claim = .attaching)) = true := by decide +kernel
  induction steps generalizing s with
  | nil => exact held
  | cons act rest ih =>
    have one := of_decide_eq_true (of_everyStep all s act (alone act (by simp))) held claimed
    exact ih one.1 one.2 fun later among => alone later (by simp [among])

/-- **Control (B).** A claim that does not say where the fork goes. The recovery finds it and can do nothing, and the timer
of the fork no longer ends it. -/
theorem a_claim_without_a_placement_never_ends :
    run (run ⟨.attaching, false, .vacant, .source, .clear⟩ retry) [.expire] =
      ⟨.attaching, false, .vacant, .source, .clear⟩ := by decide +kernel

#print axioms one_call_ends_a_claimed_attach
#print axioms an_ended_attach_selects_no_move
#print axioms a_selected_move_has_a_claim_with_its_placement
#print axioms a_late_call_changes_nothing
#print axioms an_adopted_fork_waits_for_a_call
#print axioms a_claim_without_a_placement_never_ends

end RTDB.System.Multi.ForkPlacement
