import RTDB.System.Multi.MoveStates

/-! The part of a balance move before `MoveStates` starts: from the class work to the admission by the destination.

One control process holds the class and its work. Another can take both over, and the first is not fenced: a reservation that
it sent lands by the version of the route slot alone. The holder drops the work once the destination has closed and the slot
shows no reservation, so a reservation can land for which no work is left.

Production correspondence (shell rules `route-journal`, by reading):
- `send`, `land`: `transit_route` with `RouteStep::Reserve`. The destination is read as open, then the slot is compared at the
  version read. Every write of the slot moves its version, so it clears `sent`.
- `close`: `PoolDraining` or `PoolClosed` of the destination. Both records are written once and never removed.
- `drop`: `execute_balance_move` answers `false` and `balance_class` stores no next work.
- `admit`, `cancel`: `RouteStep::Admit` by a process that still runs the order: the journal of the destination decides which.
- `stop`: the earlier holder ends. What it sent can still land.
- `recover`: `recover_refused_move` on every control process, every five seconds.

`everyState` is spelled out here because it ranges over other fields than that of `MoveStates`. -/

set_option autoImplicit false

namespace RTDB.System.Multi.BalanceReservation

/-- The route slot, as far as this order goes. It names the source in all of them. -/
inductive Slot where
  | routed | reserved | admitted | returned
  deriving DecidableEq

structure State where
  slot : Slot
  closed : Bool
  /-- The class record names the order. -/
  work : Bool
  /-- An earlier holder still runs the order. -/
  earlier : Bool
  /-- A reservation that saw the destination open can still land. -/
  sent : Bool
  deriving DecidableEq

/-- A process runs the order: the holder of the work, or one that held it before. -/
def State.runs (s : State) : Bool := s.work || s.earlier

inductive Act where
  | send | land | close | drop | admit | cancel | stop | recover
  deriving DecidableEq

def step (s : State) : Act → State
  | .send =>
    if s.runs = true ∧ s.slot = .routed ∧ s.closed = false then { s with sent := true } else s
  | .land => if s.sent = true then { s with slot := .reserved, sent := false } else s
  | .close => { s with closed := true }
  | .drop => if s.slot = .returned ∨ (s.slot = .routed ∧ s.closed = true) then { s with work := false } else s
  | .admit =>
    if s.runs = true ∧ s.slot = .reserved ∧ s.closed = false then { s with slot := .admitted } else s
  | .cancel =>
    if s.runs = true ∧ s.slot = .reserved ∧ s.closed = true then { s with slot := .returned } else s
  | .stop => { s with earlier := false }
  | .recover => if s.slot = .reserved ∧ s.closed = true then { s with slot := .returned } else s

/-- Two holders run the order and nothing is sent yet. -/
def start : State := ⟨.routed, false, true, true, false⟩

def run (s : State) (acts : List Act) : State := acts.foldl step s

def sound (s : State) : Bool := decide (
  (s.sent = true → s.slot = .routed) ∧
  (s.work = false → s.closed = true ∨ s.slot = .returned) ∧
  (s.slot = .returned → s.closed = true))

def everyState (p : State → Bool) : Bool :=
  [Slot.routed, .reserved, .admitted, .returned].all fun slot =>
  [false, true].all fun closed => [false, true].all fun work => [false, true].all fun earlier => [false, true].all fun sent =>
    p ⟨slot, closed, work, earlier, sent⟩

theorem of_everyState {p : State → Bool} (all : everyState p = true) (s : State) : p s = true := by
  obtain ⟨slot, closed, work, earlier, sent⟩ := s
  simp only [everyState, List.all_eq_true] at all
  exact all slot (by cases slot <;> simp) closed (by cases closed <;> simp) work (by cases work <;> simp)
    earlier (by cases earlier <;> simp) sent (by cases sent <;> simp)

theorem of_everyStep {acts : List Act} {p : State → Act → Bool}
    (all : (everyState fun s => acts.all fun act => p s act) = true) (s : State) (act : Act) (among : act ∈ acts) :
    p s act = true :=
  List.all_eq_true.mp (of_everyState all s) act among

def acts : List Act := [.send, .land, .close, .drop, .admit, .cancel, .stop, .recover]

theorem step_sound {s : State} (kept : sound s = true) (act : Act) : sound (step s act) = true := by
  have all : (everyState fun s => acts.all fun act => decide (sound s = true → sound (step s act) = true)) = true := by
    decide +kernel
  exact of_decide_eq_true (of_everyStep all s act (by cases act <;> simp [acts])) kept

theorem run_sound {s : State} (kept : sound s = true) (steps : List Act) : sound (run s steps) = true := by
  induction steps generalizing s with
  | nil => exact kept
  | cons act rest ih => exact ih (step_sound kept act)

theorem start_sound : sound start = true := by decide +kernel

/-- **A reservation that no work resumes waits for a closed pool.** So the recovery needs only that sign, and it takes no
move from a holder that could still make it. -/
theorem a_reservation_without_work_waits_for_a_closed_pool {steps : List Act}
    (held : (run start steps).slot = .reserved) : (run start steps).work = true ∨ (run start steps).closed = true := by
  have all : (everyState fun s =>
      decide (sound s = true → s.slot = .reserved → s.work = true ∨ s.closed = true)) = true := by decide +kernel
  exact of_decide_eq_true (of_everyState all (run start steps)) (run_sound start_sound steps) held

/-- **The recovery gives the source back.** After every run, one pass leaves no reservation toward a closed pool, and no act
after it reserves again for this order. -/
theorem a_recovered_reservation_never_returns {steps : List Act} (held : (run start steps).slot = .reserved)
    (closed : (run start steps).closed = true) (later : List Act) :
    (run (step (run start steps) .recover) later).slot = .returned := by
  have one : (everyState fun s => decide (s.slot = .reserved → s.closed = true → s.sent = false →
      (step s .recover).slot = .returned ∧ (step s .recover).sent = false)) = true := by decide +kernel
  have kept : (everyState fun s => acts.all fun act => decide (s.slot = .returned → s.sent = false →
      (step s act).slot = .returned ∧ (step s act).sent = false)) = true := by decide +kernel
  have settled : (everyState fun s => decide (sound s = true → s.slot = .reserved → s.sent = false)) = true := by
    decide +kernel
  have quiet := of_decide_eq_true (of_everyState settled (run start steps)) (run_sound start_sound steps) held
  have began := of_decide_eq_true (of_everyState one (run start steps)) held closed quiet
  generalize step (run start steps) .recover = s at began ⊢
  induction later generalizing s with
  | nil => exact began.1
  | cons act rest ih =>
    exact ih _ (of_decide_eq_true (of_everyStep kept s act (by cases act <;> simp [acts])) began.1 began.2)

/-- The run that strands a reservation, and what one pass of the recovery makes of it. -/
def stranding : List Act := [.send, .close, .drop, .land, .stop]

theorem a_late_reservation_is_stranded :
    run start stranding = ⟨.reserved, true, false, false, false⟩ ∧
      (run start (stranding ++ [.recover])).slot = .returned := by decide +kernel

/-- **Control.** Without the recovery it stays for good: no work names the order and no process runs it. -/
theorem a_stranded_reservation_waits_for_the_recovery (later : List Act) (alone : Act.recover ∉ later) :
    (run (run start stranding) later).slot = .reserved := by
  have kept : (everyState fun s => acts.all fun act => decide (act ≠ .recover →
      s = ⟨.reserved, true, false, false, false⟩ → step s act = s)) = true := by decide +kernel
  rw [a_late_reservation_is_stranded.1]
  induction later with
  | nil => rfl
  | cons act rest ih =>
    have same : step ⟨.reserved, true, false, false, false⟩ act = ⟨.reserved, true, false, false, false⟩ :=
      of_decide_eq_true (of_everyStep kept _ act (by cases act <;> simp [acts])) (fun is => alone (by simp [is])) rfl
    show (run (step _ act) rest).slot = .reserved
    rw [same]
    exact ih fun among => alone (by simp [among])

#print axioms a_reservation_without_work_waits_for_a_closed_pool
#print axioms a_recovered_reservation_never_returns
#print axioms a_late_reservation_is_stranded
#print axioms a_stranded_reservation_waits_for_the_recovery

end RTDB.System.Multi.BalanceReservation
