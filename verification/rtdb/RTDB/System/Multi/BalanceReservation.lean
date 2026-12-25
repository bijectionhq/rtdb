import RTDB.System.Multi.MoveStates

/-! The part of a balance move before `MoveStates` starts: from the class work to the admission by the destination.

One control process holds the class and its work. Another can take both over, and the first is not fenced: a reservation that
it sent lands by the version of the route slot alone. The holder drops the work once the destination has closed and the slot
shows no reservation, so a reservation can land for which no work is left.

The order can also be planned while an earlier move of the database is published and not released (`ahead`): the route already
names the generation, and the slot is not free yet. The holder then keeps the work and asks again.

Production correspondence (shell rules `route-journal`, by reading):
- `send`, `land`: `transit_route` with `RouteStep::Reserve`. The destination is read as open, then the slot is compared at the
  version read. Every write of the slot moves its version, so it clears `sent`.
- `close`: `PoolDraining` or `PoolClosed` of the destination. Both records are written once and never removed.
- `reach`: the release of the earlier move.
- `other`: another order reserves the route at this generation. `MoveClaim` shows that this uses the generation up.
- `drop`: `execute_balance_move` answers `false` and `balance_class` stores no next work. While the slot is `ahead` the order
  hears `Claim::Wait`, an error, and the work stays (`MoveClaim`, link area `move_claim`).
- `admit`, `cancel`: `RouteStep::Admit` by a process that still runs the order: the journal of the destination decides which.
- `complete`: the source refuses the move and the route takes it back, or the destination serves and the slot is released.
- `stop`: the earlier holder ends. What it sent can still land.
- `recover`: `recover_refused_move` on every control process, every five seconds, and `end_left_balance` for what that finds:
  `left_move` leaves a move that the work names and ends any other.

`everyState` is spelled out here because it ranges over other fields than that of `MoveStates`. -/

set_option autoImplicit false

namespace RTDB.System.Multi.BalanceReservation

/-- The route slot, as far as this order goes. `over`: the generation is used up, by this order or by another one. -/
inductive Slot where
  | ahead | routed | reserved | admitted | over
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
  | reach | other | send | land | close | drop | admit | cancel | complete | stop | recover
  deriving DecidableEq

def step (s : State) : Act → State
  | .reach => if s.slot = .ahead then { s with slot := .routed } else s
  | .other => if s.slot = .routed then { s with slot := .over, sent := false } else s
  | .send =>
    if s.runs = true ∧ s.slot = .routed ∧ s.closed = false then { s with sent := true } else s
  | .land => if s.sent = true then { s with slot := .reserved, sent := false } else s
  | .close => { s with closed := true }
  | .drop => if s.slot = .over ∨ (s.slot = .routed ∧ s.closed = true) then { s with work := false } else s
  | .admit =>
    if s.runs = true ∧ s.slot = .reserved ∧ s.closed = false then { s with slot := .admitted } else s
  | .cancel =>
    if s.runs = true ∧ s.slot = .reserved ∧ s.closed = true then { s with slot := .over } else s
  | .complete => if s.runs = true ∧ s.slot = .admitted then { s with slot := .over } else s
  | .stop => { s with earlier := false }
  | .recover =>
    if (s.slot = .reserved ∧ s.closed = true) ∨ (s.work = false ∧ (s.slot = .reserved ∨ s.slot = .admitted)) then
      { s with slot := .over }
    else s

/-- Two holders run the order, nothing is sent yet, and an earlier move of the database is not released. -/
def start : State := ⟨.ahead, false, true, true, false⟩

def run (s : State) (acts : List Act) : State := acts.foldl step s

def sound (s : State) : Bool := decide (
  (s.sent = true → s.slot = .routed) ∧
  (s.work = false → s.slot = .over ∨ (s.closed = true ∧ s.slot ≠ .ahead)) ∧
  (s.slot = .admitted → s.work = true))

def everyState (p : State → Bool) : Bool :=
  [Slot.ahead, .routed, .reserved, .admitted, .over].all fun slot =>
  [false, true].all fun closed => [false, true].all fun work => [false, true].all fun earlier => [false, true].all fun sent =>
    p ⟨slot, closed, work, earlier, sent⟩

theorem of_everyState {p : State → Bool} (all : everyState p = true) (s : State) : p s = true := by
  obtain ⟨slot, closed, work, earlier, sent⟩ := s
  simp only [everyState, List.all_eq_true] at all
  exact all slot (by cases slot <;> simp) closed (by cases closed <;> simp) work (by cases work <;> simp)
    earlier (by cases earlier <;> simp) sent (by cases sent <;> simp)

def acts : List Act :=
  [.reach, .other, .send, .land, .close, .drop, .admit, .cancel, .complete, .stop, .recover]

theorem step_sound {s : State} (kept : sound s = true) (act : Act) : sound (step s act) = true := by
  have all : (everyState fun s => acts.all fun act => decide (sound s = true → sound (step s act) = true)) = true := by
    decide +kernel
  exact of_decide_eq_true (List.all_eq_true.mp (of_everyState all s) act (by cases act <;> simp [acts])) kept

theorem run_sound {s : State} (kept : sound s = true) (steps : List Act) : sound (run s steps) = true :=
  List.foldlRecOn (motive := fun s => sound s = true) steps step kept fun _ held act _ => step_sound held act

theorem start_sound : sound start = true := by decide +kernel

/-- **A reservation that no work resumes waits for a closed pool.** So the recovery needs only that sign, and it takes no
move from a holder that could still make it. -/
theorem a_reservation_without_work_waits_for_a_closed_pool {steps : List Act}
    (held : (run start steps).slot = .reserved) : (run start steps).work = true ∨ (run start steps).closed = true := by
  have all : (everyState fun s =>
      decide (sound s = true → s.slot = .reserved → s.work = true ∨ s.closed = true)) = true := by decide +kernel
  exact of_decide_eq_true (of_everyState all (run start steps)) (run_sound start_sound steps) held

/-- **Work is dropped only once its order can't be selected.** What still lands afterwards was sent while the destination was
open, and that is closed now. -/
theorem an_admitted_move_keeps_its_work {steps : List Act} (held : (run start steps).slot = .admitted) :
    (run start steps).work = true := by
  have all : (everyState fun s => decide (sound s = true → s.slot = .admitted → s.work = true)) = true := by
    decide +kernel
  exact of_decide_eq_true (of_everyState all (run start steps)) (run_sound start_sound steps) held

/-- **One pass ends a move that no work names**, in every state and so whatever led to it. -/
theorem one_pass_ends_a_left_move (s : State) (left : s.work = false) (held : s.slot = .reserved ∨ s.slot = .admitted) :
    (step s .recover).slot = .over := by
  have all : (everyState fun s => decide (s.work = false → s.slot = .reserved ∨ s.slot = .admitted →
      (step s .recover).slot = .over)) = true := by decide +kernel
  exact of_decide_eq_true (of_everyState all s) left held

/-- The recovery takes no admitted move from the holder of its work. -/
theorem a_named_move_is_left_to_its_work (s : State) (named : s.work = true) (held : s.slot = .admitted) :
    step s .recover = s := by
  have all : (everyState fun s => decide (s.work = true → s.slot = .admitted → step s .recover = s)) = true := by
    decide +kernel
  exact of_decide_eq_true (of_everyState all s) named held

/-- **The recovery gives the source back.** After every run, one pass leaves no reservation toward a closed pool, and no act
after it reserves again for this order. -/
theorem a_recovered_reservation_never_returns {steps : List Act} (held : (run start steps).slot = .reserved)
    (closed : (run start steps).closed = true) (later : List Act) :
    (run (step (run start steps) .recover) later).slot = .over := by
  have one : (everyState fun s => decide (s.slot = .reserved → s.closed = true → s.sent = false →
      (step s .recover).slot = .over ∧ (step s .recover).sent = false)) = true := by decide +kernel
  have kept : (everyState fun s => acts.all fun act => decide (s.slot = .over → s.sent = false →
      (step s act).slot = .over ∧ (step s act).sent = false)) = true := by decide +kernel
  have settled : (everyState fun s => decide (sound s = true → s.slot = .reserved → s.sent = false)) = true := by
    decide +kernel
  have quiet := of_decide_eq_true (of_everyState settled (run start steps)) (run_sound start_sound steps) held
  have began := of_decide_eq_true (of_everyState one (run start steps)) held closed quiet
  generalize step (run start steps) .recover = s at began ⊢
  induction later generalizing s with
  | nil => exact began.1
  | cons act rest ih =>
    exact ih _ (of_decide_eq_true (List.all_eq_true.mp (of_everyState kept s) act (by cases act <;> simp [acts]))
      began.1 began.2)

/-- The run that strands a reservation, and what one pass of the recovery makes of it. -/
def stranding : List Act := [.reach, .send, .close, .drop, .land, .stop]

theorem a_late_reservation_is_stranded :
    run start stranding = ⟨.reserved, true, false, false, false⟩ ∧
      (run start (stranding ++ [.recover])).slot = .over := by decide +kernel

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
      of_decide_eq_true (List.all_eq_true.mp (of_everyState kept _) act (by cases act <;> simp [acts]))
        (fun is => alone (by simp [is])) rfl
    show (run (step _ act) rest).slot = .reserved
    rw [same]
    exact ih fun among => alone (by simp [among])

/-- **Control.** Work that is dropped before the route reached the generation of its order (`MoveClaim.claimAtOnce`). -/
def stepTooEarly (s : State) : Act → State
  | .drop => if s.slot = .ahead then { s with work := false } else step s .drop
  | act => step s act

/-- The earlier holder then still takes the route, the destination admits, and no work names the move. -/
theorem work_dropped_too_early_strands_an_admitted_move :
    [Act.drop, .reach, .send, .land, .admit, .stop].foldl stepTooEarly start = ⟨.admitted, false, false, false, false⟩ ∧
      ([Act.drop, .reach, .send, .land, .admit, .stop, .recover].foldl stepTooEarly start).slot = .over := by
  decide +kernel

#print axioms a_reservation_without_work_waits_for_a_closed_pool
#print axioms an_admitted_move_keeps_its_work
#print axioms one_pass_ends_a_left_move
#print axioms a_named_move_is_left_to_its_work
#print axioms a_recovered_reservation_never_returns
#print axioms a_late_reservation_is_stranded
#print axioms work_dropped_too_early_strands_an_admitted_move
#print axioms a_stranded_reservation_waits_for_the_recovery

end RTDB.System.Multi.BalanceReservation
