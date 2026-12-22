/-! A pool retires while a fork is prepared in it, or while the attach of such a fork is claimed.

Two processes meet without a common compare-and-set: the one that takes the pool into use writes a register of the pool, and
the retirement writes the pool's journal. Each writes its own record first and reads the other's after it, so one of the two
always finds the other.

Production correspondence (shell rule `route-journal`, by reading):
- `write` and `check`: `Seats::prepare_fork` arms the fork's timer and then asks `require_open_route_pool`, and
  `ControlRecords::name_attach` asks the same after its claim stands. `settle`: the timer of a refused preparation fires, or
  the claim is withdrawn. `finish`: the work ends, and its record goes last.
- `drain`, `scan`, `close`: `ControlRecords::retire_route_pool_at` lets a scan (`pool_still_needed`) close the pool only if
  the drain register stood before it. A scan that finds a record leaves the pool draining.
- The registers are linearizable, which the storage contract states. -/

set_option autoImplicit false

namespace RTDB.System.Multi.PoolRetirement

inductive Work where
  | idle | cleared | written | admitted | refused | over
  deriving DecidableEq

inductive Pool where
  | open_ | scanned | draining | vacant | closed
  deriving DecidableEq

structure State where
  work : Work
  /-- The timer or the claim stands. -/
  record : Bool
  pool : Pool
  deriving DecidableEq

/-- `checkFirst`, `writeLate`, `scanFirst` and `closeLate` are the wrong orders, for the controls. -/
inductive Act where
  | write | check | settle | finish | drain | scan | close
  | checkFirst | writeLate | scanFirst | closeLate
  deriving DecidableEq

/-- The drain register stands. -/
def drains (s : State) : Bool := decide (s.pool = .draining ∨ s.pool = .vacant ∨ s.pool = .closed)

def step (s : State) : Act → State
  | .write => if s.work = .idle then { s with work := .written, record := true } else s
  | .check => if s.work = .written then { s with work := if drains s then .refused else .admitted } else s
  | .settle => if s.work = .refused then { s with record := false } else s
  | .finish => if s.work = .admitted then { s with work := .over, record := false } else s
  | .drain => if s.pool = .open_ then { s with pool := .draining } else s
  | .scan => if s.pool = .draining ∧ s.record = false then { s with pool := .vacant } else s
  | .close => if s.pool = .vacant then { s with pool := .closed } else s
  | .checkFirst => if s.work = .idle ∧ drains s = false then { s with work := .cleared } else s
  | .writeLate => if s.work = .cleared then { s with work := .admitted, record := true } else s
  | .scanFirst => if s.pool = .open_ ∧ s.record = false then { s with pool := .scanned } else s
  | .closeLate => if s.pool = .scanned then { s with pool := .closed } else s

def start : State := ⟨.idle, false, .open_⟩

def run (s : State) (acts : List Act) : State := acts.foldl step s

/-- What production does. -/
def production : List Act := [.write, .check, .settle, .finish, .drain, .scan, .close]

def sound (s : State) : Bool := decide (
  (s.work = .written ∨ s.work = .admitted → s.record = true) ∧
  (s.pool = .vacant ∨ s.pool = .closed → s.work ≠ .admitted) ∧
  s.work ≠ .cleared ∧ s.pool ≠ .scanned)

def everyState (p : State → Bool) : Bool :=
  [Work.idle, .cleared, .written, .admitted, .refused, .over].all fun work => [false, true].all fun record =>
  [Pool.open_, .scanned, .draining, .vacant, .closed].all fun pool => p ⟨work, record, pool⟩

theorem of_everyState {p : State → Bool} (all : everyState p = true) (s : State) : p s = true := by
  obtain ⟨work, record, pool⟩ := s
  simp only [everyState, List.all_eq_true] at all
  exact all work (by cases work <;> simp) record (by cases record <;> simp) pool (by cases pool <;> simp)

theorem step_sound {s : State} (kept : sound s = true) {act : Act} (made : act ∈ production) :
    sound (step s act) = true := by
  have all : (everyState fun s => production.all fun act => decide (sound s = true → sound (step s act) = true)) = true := by
    decide +kernel
  exact of_decide_eq_true (List.all_eq_true.mp (of_everyState all s) act made) kept

theorem run_sound {s : State} (kept : sound s = true) (acts : List Act) (made : ∀ act ∈ acts, act ∈ production) :
    sound (run s acts) = true := by
  induction acts generalizing s with
  | nil => exact kept
  | cons act rest ih =>
    exact ih (step_sound kept (made act (by simp))) fun later among => made later (by simp [among])

theorem start_sound : sound start = true := by decide +kernel

/-- **No pool retires over work that it was asked to do.** In every order of the two processes, a pool whose scan let it
close has no fork that is being prepared or attached in it. -/
theorem a_retired_pool_has_no_admitted_work (acts : List Act) (made : ∀ act ∈ acts, act ∈ production)
    (retired : (run start acts).pool = .vacant ∨ (run start acts).pool = .closed) : (run start acts).work ≠ .admitted :=
  (of_decide_eq_true (run_sound start_sound acts made)).2.1 retired

/-- **Control.** The pool is asked before the record stands. It is still open then, and the scan finds nothing. -/
theorem a_check_before_the_record_is_overtaken :
    run start [.checkFirst, .drain, .scan, .close, .writeLate] = ⟨.admitted, true, .closed⟩ := by decide +kernel

/-- **Control.** The retirement scans before the pool drains. The work begins after the scan and finds an open pool. -/
theorem a_scan_before_the_drain_is_overtaken :
    run start [.scanFirst, .write, .check, .closeLate] = ⟨.admitted, true, .closed⟩ := by decide +kernel

#print axioms a_retired_pool_has_no_admitted_work
#print axioms a_check_before_the_record_is_overtaken
#print axioms a_scan_before_the_drain_is_overtaken

end RTDB.System.Multi.PoolRetirement
