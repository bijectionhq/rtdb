/-! When an order to move a database may hear that it has lost.

An order names the pool and the generation of the route that it leaves. Its refusal is recorded, and the work that carries it
is dropped. So it may hear `lost` only where no later state of the route lets any attempt of it in.

Production correspondence:
- `claim` and `usedUp`: `cell-registers/src/records/move_claim.rs` (link area `move_claim`), which `reserve_route_move` follows.
- `Next`: the effects of the route writes (`RouteIntent::effect`), by reading and by shell rule `route-journal`. `finish` stands
  for a publication and its release, a cancellation and an abort: each gives its pool the next generation. While a published
  move waits for its source to be marked, the slot still holds it from the old generation.
- A route without a slot is `absent`. An order names a generation that a route had, and only the end of the database vacates a
  route that had one, so nothing leaves `absent` here. -/

set_option autoImplicit false

namespace RTDB.System.Multi.MoveClaim

/-- The route, seen by an order that leaves one pool. `here`: the generation is of that pool. `own`: the move that holds the
route is this order's. -/
inductive Place where
  | absent
  | unborn
  | routed (generation : Nat) (here : Bool)
  | leaving (generation : Nat) (here own : Bool)
  | replaced
  deriving DecidableEq

inductive Claim where
  | take | goOn | lost | wait
  deriving DecidableEq

/-- The generation `named` is used up, or another move is using it up. -/
def usedUp : Place → Nat → Bool
  | .absent, _ => true
  | .replaced, _ => true
  | .unborn, _ => false
  | .routed generation here, named => decide (named < generation) || (decide (generation = named) && !here)
  | .leaving generation here own, named => decide (named < generation) || (decide (generation = named) && !(here && own))

/-- What an order hears. `opens`: it may still reserve the route. -/
def claim : Place → Nat → Bool → Claim
  | .absent, _, _ => .lost
  | .replaced, _, _ => .lost
  | .unborn, _, _ => .wait
  | .routed generation here, named, opens =>
    if generation < named then .wait
    else if named < generation ∨ here = false then .lost
    else if opens = true then .take
    else .wait
  | .leaving generation here own, named, _ =>
    if generation < named then .wait
    else if named < generation ∨ here = false ∨ own = false then .lost
    else .goOn

/-- One change of the route. The next generation is of any pool: the source again, or the destination. -/
inductive Next : Place → Place → Prop where
  | publish (generation : Nat) (here : Bool) : Next .unborn (.routed generation here)
  | giveUp : Next .unborn .absent
  | reserve (generation : Nat) (here own : Bool) : Next (.routed generation here) (.leaving generation here own)
  | finish (generation : Nat) (here own there : Bool) :
      Next (.leaving generation here own) (.routed (generation + 1) there)
  | vacate (generation : Nat) (here : Bool) : Next (.routed generation here) .absent
  | replace (generation : Nat) (here : Bool) : Next (.routed generation here) .replaced
  | release : Next .replaced .absent

inductive Later : Place → Place → Prop where
  | same (place : Place) : Later place place
  | after {first second last : Place} : Next first second → Later second last → Later first last

/-- An order hears `lost` exactly where its generation is used up. -/
theorem lost_iff (place : Place) (named : Nat) (opens : Bool) :
    claim place named opens = .lost ↔ usedUp place named = true := by
  cases place with
  | absent => simp [claim, usedUp]
  | unborn => simp [claim, usedUp]
  | replaced => simp [claim, usedUp]
  | routed generation here =>
    rcases Nat.lt_trichotomy generation named with less | same | more
    · have apart : ¬ named < generation := by omega
      have other : generation ≠ named := by omega
      simp [claim, usedUp, less, apart, other]
    · subst same
      cases here <;> cases opens <;> simp [claim, usedUp]
    · have apart : ¬ generation < named := by omega
      simp [claim, usedUp, more, apart]
  | leaving generation here own =>
    rcases Nat.lt_trichotomy generation named with less | same | more
    · have apart : ¬ named < generation := by omega
      have other : generation ≠ named := by omega
      simp [claim, usedUp, less, apart, other]
    · subst same
      cases here <;> cases own <;> simp [claim, usedUp]
    · have apart : ¬ generation < named := by omega
      simp [claim, usedUp, more, apart]

/-- **Every end of a move uses up its generation**, whichever pool the database is in afterwards. -/
theorem each_end_uses_the_generation_up {generation : Nat} {here own : Bool} {place : Place}
    (ends : Next (.leaving generation here own) place) : usedUp place generation = true := by
  cases ends
  simp [usedUp]

theorem used_up_stays {first second : Place} (step : Next first second) {named : Nat}
    (used : usedUp first named = true) : usedUp second named = true := by
  cases step with
  | publish => simp [usedUp] at used
  | giveUp => rfl
  | reserve generation here own =>
    simp only [usedUp, Bool.or_eq_true, Bool.and_eq_true, decide_eq_true_eq] at used ⊢
    rcases used with past | ⟨same, away⟩
    · exact Or.inl past
    · exact Or.inr ⟨same, by cases here <;> simp_all⟩
  | finish generation here own there =>
    simp only [usedUp, Bool.or_eq_true, Bool.and_eq_true, decide_eq_true_eq] at used ⊢
    rcases used with past | ⟨same, _⟩
    · exact Or.inl (by omega)
    · exact Or.inl (by omega)
  | vacate => rfl
  | replace => rfl
  | release => rfl

/-- **A lost order is never selected.** Whatever happens to the route afterwards, every attempt of the order hears `lost`
again. So the refusal that is recorded for it stays true. -/
theorem a_lost_order_is_never_selected {place later : Place} {named : Nat} {opens : Bool}
    (lost : claim place named opens = .lost) (passed : Later place later) (again : Bool) :
    claim later named again = .lost := by
  rw [lost_iff] at lost ⊢
  induction passed with
  | same => exact lost
  | after step _ ih => exact ih (used_up_stays step lost)

/-- The case that hears `wait`: an earlier move of the database can still give the order's pool the generation that the order
names. -/
theorem a_waiting_order_can_be_selected (generation : Nat) (here own : Bool) :
    claim (.leaving generation here own) (generation + 1) true = .wait ∧
      ∃ later, Later (.leaving generation here own) later ∧ claim later (generation + 1) true = .take := by
  refine ⟨by simp [claim], .routed (generation + 1) true,
    .after (.finish generation here own true) (.same _), by simp [claim]⟩

/-- **Control.** The rule that `reserve_route_move` had: every order that does not find its own state has lost. -/
def claimAtOnce : Place → Nat → Bool → Claim
  | .routed generation true, named, true => if generation = named then .take else .lost
  | .leaving generation true true, named, _ => if generation = named then .goOn else .lost
  | _, _, _ => .lost

/-- An order planned over a published move that is not released yet hears that it lost, and is selected after the release. -/
theorem an_order_told_too_early_is_selected_later :
    claimAtOnce (.leaving 1 false false) 2 true = .lost ∧ Next (.leaving 1 false false) (.routed 2 true) ∧
      claimAtOnce (.routed 2 true) 2 true = .take :=
  ⟨by decide, .finish 1 false false true, by decide⟩

/-! ## A fresh move and the recovery scan

The recovery ends a balance move that the class work does not name. It reads the route first and the class record after it,
on any control process. So it must never meet a move whose work is only being written.

Production correspondence (shell rules `route-journal`, by reading):
- `write`: `balance_class` puts the order into the class record by a compare-and-set, and goes on only if that was applied.
- `reserve`: `execute_balance_move`, by a process that read the order in the class record, now or before.
- `drop`: the class record gets another work or none. An order is drawn once, so no later work names it.
- `see`, `read`: `recover_moves_page`, and then `end_left_balance` with `left_step`. -/

inductive Work where
  | planned | named | dropped
  deriving DecidableEq

structure Scan where
  work : Work
  /-- The route holds the move of the order. -/
  held : Bool
  /-- A scan found the move and has not read the class record yet. -/
  seen : Bool
  /-- A scan ends the move. -/
  ending : Bool
  deriving DecidableEq

inductive ScanAct where
  | write | reserve | drop | leave | see | read
  deriving DecidableEq

/-- `first`: the work is written before its move is reserved. -/
def scanStep (first : Bool) (s : Scan) : ScanAct → Scan
  | .write => if s.work = .planned then { s with work := .named } else s
  | .reserve => if first = true ∧ s.work = .planned then s else { s with held := true }
  | .drop => if s.work = .named then { s with work := .dropped } else s
  | .leave => { s with held := false }
  | .see => if s.held = true then { s with seen := true } else s
  | .read => if s.seen = true then { s with seen := false, ending := s.ending || decide (s.work ≠ .named) } else s

def fresh : Scan := ⟨.planned, false, false, false⟩

def scanRun (first : Bool) (acts : List ScanAct) : Scan := acts.foldl (scanStep first) fresh

def kept (s : Scan) : Prop :=
  (s.held = true → s.work ≠ .planned) ∧ (s.seen = true → s.work ≠ .planned) ∧ (s.ending = true → s.work = .dropped)

/-- **The recovery ends no living move.** However the writes of the class and the reads of a scan on another process
interleave, a move that is ended had its work and lost it. -/
theorem a_move_that_is_ended_lost_its_work (acts : List ScanAct) (ended : (scanRun true acts).ending = true) :
    (scanRun true acts).work = .dropped := by
  have all : kept (scanRun true acts) := by
    refine List.foldlRecOn (motive := kept) acts (scanStep true) (by simp [kept, fresh]) ?_
    rintro ⟨work, held, seen, ending⟩ before act _
    cases act <;> cases work <;> cases held <;> cases seen <;> cases ending <;> simp_all [kept, scanStep]
  exact all.2.2 ended

/-- **Control.** A move that is reserved before its work is written is ended while the class carries it on. -/
theorem a_move_reserved_before_its_work_is_ended_alive :
    (scanRun false [.reserve, .see, .read, .write]).ending = true ∧
      (scanRun false [.reserve, .see, .read, .write]).work = .named := by decide

#print axioms lost_iff
#print axioms each_end_uses_the_generation_up
#print axioms a_lost_order_is_never_selected
#print axioms a_waiting_order_can_be_selected
#print axioms an_order_told_too_early_is_selected_later
#print axioms a_move_that_is_ended_lost_its_work
#print axioms a_move_reserved_before_its_work_is_ended_alive

end RTDB.System.Multi.MoveClaim
