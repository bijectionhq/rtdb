import RTDB.System.Multi.Succession

/-! One pool move between its two records: the route slot and the keeper head.

The route admits a move, publishes it and drops it. The head is fenced at the source, adopted by the destination and freed.
Any number of control processes and clients send the steps, in any order, and each may stop between two writes. So a run
here is any list of `Act`, and a crash is a list that ends early.

Production correspondence (shell rules `route-journal`, by reading except for the two linked decisions):
- `check` and `fence`: `Seats::prepare_pool_move` (Verus area `leave_run`). The head is read, then the route is checked, then the
  fence is compared at the version read. `pending` says that a fence checked on the current version is still on its way. Every
  write of the head moves its version, so it clears `pending`: a fence checked before it can no longer land.
- `adopt`: `DatabaseLog::adopt_move_at`, which the register judges with `ownership::adopts` (Verus area `seat_ownership`). The
  destination also checks the route, which no law here needs.
- `record`: the desk stores `PoolMoved`, or the balancer its `Publish` work, after the destination answered. It answers only
  once it armed what the head owes, so a published move needs no arming.
- `publish`, `mark`, `release`: `settle_route` with `publish_route_move`, `MarkMoved` and `release_route_move`.
- `refuse`, `abort`: `LifecycleActs::refuse_move`, which decides by `moveRefusal` (link area `seat_ownership`), and
  `abort_admitted_move`. A refusal over a fenced head is one write of `PoolHeads::refuse_move`: it takes the fence off, marks
  the move on the head and replaces the version that an adoption would replace. Over an adopted head it fails.
- `quarantine`: `judge_incident` takes the fence off a source and leaves an adopted head to its move.
- `finish`: an End by a drop, a seal or a declared loss. No End replaces a head that selects a move.
- `write`: any other write of the head. `later`: a later move, whose own refusal replaces the mark of this one.

The fields speak of this move alone. After `later` the database can be in a third pool. -/

set_option autoImplicit false

namespace RTDB.System.Multi.MoveStates

open RTDB.System.Multi.Succession (MoveStep moveRefusal)

/-- What the head selects of this move. -/
inductive Selected where
  | free | fenced | adopted
  deriving DecidableEq

/-- The route slot. It names the source while the move is `admitted` and once it is `returned`, and the destination
otherwise. -/
inductive Route where
  | admitted | published | returned | completed
  deriving DecidableEq

inductive Condition where
  | clear | quarantined | ended
  deriving DecidableEq

structure State where
  head : Selected
  route : Route
  standing : Condition
  /-- The head names this move as refused (`Standing::retired_move`). -/
  retired : Bool
  /-- A checked fence can still land. -/
  pending : Bool
  /-- The destination took the head. -/
  moved : Bool
  /-- The source answered that the move is refused. -/
  refused : Bool
  /-- The adoption is recorded, or the recovery of a balance move without class work (`end_left_balance`) took the answer of
  the adoption in its place. That recovery stores nothing: until the route is published the adopted head is the record. -/
  landed : Bool
  /-- The source answered that its copies are gone and that the head is free. -/
  marked : Bool
  deriving DecidableEq

inductive Act where
  | check | fence | adopt | record | publish | mark | release | refuse | abort
  | quarantine | clear | finish | write | later
  deriving DecidableEq

/-- The step of this move that the head selects, as `MoveFence::open` reads it. -/
def Selected.moveStep : Selected → Option MoveStep
  | .free => none
  | .fenced => some .fenced
  | .adopted => some .adopted

def step (s : State) : Act → State
  | .check =>
    if s.head = .free ∧ s.standing = .clear ∧ s.retired = false ∧ s.route = .admitted then { s with pending := true } else s
  | .fence => if s.pending = true then { s with head := .fenced, pending := false } else s
  | .adopt => if s.head = .fenced then { s with head := .adopted, moved := true, pending := false } else s
  | .record => if s.head = .adopted then { s with landed := true } else s
  | .publish => if s.landed = true ∧ s.route = .admitted then { s with route := .published } else s
  | .mark =>
    if s.route = .published ∧ s.head ≠ .fenced then { s with head := .free, pending := false, marked := true } else s
  | .release => if s.marked = true ∧ s.route = .published then { s with route := .completed } else s
  | .refuse =>
    if s.route = .admitted then
      match moveRefusal (decide (s.standing = .ended)) s.retired (decide (s.standing = .quarantined)) s.head.moveStep with
      | .refused => { s with refused := true }
      | .retire => { s with head := .free, retired := true, pending := false, refused := true }
      | .stands => s
    else s
  | .abort => if s.refused = true ∧ s.route = .admitted then { s with route := .returned } else s
  | .quarantine =>
    if s.standing = .ended then s
    else { s with standing := .quarantined, head := if s.head = .fenced then .free else s.head, pending := false }
  | .clear => if s.standing = .quarantined then { s with standing := .clear, pending := false } else s
  | .finish => if s.head = .free then { s with standing := .ended, pending := false } else s
  | .write => { s with pending := false }
  | .later =>
    if s.route = .returned ∨ s.route = .completed then { s with retired := false, pending := false } else s

/-- The state right after the route admitted the move. -/
def start : State := ⟨.free, .admitted, .clear, false, false, false, false, false, false⟩

def run (s : State) (acts : List Act) : State := acts.foldl step s

/-! ## What every step keeps -/

def sound (s : State) : Bool := decide (
  (s.head ≠ .free → s.route = .admitted ∨ s.route = .published) ∧
  (s.head = .fenced → s.route = .admitted ∧ s.moved = false ∧ s.refused = false) ∧
  (s.head = .adopted → s.moved = true ∧ s.refused = false) ∧
  (s.moved = true ∧ s.route = .admitted → s.head = .adopted) ∧
  (s.pending = true → s.head = .free ∧ s.standing = .clear ∧ s.retired = false ∧ s.route = .admitted ∧
    s.moved = false ∧ s.refused = false) ∧
  (s.refused = true → s.moved = false ∧ s.head = .free ∧
    (s.route = .returned ∨ (s.route = .admitted ∧ (s.standing = .ended ∨ s.retired = true)))) ∧
  (s.landed = true → s.moved = true) ∧
  (s.marked = true → s.landed = true ∧ s.head = .free ∧ (s.route = .published ∨ s.route = .completed)) ∧
  (s.route = .published → s.landed = true) ∧
  (s.route = .returned → s.refused = true) ∧
  (s.route = .completed → s.marked = true) ∧
  (s.standing = .ended → s.head = .free))

def everyState (p : State → Bool) : Bool :=
  [Selected.free, .fenced, .adopted].all fun head =>
  [Route.admitted, .published, .returned, .completed].all fun route =>
  [Condition.clear, .quarantined, .ended].all fun standing =>
  [false, true].all fun retired => [false, true].all fun pending => [false, true].all fun moved =>
  [false, true].all fun refused => [false, true].all fun landed => [false, true].all fun marked =>
    p ⟨head, route, standing, retired, pending, moved, refused, landed, marked⟩

theorem of_everyState {p : State → Bool} (all : everyState p = true) (s : State) : p s = true := by
  obtain ⟨head, route, standing, retired, pending, moved, refused, landed, marked⟩ := s
  simp only [everyState, List.all_eq_true] at all
  exact all head (by cases head <;> simp) route (by cases route <;> simp) standing (by cases standing <;> simp)
    retired (by cases retired <;> simp) pending (by cases pending <;> simp) moved (by cases moved <;> simp)
    refused (by cases refused <;> simp) landed (by cases landed <;> simp) marked (by cases marked <;> simp)

def acts : List Act :=
  [.check, .fence, .adopt, .record, .publish, .mark, .release, .refuse, .abort, .quarantine, .clear, .finish, .write, .later]

theorem step_sound {s : State} (kept : sound s = true) (act : Act) : sound (step s act) = true := by
  have all : (everyState fun s => acts.all fun act => decide (sound s = true → sound (step s act) = true)) = true := by
    decide +kernel
  exact of_decide_eq_true (List.all_eq_true.mp (of_everyState all s) act (by cases act <;> simp [acts])) kept

theorem run_sound {s : State} (kept : sound s = true) (steps : List Act) : sound (run s steps) = true :=
  List.foldlRecOn (motive := fun s => sound s = true) steps step kept fun _ held act _ => step_sound held act

theorem start_sound : sound start = true := by decide +kernel

/-! ## The states that a run reaches -/

def place (steps : List Act) : Selected × Route := ((run start steps).head, (run start steps).route)

def places : List (Selected × Route) :=
  [(.free, .admitted), (.fenced, .admitted), (.adopted, .admitted), (.adopted, .published), (.free, .published),
    (.free, .completed), (.free, .returned)]

/-- **The reachable states.** However the steps interleave and wherever a process stops, the head and the route stand in one
of seven pairs. -/
theorem every_run_ends_in_one_of_seven_places (steps : List Act) : place steps ∈ places := by
  have all : (everyState fun s => decide (sound s = true → (s.head, s.route) ∈ places)) = true := by decide +kernel
  exact of_decide_eq_true (of_everyState all (run start steps)) (run_sound start_sound steps)

/-- Each of the seven has a run. -/
theorem each_place_is_reached :
    [place [], place [.check, .fence], place [.check, .fence, .adopt],
      place [.check, .fence, .adopt, .record, .publish], place [.check, .fence, .adopt, .record, .publish, .mark],
      place [.check, .fence, .adopt, .record, .publish, .mark, .release], place [.finish, .refuse, .abort]] = places := by
  decide +kernel

/-- **A released move holds no head.** So no head is ever left on a move that the route dropped, and no act repairs one. -/
theorem a_released_move_holds_no_head {steps : List Act}
    (over : (run start steps).route = .returned ∨ (run start steps).route = .completed) :
    (run start steps).head = .free := by
  have all : (everyState fun s =>
      decide (sound s = true → s.route = .returned ∨ s.route = .completed → s.head = .free)) = true := by decide +kernel
  exact of_decide_eq_true (of_everyState all (run start steps)) (run_sound start_sound steps) over

/-- **The route follows the head.** A move that is over left the head in the one pool that the route names. -/
theorem the_route_names_the_pool_that_took_the_head (steps : List Act) :
    ((run start steps).route = .returned → (run start steps).moved = false) ∧
      ((run start steps).route = .completed → (run start steps).moved = true) ∧
      ((run start steps).route = .published → (run start steps).moved = true) := by
  have all : (everyState fun s => decide (sound s = true →
      (s.route = .returned → s.moved = false) ∧ (s.route = .completed → s.moved = true) ∧
        (s.route = .published → s.moved = true))) = true := by decide +kernel
  exact of_decide_eq_true (of_everyState all (run start steps)) (run_sound start_sound steps)

/-- A refusal is final: a refused move never takes the head, before or after its route is dropped. -/
theorem a_refused_move_never_moves {steps : List Act} (refused : (run start steps).refused = true) :
    (run start steps).moved = false ∧ (run start steps).head = .free := by
  have all : (everyState fun s =>
      decide (sound s = true → s.refused = true → s.moved = false ∧ s.head = .free)) = true := by decide +kernel
  exact of_decide_eq_true (of_everyState all (run start steps)) (run_sound start_sound steps) refused

/-! ## A stopped move -/

/-- The steps of one retry, by the client or by `resume_recorded_move`: the move, its last steps and, where it failed, its
refusal. A step that another process took already changes nothing. -/
def retry : List Act := [.check, .fence, .adopt, .record, .publish, .mark, .release, .refuse, .abort]

/-- **Convergence.** Wherever the processes stopped, one retry that is not interrupted ends the move. It holds after every
interleaving, so another process may have taken any of the steps. -/
theorem one_retry_ends_a_stopped_move (steps : List Act) :
    (run (run start steps) retry).head = .free ∧
      ((run (run start steps) retry).route = .returned ∨ (run (run start steps) retry).route = .completed) := by
  have all : (everyState fun s => decide (sound s = true → (run s retry).head = .free ∧
      ((run s retry).route = .returned ∨ (run s retry).route = .completed))) = true := by decide +kernel
  exact of_decide_eq_true (of_everyState all (run start steps)) (run_sound start_sound steps)

/-- What reaches the database when nobody retries its move. -/
def outside : List Act := [.write, .quarantine, .clear, .finish]

/-- **Control (B).** Nothing but a retry ends an adopted move. Without the recovery page a client that never comes back
leaves the head closed for good. -/
theorem an_adopted_move_waits_for_a_retry {s : State} (held : s.head = .adopted) (steps : List Act)
    (alone : ∀ act ∈ steps, act ∈ outside) : (run s steps).head = .adopted ∧ (run s steps).route = s.route := by
  have all : (everyState fun s => outside.all fun act => decide (s.head = .adopted →
      (step s act).head = .adopted ∧ (step s act).route = s.route)) = true := by decide +kernel
  induction steps generalizing s with
  | nil => exact ⟨held, rfl⟩
  | cons act rest ih =>
    have one := of_decide_eq_true (List.all_eq_true.mp (of_everyState all s) act (alone act (by simp))) held
    have more := ih one.1 fun hlater among => alone hlater (by simp [among])
    exact ⟨more.1, more.2.trans one.2⟩

/-! ## The way back from a fence

A fenced head serves nobody. Three things make the way back safe. The adoption and the refusal replace the same version of the
head, so only one of them lands. The write that takes the fence off also marks the move, so no late fence takes the head
again. The route goes back only after that write (`abort` needs `refused`). -/

/-- **A fenced head can always be taken back.** One refusal frees the head in its source with the standing that it had, no
later check, fence or adoption of the move does anything, and the route can go back. -/
theorem a_fenced_head_is_taken_back {s : State} (kept : sound s = true) (fenced : s.head = .fenced) :
    (step s .refuse).head = .free ∧ (step s .refuse).moved = false ∧ (step s .refuse).standing = s.standing ∧
      (step s .refuse).refused = true ∧ step (step s .refuse) .check = step s .refuse ∧
      step (step s .refuse) .fence = step s .refuse ∧ step (step s .refuse) .adopt = step s .refuse ∧
      (step (step s .refuse) .abort).route = .returned := by
  have all : (everyState fun s => decide (sound s = true → s.head = .fenced →
      (step s .refuse).head = .free ∧ (step s .refuse).moved = false ∧ (step s .refuse).standing = s.standing ∧
        (step s .refuse).refused = true ∧ step (step s .refuse) .check = step s .refuse ∧
        step (step s .refuse) .fence = step s .refuse ∧ step (step s .refuse) .adopt = step s .refuse ∧
        (step (step s .refuse) .abort).route = .returned)) = true := by decide +kernel
  exact of_decide_eq_true (of_everyState all s) kept fenced

/-- **An adopted head is never taken back.** A refusal that comes after the adoption changes nothing. -/
theorem a_refusal_after_the_adoption_changes_nothing (s : State) (adopted : s.head = .adopted) : step s .refuse = s := by
  by_cases admitted : s.route = .admitted <;> simp [step, admitted, adopted, Selected.moveStep, moveRefusal]

/-- **Control.** A way back that takes the fence off and leaves no mark. -/
def stepUnmarkedBack (s : State) : Act → State
  | .refuse => if s.head = .fenced ∧ s.route = .admitted then { s with head := .free, refused := true } else step s .refuse
  | act => step s act

/-- Another desk fences the head again before the first one drops the route. Then the head stays fenced for a move that the
route does not know. -/
theorem an_unmarked_way_back_strands_the_head :
    ([Act.check, .fence, .refuse, .check, .fence, .abort].foldl stepUnmarkedBack start).head = .fenced ∧
      ([Act.check, .fence, .refuse, .check, .fence, .abort].foldl stepUnmarkedBack start).route = .returned ∧
      place [.check, .fence, .refuse, .check, .fence, .abort] = (.free, .returned) := by
  decide +kernel

/-- **Control.** A way back that also takes an adopted head. -/
def stepBackFromAdopted (s : State) : Act → State
  | .refuse => if s.head = .adopted then { s with head := .free, retired := true, refused := true } else step s .refuse
  | act => step s act

/-- The route goes back to the source, and the head is in the destination. -/
theorem a_way_back_from_an_adopted_head_splits_the_move :
    ([Act.check, .fence, .adopt, .refuse, .abort].foldl stepBackFromAdopted start).moved = true ∧
      ([Act.check, .fence, .adopt, .refuse, .abort].foldl stepBackFromAdopted start).route = .returned := by
  decide +kernel

/-! ## The refusal that a clearance undid -/

/-- **Control (A).** A refusal that rests on the quarantine alone and leaves no mark on the head. -/
def stepUnmarked (s : State) : Act → State
  | .refuse =>
    if s.head = .free ∧ s.route = .admitted ∧ s.standing ≠ .clear then { s with refused := true } else s
  | act => step s act

/-- The operator clears the quarantine, another desk sends the same move, and the first desk drops the route. The head then
selects a move that the route does not know, at the source or in the destination. With the mark the same steps leave the
head free. -/
theorem an_unmarked_refusal_strands_the_head :
    ([Act.quarantine, .refuse, .clear, .check, .fence, .abort].foldl stepUnmarked start).head = .fenced ∧
      ([Act.quarantine, .refuse, .clear, .check, .fence, .abort].foldl stepUnmarked start).route = .returned ∧
      ([Act.quarantine, .refuse, .clear, .check, .fence, .adopt, .abort].foldl stepUnmarked start).head = .adopted ∧
      ([Act.quarantine, .refuse, .clear, .check, .fence, .adopt, .abort].foldl stepUnmarked start).route = .returned ∧
      place [.quarantine, .refuse, .clear, .check, .fence, .adopt, .abort] = (.free, .returned) := by
  decide +kernel

#print axioms every_run_ends_in_one_of_seven_places
#print axioms each_place_is_reached
#print axioms a_released_move_holds_no_head
#print axioms the_route_names_the_pool_that_took_the_head
#print axioms a_refused_move_never_moves
#print axioms one_retry_ends_a_stopped_move
#print axioms an_adopted_move_waits_for_a_retry
#print axioms an_unmarked_refusal_strands_the_head
#print axioms a_fenced_head_is_taken_back
#print axioms a_refusal_after_the_adoption_changes_nothing
#print axioms an_unmarked_way_back_strands_the_head
#print axioms a_way_back_from_an_adopted_head_splits_the_move

end RTDB.System.Multi.MoveStates
