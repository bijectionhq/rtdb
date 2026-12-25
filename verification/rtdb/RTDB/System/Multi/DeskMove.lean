import RTDB.System.Multi.MoveClaim
import RTDB.System.Multi.MoveStates

/-! The order of a pool move at the desk, over the states of `MoveStates`.

`cell/src/lifecycle/desk/move_order.rs` decides what the desk and the balancer ask next. `carryNext`, `routeFirst` and
`routeNext` are those decisions (link area `move_order`), and Verus area `move_order` holds the two production plans to them.
Here a desk is one process among any number: between its request and the answer, and after it, every act of `MoveStates` can
happen. `tells` says what an answer of a node or of the route register means, by reading: that is the trusted part.

A desk whose order the route never selected (`MoveReservation::Lost`) records a refusal too. That order has no state here. Its
abort finds the route under another order and writes nothing, and it is never selected later
(`MoveClaim.a_lost_order_is_never_selected`). -/

set_option autoImplicit false

namespace RTDB.System.Multi.DeskMove

open RTDB.System.Multi.MoveStates

/-! ## The production decisions -/

inductive Judge where
  | never | excluded | always
  deriving DecidableEq

inductive Carry where
  | fencing | adopting | refusing
  deriving DecidableEq

inductive Heard where
  | done | over | excluded | failed | odd
  deriving DecidableEq

inductive CarryNext where
  | adopt | refuse | moved | refused | stop
  deriving DecidableEq

inductive Leg where
  | publishing | marking | asking | releasing | aborting
  deriving DecidableEq

inductive RouteNext where
  | mark | ask | release | over | stop
  deriving DecidableEq

inductive Settled where
  | moved | refused | other
  deriving DecidableEq

def carryNext (waits : Carry) (heard : Heard) (judge : Judge) : CarryNext :=
  match waits, heard, judge with
  | .fencing, .done, _ => .adopt
  | .adopting, .done, _ => .moved
  | .refusing, .done, _ => .refused
  | .refusing, _, _ => .stop
  | _, _, .never => .stop
  | _, .excluded, .excluded => .refuse
  | _, _, .excluded => .stop
  | _, _, .always => .refuse

def routeFirst : Settled → Option Leg
  | .moved => some .publishing
  | .refused => some .aborting
  | .other => none

def routeNext (waits : Leg) (heard : Heard) : RouteNext :=
  match waits, heard with
  | .publishing, .done => .mark
  | .publishing, .over => .over
  | .marking, .done => .release
  | .marking, .excluded => .ask
  | .marking, .failed => .ask
  | .asking, .over => .over
  | .releasing, .done => .over
  | .aborting, .done => .over
  | _, _ => .stop

/-! ## What a desk knows -/

/-- Where a desk stands: at an act that waits for its answer, between the two halves, or at its end. -/
inductive Stand where
  | carrying (waits : Carry)
  | moved
  | refused
  | routing (waits : Leg)
  | over
  | stopped
  deriving DecidableEq

def follow (judge : Judge) (stand : Stand) (heard : Heard) : Stand :=
  match stand with
  | .carrying waits =>
    match carryNext waits heard judge with
    | .adopt => .carrying .adopting
    | .refuse => .carrying .refusing
    | .moved => .moved
    | .refused => .refused
    | .stop => .stopped
  | .routing waits =>
    match routeNext waits heard with
    | .mark => .routing .marking
    | .ask => .routing .asking
    | .release => .routing .releasing
    | .over => .over
    | .stop => .stopped
  | other => other

/-- What holds of the move wherever a desk stands so. -/
def knows (stand : Stand) (s : State) : Bool :=
  match stand with
  | .carrying _ => true
  | .moved => s.moved
  | .refused => s.refused
  | .routing .publishing => s.landed
  | .routing .marking => s.landed && decide (s.route ≠ .admitted)
  | .routing .asking => s.landed && decide (s.route ≠ .admitted)
  | .routing .releasing => s.marked
  | .routing .aborting => s.refused
  | .over => decide (s.route = .returned ∨ s.route = .completed)
  | .stopped => true

/-- What an answer says of the move at the moment when it was given. An answer that is not listed says nothing.

- `adopting`: the destination read the head at its own seal over the source's cut.
- `refusing`: the source answered `Refused` (`MoveStates.Act.refuse`).
- `publishing`: the register showed the order's own route as published, or showed that the order holds the route no more.
- `marking`: the source took its copies away and read that no head selects the move.
- `releasing` and `aborting`: the write went through or had nothing to write, so the route is not in that state any more. -/
def tells (stand : Stand) (heard : Heard) (s : State) : Bool :=
  match stand, heard with
  | .carrying .adopting, .done => s.moved
  | .carrying .refusing, .done => s.refused
  | .routing .publishing, .done => decide (s.route = .published)
  | .routing .publishing, .over => decide (s.route = .returned ∨ s.route = .completed)
  | .routing .marking, .done => s.marked
  | .routing .asking, .over => decide (s.route = .returned ∨ s.route = .completed)
  | .routing .releasing, .done => decide (s.route ≠ .published)
  | .routing .aborting, .done => decide (s.route ≠ .admitted)
  | _, _ => true

/-- What holds of each sound state, decided over all of them. -/
theorem of_sound (p : State → Bool) (all : (everyState fun s => decide (sound s = true → p s = true)) = true)
    {s : State} (kept : sound s = true) : p s = true :=
  of_decide_eq_true (of_everyState all s) kept

/-- **No process takes back what a desk knows.** So a desk may act on an old answer. -/
theorem knowledge_stays (stand : Stand) {s : State} (kept : sound s = true) (known : knows stand s = true) (act : Act) :
    knows stand (step s act) = true := by
  have each := of_sound (fun s => acts.all fun act => decide (knows stand s = true → knows stand (step s act) = true))
    (by
      cases stand with
      | carrying waits => cases waits <;> decide +kernel
      | routing waits => cases waits <;> decide +kernel
      | moved => decide +kernel
      | refused => decide +kernel
      | over => decide +kernel
      | stopped => decide +kernel) kept
  exact of_decide_eq_true (List.all_eq_true.mp each act (by cases act <;> simp [acts])) known

/-! ## One pair of lemmas for each act

`<act>_goes_on`: a true answer leaves the desk where it knows enough for its next act. `<act>_is_the_step`: what the desk
asks for is the transition of `MoveStates` and takes effect there, unless another process took it before. -/

theorem fence_goes_on (judge : Judge) (heard : Heard) (s : State) :
    knows (follow judge (.carrying .fencing) heard) s = true := by
  cases judge <;> cases heard <;> rfl

theorem fence_is_the_step {s : State} (free : s.head = .free) (clear : s.standing = .clear) (unmarked : s.retired = false)
    (admitted : s.route = .admitted) : (step (step s .check) .fence).head = .fenced := by
  simp [step, free, clear, unmarked, admitted]

theorem adopt_goes_on (judge : Judge) (heard : Heard) {s : State} (told : tells (.carrying .adopting) heard s = true) :
    knows (follow judge (.carrying .adopting) heard) s = true := by
  cases judge <;> cases heard <;> first | rfl | exact told

theorem adopt_is_the_step {s : State} (fenced : s.head = .fenced) :
    (step s .adopt).head = .adopted ∧ (step s .adopt).moved = true := by
  simp [step, fenced]

theorem refuse_goes_on (judge : Judge) (heard : Heard) {s : State} (told : tells (.carrying .refusing) heard s = true) :
    knows (follow judge (.carrying .refusing) heard) s = true := by
  cases judge <;> cases heard <;> first | rfl | exact told

/-- Over a head that selects no move the source refuses over an End, over its own mark, and over a quarantine that it marks, and
nothing else. A fenced head is `a_failed_move_is_served_again`. -/
theorem refuse_is_the_step {s : State} (kept : sound s = true) (free : s.head = .free) (admitted : s.route = .admitted) :
    (step s .refuse).refused = true ↔ s.refused = true ∨ s.standing ≠ .clear ∨ s.retired = true :=
  of_decide_eq_true (of_sound (fun s => decide (s.head = .free → s.route = .admitted →
    ((step s .refuse).refused = true ↔ s.refused = true ∨ s.standing ≠ .clear ∨ s.retired = true)))
    (by decide +kernel) kept) free admitted

/-- The record of an adoption is the step `record`, whoever writes it and however late. -/
theorem record_is_the_step {s : State} (kept : sound s = true) (known : knows .moved s = true) :
    knows (.routing .publishing) (step s .record) = true :=
  of_decide_eq_true (of_sound (fun s => decide (knows .moved s = true →
    knows (.routing .publishing) (step s .record) = true)) (by decide +kernel) kept) known

theorem publish_goes_on (judge : Judge) (heard : Heard) {s : State} (known : knows (.routing .publishing) s = true)
    (told : tells (.routing .publishing) heard s = true) :
    knows (follow judge (.routing .publishing) heard) s = true := by
  cases heard <;> simp_all [follow, routeNext, knows, tells]

theorem publish_is_the_step {s : State} (known : knows (.routing .publishing) s = true) :
    (step s .publish).route ≠ .admitted := by
  simp only [knows] at known
  by_cases waiting : s.route = .admitted <;> simp [step, known, waiting]

theorem mark_goes_on (judge : Judge) (heard : Heard) {s : State} (known : knows (.routing .marking) s = true)
    (told : tells (.routing .marking) heard s = true) :
    knows (follow judge (.routing .marking) heard) s = true := by
  cases heard <;> simp_all [follow, routeNext, knows, tells]

theorem mark_is_the_step {s : State} (kept : sound s = true) (known : knows (.routing .marking) s = true) :
    (step s .mark).marked = true :=
  of_decide_eq_true (of_sound (fun s => decide (knows (.routing .marking) s = true → (step s .mark).marked = true))
    (by decide +kernel) kept) known

theorem ask_goes_on (judge : Judge) (heard : Heard) {s : State} (told : tells (.routing .asking) heard s = true) :
    knows (follow judge (.routing .asking) heard) s = true := by
  cases heard <;> simp_all [follow, routeNext, knows, tells]

/-- **A recorded adoption that holds the route no more was published, marked and released.** It was not given back. -/
theorem a_recorded_order_without_its_route_is_complete {s : State} (kept : sound s = true) (landed : s.landed = true)
    (gone : s.route = .returned ∨ s.route = .completed) : s.route = .completed ∧ s.marked = true ∧ s.head = .free :=
  of_decide_eq_true (of_sound (fun s => decide (s.landed = true → s.route = .returned ∨ s.route = .completed →
    s.route = .completed ∧ s.marked = true ∧ s.head = .free)) (by decide +kernel) kept) landed gone

theorem release_goes_on (judge : Judge) (heard : Heard) {s : State} (kept : sound s = true)
    (known : knows (.routing .releasing) s = true) (told : tells (.routing .releasing) heard s = true) :
    knows (follow judge (.routing .releasing) heard) s = true :=
  of_decide_eq_true (of_sound (fun s => decide (knows (.routing .releasing) s = true →
    tells (.routing .releasing) heard s = true → knows (follow judge (.routing .releasing) heard) s = true))
    (by cases judge <;> cases heard <;> decide +kernel) kept) known told

theorem release_is_the_step {s : State} (kept : sound s = true) (known : knows (.routing .releasing) s = true) :
    (step s .release).route = .completed :=
  of_decide_eq_true (of_sound (fun s => decide (knows (.routing .releasing) s = true →
    (step s .release).route = .completed)) (by decide +kernel) kept) known

theorem abort_goes_on (judge : Judge) (heard : Heard) {s : State} (kept : sound s = true)
    (known : knows (.routing .aborting) s = true) (told : tells (.routing .aborting) heard s = true) :
    knows (follow judge (.routing .aborting) heard) s = true :=
  of_decide_eq_true (of_sound (fun s => decide (knows (.routing .aborting) s = true →
    tells (.routing .aborting) heard s = true → knows (follow judge (.routing .aborting) heard) s = true))
    (by cases judge <;> cases heard <;> decide +kernel) kept) known told

theorem abort_is_the_step {s : State} (kept : sound s = true) (known : knows (.routing .aborting) s = true) :
    (step s .abort).route = .returned :=
  of_decide_eq_true (of_sound (fun s => decide (knows (.routing .aborting) s = true →
    (step s .abort).route = .returned)) (by decide +kernel) kept) known

/-! ## A desk among the others -/

/-- One desk and the move, after any interleaving. The desk's own acts are among those of `other`, since a node carries them
out and may do so late, twice or not at all. A later attempt finds what an earlier one recorded (`replays`). Where
`end_left_balance` recorded nothing, that attempt begins again and adopts the adopted head, so the laws cover more than happens. -/
inductive Desk (judge : Judge) : Stand → State → Prop where
  | begins : Desk judge (.carrying .fencing) start
  | other {stand : Stand} {s : State} (act : Act) : Desk judge stand s → Desk judge stand (step s act)
  | hears {stand : Stand} {s : State} (heard : Heard) :
      Desk judge stand s → tells stand heard s = true → Desk judge (follow judge stand heard) s
  | records {s : State} : Desk judge .moved s → Desk judge (.routing .publishing) (step s .record)
  | gives_back {s : State} : Desk judge .refused s → Desk judge (.routing .aborting) s
  | replays {stand : Stand} {s : State} : Desk judge stand s → s.landed = true → Desk judge (.routing .publishing) s
  | replays_refused {stand : Stand} {s : State} : Desk judge stand s → s.refused = true → Desk judge (.routing .aborting) s

theorem hears_soundly {judge : Judge} {stand : Stand} {heard : Heard} {s : State} (kept : sound s = true)
    (known : knows stand s = true) (told : tells stand heard s = true) : knows (follow judge stand heard) s = true := by
  cases stand with
  | carrying waits =>
    cases waits with
    | fencing => exact fence_goes_on judge heard s
    | adopting => exact adopt_goes_on judge heard told
    | refusing => exact refuse_goes_on judge heard told
  | routing waits =>
    cases waits with
    | publishing => exact publish_goes_on judge heard known told
    | marking => exact mark_goes_on judge heard known told
    | asking => exact ask_goes_on judge heard told
    | releasing => exact release_goes_on judge heard kept known told
    | aborting => exact abort_goes_on judge heard kept known told
  | moved => exact known
  | refused => exact known
  | over => exact known
  | stopped => exact known

theorem desk_sound {judge : Judge} {stand : Stand} {s : State} (desk : Desk judge stand s) :
    sound s = true ∧ knows stand s = true := by
  induction desk with
  | begins => exact ⟨start_sound, rfl⟩
  | other act _ held => exact ⟨step_sound held.1 act, knowledge_stays _ held.1 held.2 act⟩
  | hears heard _ told held => exact ⟨held.1, hears_soundly held.1 held.2 told⟩
  | records _ held => exact ⟨step_sound held.1 .record, record_is_the_step held.1 held.2⟩
  | gives_back _ held => exact ⟨held.1, held.2⟩
  | replays _ landed held => exact ⟨held.1, landed⟩
  | replays_refused _ refused held => exact ⟨held.1, refused⟩

/-- **A desk never aborts a move that took the head.** Where it asks for the abort, the head is free, and no late fence of
this move can still take it. -/
theorem an_abort_never_follows_an_adoption {judge : Judge} {s : State} (desk : Desk judge (.routing .aborting) s) :
    s.moved = false ∧ s.head = .free ∧ s.pending = false :=
  of_decide_eq_true (of_sound (fun s => decide (knows (.routing .aborting) s = true →
    s.moved = false ∧ s.head = .free ∧ s.pending = false)) (by decide +kernel) (desk_sound desk).1) (desk_sound desk).2

/-- **A desk publishes, marks and releases only a move that took the head.** -/
theorem a_desk_routes_only_an_adopted_move {judge : Judge} {waits : Leg} {s : State} (desk : Desk judge (.routing waits) s)
    (makes : waits ≠ .aborting) : s.moved = true ∧ s.refused = false :=
  of_decide_eq_true (of_sound (fun s => decide (knows (.routing waits) s = true → s.moved = true ∧ s.refused = false))
    (by cases waits <;> first | exact absurd rfl makes | decide +kernel) (desk_sound desk).1) (desk_sound desk).2

/-- **An order that a desk calls over left the head in the pool that the route names,** and no head selects it. -/
theorem an_order_that_is_over_left_the_head_where_the_route_says {judge : Judge} {s : State} (desk : Desk judge .over s) :
    s.head = .free ∧ ((s.route = .completed ∧ s.moved = true) ∨ (s.route = .returned ∧ s.moved = false)) :=
  of_decide_eq_true (of_sound (fun s => decide (knows .over s = true →
    s.head = .free ∧ ((s.route = .completed ∧ s.moved = true) ∨ (s.route = .returned ∧ s.moved = false))))
    (by decide +kernel) (desk_sound desk).1) (desk_sound desk).2

/-! ## Which pool may write -/

inductive Side where
  | source | destination
  deriving DecidableEq

/-- The pool whose nodes may take the head. -/
def holder (s : State) : Side := if s.moved = true then .destination else .source

/-- A pool writes only under a head that is its own, selects no move and is neither quarantined nor ended. -/
def writes (side : Side) (s : State) : Bool := decide (holder s = side ∧ s.head = .free ∧ s.standing = .clear)

/-- **The head changes its pool in one step.** Only the adoption of a head that the source fenced takes it to the destination,
and nothing takes it back. -/
theorem only_the_adoption_of_a_fenced_head_changes_the_pool (s : State) (act : Act)
    (changed : holder (step s act) ≠ holder s) :
    act = .adopt ∧ s.head = .fenced ∧ holder s = .source ∧ holder (step s act) = .destination := by
  have all : (everyState fun s => acts.all fun act => decide (holder (step s act) ≠ holder s →
      act = .adopt ∧ s.head = .fenced ∧ holder s = .source ∧ holder (step s act) = .destination)) = true := by
    decide +kernel
  exact of_decide_eq_true (List.all_eq_true.mp (of_everyState all s) act (by cases act <;> simp [acts])) changed

/-- `sound`, and a head that moved is free only behind the source's mark. -/
def strict (s : State) : Bool := sound s && decide (s.moved = true → s.head = .free → s.marked = true)

theorem run_strict (steps : List Act) : strict (run start steps) = true := by
  have all : (everyState fun s => acts.all fun act => decide (strict s = true → strict (step s act) = true)) = true := by
    decide +kernel
  exact List.foldlRecOn (motive := fun s => strict s = true) steps step (by decide +kernel) fun s held act _ =>
    of_decide_eq_true (List.all_eq_true.mp (of_everyState all s) act (by cases act <;> simp [acts])) held

theorem of_strict (p : State → Bool) (all : (everyState fun s => decide (strict s = true → p s = true)) = true)
    (steps : List Act) : p (run start steps) = true :=
  of_decide_eq_true (of_everyState all (run start steps)) (run_strict steps)

/-- **At every stop one pool may write, and no other.** Wherever the processes stopped: before the fence it is the source.
From the fence to the source's mark nobody writes, and after the mark it is the destination. -/
theorem one_pool_writes_at_every_stop (steps : List Act) :
    (writes .source (run start steps) = true → (run start steps).moved = false) ∧
      (writes .destination (run start steps) = true →
        (run start steps).moved = true ∧ (run start steps).landed = true ∧ (run start steps).marked = true) ∧
      ((run start steps).head ≠ .free → ∀ side, writes side (run start steps) = false) := by
  refine ⟨fun source => ?_, fun destination => ?_, fun selects side => ?_⟩
  · exact of_decide_eq_true (of_strict (fun s => decide (writes .source s = true → s.moved = false)) (by decide +kernel)
      steps) source
  · exact of_decide_eq_true (of_strict (fun s => decide (writes .destination s = true →
      s.moved = true ∧ s.landed = true ∧ s.marked = true)) (by decide +kernel) steps) destination
  · simp [writes, selects]

/-! ## The abort -/

/-- The route went back to the source, the head never left it, and no act of this move is on its way. -/
def givenBack (s : State) : Bool :=
  decide (s.route = .returned ∧ holder s = .source ∧ s.head = .free ∧ s.pending = false)

/-- **An aborted move leaves the database served where it was.** The route is with the source again, the head is free there,
and whatever process still acts for the move changes none of it. -/
theorem an_aborted_move_leaves_the_database_where_it_was {steps : List Act} (aborted : (run start steps).route = .returned)
    (later : List Act) : givenBack (run (run start steps) later) = true := by
  have now : givenBack (run start steps) = true :=
    of_decide_eq_true (of_strict (fun s => decide (s.route = .returned → givenBack s = true)) (by decide +kernel) steps) aborted
  have stays : (everyState fun s => acts.all fun act => decide (givenBack s = true → givenBack (step s act) = true)) = true := by
    decide +kernel
  exact List.foldlRecOn (motive := fun s => givenBack s = true) later step now fun s held act _ =>
    of_decide_eq_true (List.all_eq_true.mp (of_everyState stays s) act (by cases act <;> simp [acts])) held

/-- **A failed move is served again by its source.** Whatever the desk heard of the adoption, it may ask the source to refuse the
move. If the head is still fenced it is then free in the source, the source writes unless the database is quarantined, and the
desk's abort is the last step. If the adoption landed the refusal fails, and the desk goes on with the move. -/
theorem a_failed_move_is_served_again {judge : Judge} {s : State} (desk : Desk judge (.carrying .refusing) s)
    (fenced : s.head = .fenced) :
    (writes .source (step s .refuse) = true ↔ s.standing = .clear) ∧
      Desk judge (.routing .aborting) (step s .refuse) ∧ (step (step s .refuse) .abort).route = .returned := by
  have kept := (desk_sound desk).1
  have back := a_fenced_head_is_taken_back kept fenced
  refine ⟨?_, .gives_back (.hears .done (.other .refuse desk) back.2.2.2.1), back.2.2.2.2.2.2.2⟩
  simp [writes, holder, back.1, back.2.1, back.2.2.1]

/-- **The first record wins.** Once the adoption is recorded, the source refuses the move no more and an abort does nothing.
Once the source refused it, no fence, adoption or record of it does anything. So a desk that aborts after an adoption does no
harm: it finds the move recorded, and a refusal and an adoption are never both answered. -/
theorem the_first_record_wins (steps : List Act) :
    ((run start steps).landed = true → (run start steps).refused = false ∧
        step (run start steps) .abort = run start steps ∧ (step (run start steps) .refuse).refused = false) ∧
      ((run start steps).refused = true → (run start steps).landed = false ∧
        step (run start steps) .fence = run start steps ∧ step (run start steps) .adopt = run start steps ∧
        step (run start steps) .record = run start steps) := by
  have all := of_strict (fun s => decide ((s.landed = true → s.refused = false ∧ step s .abort = s ∧
      (step s .refuse).refused = false) ∧ (s.refused = true → s.landed = false ∧ step s .fence = s ∧ step s .adopt = s ∧
      step s .record = s))) (by decide +kernel) steps
  exact of_decide_eq_true all

/-- **Each abort uses up the generation that the order names.** So no later attempt of the order reserves the route again, in
whichever pool the next generation is. -/
theorem an_aborted_order_is_lost {generation : Nat} {given later : MoveClaim.Place}
    (ends : MoveClaim.Next (.leaving generation true true) given) (passed : MoveClaim.Later given later) (opens : Bool) :
    MoveClaim.claim later generation opens = .lost :=
  MoveClaim.a_lost_order_is_never_selected (opens := opens)
    ((MoveClaim.lost_iff given generation opens).mpr (MoveClaim.each_end_uses_the_generation_up ends)) passed opens

/-! ## Controls -/

/-- A desk that gives the route back after any failure, without the word of the source. -/
def abortUnasked (s : State) : State := if s.route = .admitted then { s with route := .returned } else s

/-- The adoption landed and its answer was lost. The head then stands in the destination, and the route names the source. -/
theorem an_unasked_abort_strands_the_head :
    (abortUnasked (run start [.check, .fence, .adopt])).head = .adopted ∧
      (abortUnasked (run start [.check, .fence, .adopt])).route = .returned := by
  decide +kernel

/-- The same desk leaves a move that is given back while its head stands in the destination: `givenBack` is false there. -/
theorem an_unasked_abort_gives_nothing_back : givenBack (abortUnasked (run start [.check, .fence, .adopt])) = false := by
  decide +kernel

/-- A mark before the publication does nothing, and the route stays with the source. -/
theorem an_early_mark_is_no_step :
    (run start [.check, .fence, .adopt, .record, .mark, .release]).route = .admitted := by
  decide +kernel

#print axioms knowledge_stays
#print axioms desk_sound
#print axioms an_abort_never_follows_an_adoption
#print axioms a_desk_routes_only_an_adopted_move
#print axioms an_order_that_is_over_left_the_head_where_the_route_says
#print axioms a_recorded_order_without_its_route_is_complete
#print axioms only_the_adoption_of_a_fenced_head_changes_the_pool
#print axioms one_pool_writes_at_every_stop
#print axioms an_aborted_move_leaves_the_database_where_it_was
#print axioms the_first_record_wins
#print axioms a_failed_move_is_served_again
#print axioms an_aborted_order_is_lost
#print axioms an_unasked_abort_strands_the_head

end RTDB.System.Multi.DeskMove
