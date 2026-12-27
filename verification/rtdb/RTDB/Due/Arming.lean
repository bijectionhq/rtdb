import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
One item of a kind whose act does all that its database owes: a collection or a maintenance pass.

Production correspondence (`shells/due-report.json`):
- `rust/crates/cell/src/maintenance/arm_step.rs`: `request`, `forward` and `again` (link area `due_arming`).
- `rust/crates/cell/src/maintenance/due_queue.rs`: `DueRegisters::arm_indexed` (`arm`), `retime_occurrence` under
  `Attempt::Claim` (`claim`), `retime_fire` and `settle` (`finish`).
- `rust/crates/cell/src/maintenance/due_runner/firing.rs`: `DueRunner::fire_work` (`ending`).

A request is an arm for now. `before` says that one stands which no act has answered, and `since` that one came after
the claim, so the running act may have read before it. An act reads after its claim, so a fire that settles or names a
later time answers every request before the claim.

The model holds one item. It has no arm for a later time, and no `clear`, whose caller knows that nothing is owed.
-/

namespace RTDB.Due.Arming

/-- A delayed pass signals new work just as an immediate pass does. -/
def request (immediate delayed paysAll : Bool) : Bool :=
  paysAll && (immediate || delayed)

/-- An arm moves the item that its subject already holds to the arm's own time. -/
def forward (advance owesNow asAsked claimed sooner : Bool) : Bool :=
  (advance || (owesNow && asAsked)) && !claimed && sooner

theorem delayed_pass_advances (immediate : Bool) :
    forward false (request immediate true true) true false true = true := by
  cases immediate <;> rfl

/-- An item whose fire ended without settling it fires again now. -/
def again (everyEnd succeeded paysAll rearmed : Bool) : Bool :=
  rearmed && (everyEnd || (succeeded && paysAll))

/-- `FireOutcome`. -/
inductive Outcome where
  | done
  | superseded
  | handedOver
  | notHandedOver
  | notYet
  | later
  | deferred
  | rerouted
  | failed
  deriving DecidableEq

/-- What the runner does with the item. -/
inductive Ending where
  | settles
  | asks
  | waits
  deriving DecidableEq

/-- `fire_work`. `moved`: the database left the pool while the act ran, so only a hand-over keeps its own outcome. -/
def ending (o : Outcome) (moved : Bool) : Ending :=
  match o with
  | .handedOver => .settles
  | .done | .superseded => if moved then .waits else .settles
  | .later => if moved then .waits else .asks
  | .notHandedOver | .notYet | .deferred | .rerouted | .failed => .waits

structure Item where
  due : Nat
  /-- The time it was last armed for, or an act asked for. A claim, a wait and a back-off keep it. -/
  asked : Nat
  /-- The claim of a running fire, and whether an arm met it. -/
  claim : Option Bool
  deriving DecidableEq

structure State where
  now : Nat
  item : Option Item
  before : Bool
  since : Bool

/-- What an arm for now does with the item that stands. -/
def armItem (i : Item) : Item :=
  match i.claim with
  | some _ => { i with claim := some true }
  | none => if forward false true (decide (i.due = i.asked)) false (decide (0 < i.due)) then ⟨0, 0, none⟩ else i

def arm (s : State) : State :=
  match s.item with
  | none => { s with item := some ⟨0, 0, none⟩, before := true }
  | some i =>
    match i.claim with
    | none => { s with item := some (armItem i), before := true }
    | some _ => { s with item := some (armItem i), since := true }

/-- A fire claims the item, or takes over the claim of a runner that stopped. -/
def claim (ceiling : Nat) (s : State) : State :=
  match s.item with
  | none => s
  | some i =>
    { s with item := some ⟨s.now + ceiling, i.asked, some false⟩, before := s.before || s.since, since := false }

/-- The claimed fire ends. No wait and no back-off is longer than the ceiling. -/
def finish (ceiling : Nat) (everyEnd : Bool) (e : Ending) (later : Nat) (s : State) : State :=
  match s.item with
  | some ⟨_, asked, some rearmed⟩ =>
    match e with
    | .settles =>
      { s with item := if rearmed then some ⟨s.now, s.now, none⟩ else none, before := s.since, since := false }
    | .asks =>
      let at_ := if again everyEnd true true rearmed then s.now else later
      { s with item := some ⟨at_, at_, none⟩, before := s.since, since := false }
    | .waits =>
      let at_ := if again everyEnd false true rearmed then s.now else min later (s.now + ceiling)
      { s with item := some ⟨at_, asked, none⟩, before := s.before || s.since, since := false }
  | _ => s

inductive Event where
  | tick (passed : Nat)
  | arm
  | claim
  | finish (o : Outcome) (moved : Bool) (later : Nat)

def step (ceiling : Nat) (everyEnd : Bool) (s : State) : Event → State
  | .tick passed => { s with now := s.now + passed }
  | .arm => arm s
  | .claim => claim ceiling s
  | .finish o moved later => finish ceiling everyEnd (ending o moved) later s

/-- An open request has an item that fires within the ceiling, and one that came after the claim has marked it. -/
def Good (ceiling : Nat) (s : State) : Prop :=
  match s.item with
  | none => s.before = false ∧ s.since = false
  | some ⟨due, asked, none⟩ =>
    s.since = false ∧ (due = asked ∨ due ≤ s.now + ceiling) ∧ (s.before = true → due ≤ s.now + ceiling)
  | some ⟨due, _, some rearmed⟩ => due ≤ s.now + ceiling ∧ (s.since = true → rearmed = true)

/-- A request for now moves an item that waits as an earlier act asked, however far off that is. -/
theorem a_request_for_now_is_not_absorbed (asked : Nat) : armItem ⟨asked, asked, none⟩ = ⟨0, 0, none⟩ := by
  cases asked with
  | zero => simp [armItem, forward]
  | succ n => simp [armItem, forward]

/-- An item that waits or backs off keeps its time, so requests do not raise the rate of a failing act. -/
theorem a_waiting_item_keeps_its_time (due asked : Nat) (waits : due ≠ asked) :
    armItem ⟨due, asked, none⟩ = ⟨due, asked, none⟩ := by
  simp [armItem, forward, waits]

theorem good_arm (ceiling : Nat) (s : State) (good : Good ceiling s) : Good ceiling (arm s) := by
  obtain ⟨now, item, before, since⟩ := s
  cases item with
  | none =>
    obtain ⟨_, quiet⟩ := good
    exact ⟨quiet, Or.inl rfl, fun _ => Nat.zero_le _⟩
  | some i =>
    obtain ⟨due, asked, held⟩ := i
    cases held with
    | none =>
      obtain ⟨quiet, soon, _⟩ := good
      by_cases same : due = asked
      · subst same
        simp only [arm, a_request_for_now_is_not_absorbed]
        exact ⟨quiet, Or.inl rfl, fun _ => Nat.zero_le _⟩
      · simp only [arm, a_waiting_item_keeps_its_time due asked same]
        have near : due ≤ now + ceiling := soon.resolve_left same
        exact ⟨quiet, Or.inr near, fun _ => near⟩
    | some rearmed =>
      obtain ⟨near, _⟩ := good
      exact ⟨near, fun _ => rfl⟩

theorem good_claim (ceiling : Nat) (s : State) (good : Good ceiling s) : Good ceiling (claim ceiling s) := by
  obtain ⟨now, item, before, since⟩ := s
  cases item with
  | none => exact good
  | some i => exact ⟨Nat.le_refl _, fun h => nomatch h⟩

theorem good_finish (ceiling : Nat) (everyEnd : Bool) (e : Ending) (later : Nat) (s : State)
    (good : Good ceiling s) : Good ceiling (finish ceiling everyEnd e later s) := by
  obtain ⟨now, item, before, since⟩ := s
  cases item with
  | none => exact good
  | some i =>
    obtain ⟨due, asked, held⟩ := i
    cases held with
    | none => exact good
    | some rearmed =>
      obtain ⟨_, marked⟩ := good
      cases e with
      | settles =>
        cases rearmed with
        | false =>
          cases since with
          | false => exact ⟨rfl, rfl⟩
          | true => exact nomatch marked rfl
        | true => exact ⟨rfl, Or.inl rfl, fun _ => Nat.le_add_right _ _⟩
      | asks =>
        cases rearmed with
        | false =>
          cases since with
          | false => exact ⟨rfl, Or.inl rfl, fun h => nomatch h⟩
          | true => exact nomatch marked rfl
        | true =>
          have now_ : again everyEnd true true true = true := by cases everyEnd <;> rfl
          simp only [finish, now_, ite_true]
          exact ⟨rfl, Or.inl rfl, fun _ => Nat.le_add_right _ _⟩
      | waits =>
        have near : (if again everyEnd false true rearmed = true then now else min later (now + ceiling)) ≤ now + ceiling := by
          split
          · exact Nat.le_add_right _ _
          · exact Nat.min_le_right _ _
        exact ⟨rfl, Or.inr near, fun _ => near⟩

theorem good_step (ceiling : Nat) (everyEnd : Bool) (s : State) (e : Event) (good : Good ceiling s) :
    Good ceiling (step ceiling everyEnd s e) := by
  cases e with
  | tick passed =>
    obtain ⟨now, item, before, since⟩ := s
    have longer : now + ceiling ≤ now + passed + ceiling := by omega
    cases item with
    | none => exact good
    | some i =>
      obtain ⟨due, asked, held⟩ := i
      cases held with
      | none =>
        obtain ⟨quiet, soon, owed⟩ := good
        exact ⟨quiet, soon.imp id (fun near => Nat.le_trans near longer), fun h => Nat.le_trans (owed h) longer⟩
      | some rearmed =>
        obtain ⟨near, marked⟩ := good
        exact ⟨Nat.le_trans near longer, marked⟩
  | arm => exact good_arm ceiling s good
  | claim => exact good_claim ceiling s good
  | finish o moved later => exact good_finish ceiling everyEnd (ending o moved) later s good

def run (ceiling : Nat) (everyEnd : Bool) (s : State) (events : List Event) : State :=
  events.foldl (step ceiling everyEnd) s

theorem good_run (ceiling : Nat) (everyEnd : Bool) (events : List Event) (s : State) (good : Good ceiling s) :
    Good ceiling (run ceiling everyEnd s events) := by
  induction events generalizing s with
  | nil => exact good
  | cons e rest ih => exact ih (step ceiling everyEnd s e) (good_step ceiling everyEnd s e good)

def fresh : State := ⟨0, none, false, false⟩

/-- Whatever arms, claims and ends came before, a request that no act answered has an item due within the ceiling. -/
theorem an_open_request_fires_within_the_ceiling (ceiling : Nat) (everyEnd : Bool) (events : List Event)
    (open_ : (run ceiling everyEnd fresh events).before = true ∨ (run ceiling everyEnd fresh events).since = true) :
    ∃ i, (run ceiling everyEnd fresh events).item = some i ∧
      i.due ≤ (run ceiling everyEnd fresh events).now + ceiling := by
  have good := good_run ceiling everyEnd events fresh ⟨rfl, rfl⟩
  generalize run ceiling everyEnd fresh events = s at good open_ ⊢
  obtain ⟨now, item, before, since⟩ := s
  cases item with
  | none =>
    obtain ⟨none_before, none_since⟩ := good
    rcases open_ with h | h
    · exact nomatch none_before.symm.trans h
    · exact nomatch none_since.symm.trans h
  | some i =>
    obtain ⟨due, asked, held⟩ := i
    refine ⟨_, rfl, ?_⟩
    cases held with
    | none =>
      obtain ⟨quiet, _, owed⟩ := good
      rcases open_ with h | h
      · exact owed h
      · exact nomatch quiet.symm.trans h
    | some rearmed => exact good.1

/-- An item leaves only when a fire ends that ran the act, proved it superseded or handed the due over, and then no
request is open. -/
theorem no_due_is_settled_without_a_run_or_a_proof (ceiling : Nat) (everyEnd : Bool) (s : State) (e : Event)
    (good : Good ceiling s) (held : s.item ≠ none) (gone : (step ceiling everyEnd s e).item = none) :
    (∃ o moved later, e = .finish o moved later ∧
      (o = .handedOver ∨ (moved = false ∧ (o = .done ∨ o = .superseded)))) ∧
      (step ceiling everyEnd s e).before = false ∧ (step ceiling everyEnd s e).since = false := by
  have after := good_step ceiling everyEnd s e good
  have quiet : (step ceiling everyEnd s e).before = false ∧ (step ceiling everyEnd s e).since = false := by
    simpa only [Good, gone] using after
  refine ⟨?_, quiet⟩
  obtain ⟨now, item, before, since⟩ := s
  cases item with
  | none => exact absurd rfl held
  | some i =>
    obtain ⟨due, asked, claimed⟩ := i
    cases e with
    | tick passed => simp [step] at gone
    | arm => cases claimed <;> simp [step, arm] at gone
    | claim => simp [step, claim] at gone
    | finish o moved later =>
      refine ⟨o, moved, later, rfl, ?_⟩
      cases claimed with
      | none => simp [step, finish] at gone
      | some rearmed => cases o <;> cases moved <;> simp [step, finish, ending] at gone ⊢

/-- Were the item left as it stands, a request would wait for the time that an earlier act asked for. -/
theorem without_bringing_forward_a_request_waits (ceiling asked : Nat) (far : ceiling < asked) :
    ¬ Good ceiling ⟨0, some ⟨asked, asked, none⟩, true, false⟩ := by
  intro good
  obtain ⟨_, _, owed⟩ := good
  have near : asked ≤ 0 + ceiling := owed rfl
  omega

/-- Were the mark not read, a settle would drop a request that came after the claim. -/
theorem without_the_mark_a_request_is_lost (ceiling now : Nat) :
    ¬ Good ceiling ⟨now, none, true, false⟩ := by
  intro good
  obtain ⟨quiet, _⟩ := good
  exact nomatch quiet

#print axioms an_open_request_fires_within_the_ceiling
#print axioms no_due_is_settled_without_a_run_or_a_proof

end RTDB.Due.Arming
