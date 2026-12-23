import RTDB.System.Compose.Deployment

set_option autoImplicit false

/-!
# RTDB.System.Compose.Realization

Bijection's B1 takes RTDB as `RTDBSubstrate.run`, a `Run` of the composed model `machine backend`. Link gap 1 asks
that deployed RTDB realizes that model. This module states what realizing it means and what it gives.

The deployed system is any machine `deployed` (the writer, its seat, the journal, the object store and the keeper as
the running code steps them). The model reads a deployed state through `view`. `Realizes` asks two things, each of
one step:

* `initial`: a deployed start is a model start (an empty journal, no pending request, every node stopped);
* `step`: every deployed step is some model step from the view before to the view after. A step that changes nothing
  the model sees (an internal step of the writer, a retry, a cache fill) is the model's `idle` (`stutter`).

`realizedRun` is then the `Run` Bijection takes, over the deployed execution itself, and `deployed_invariant` carries
every invariant of the model to every instant of the deployment: the journal laws of `RTDBJournalGuarantees`, the
claim tickets, the hole-free served history. The deployed journal at each instant is the model's (`journal_realized`).

`Compose.ProductionSteps.realizes` discharges `Realizes` for the deployed machine made of production steps, arm by arm,
and `productionRun` is the `Run` built from them. Each arm of `Next` names the code that realizes it, and the linked
step functions that do so where one exists:

* `.log`: the keeper's own step, Logkeeper's ideal step refinement (`Execution.born/next`, owed by Logkeeper, see
  `KeeperRun.realizes` for the RTDB half).
* `.replica`: the writer's commands. The seat's phase step (`seat_step`, link area `seat_machine`), the cut's phase
  machine (`cut_next`, Lean `checkpoint_follows_files`), the publication admission (`roots::refused`, linked to
  `PublicationStep`) and the stamping of commit time (`system_time::assign`, link area `system_time`).
* `.ledger` and `.object`: the root register and object store, under the provider assumptions of the trusted base.
* `.crash` and `.restart`: process loss, which drops a node's replicas and nothing durable.

**Not realized today:** a writer with several groups in flight. `Writer.Session.step` sends an append only from the
applied position, and the shipped burst does not wait for that. Over a backend that asks for the request of each append,
such a deployment has no `Realizes` (`Execution.OneInFlight.second_in_flight_is_no_run`).

The writer arm's session decisions (`Writer.Session.step`) have no linked Rust function, and the async callers that
sequence these steps are read, not proved (TRACE closure row 1).
-/

namespace RTDB.System.Compose.Realization

variable {Value D A : Type}

/-- A deployed system realizes the model through `view`: its starts are model starts, and each of its steps is a model
step between the views. -/
structure Realizes (deployed : Machine D A) (backend : Backend Value) (view : D → State backend) : Prop where
  initial : ∀ d, deployed.initial d → (machine backend).initial (view d)
  step : ∀ {d a e}, deployed.next d a e → ∃ act, Next (view d) act (view e)

/-- A deployed step that the model does not see is the model's `idle` step. -/
theorem stutter {backend : Backend Value} {view : D → State backend} {d e : D} (same : view e = view d) :
    ∃ act, Next (view d) act (view e) :=
  ⟨.idle, same ▸ Next.idle (view d)⟩

/-- The model run of a deployed execution: the same instants, each deployed state seen through `view`. -/
noncomputable def realizedRun {deployed : Machine D A} {backend : Backend Value} {view : D → State backend}
    (realizes : Realizes deployed backend view) (run : Run deployed) : Run (machine backend) where
  state time := view (run.state time)
  action time := Classical.choose (realizes.step (run.next time))
  initial := realizes.initial _ run.initial
  next time := Classical.choose_spec (realizes.step (run.next time))

variable {deployed : Machine D A} {backend : Backend Value} {view : D → State backend}

theorem realized_state (realizes : Realizes deployed backend view) (run : Run deployed) (time : Nat) :
    (realizedRun realizes run).state time = view (run.state time) := rfl

/-- The journal Bijection reads at an instant is the one the deployment holds at that instant. -/
theorem journal_realized (realizes : Realizes deployed backend view) (run : Run deployed) (time : Nat)
    (db : DatabaseId) :
    ((realizedRun realizes run).state time).database db =
      (view (run.state time)).database db := rfl

/-- **Every model invariant holds of the deployment** at every instant. -/
theorem deployed_invariant (realizes : Realizes deployed backend view) (run : Run deployed)
    (holds : State backend → Prop) (initial : ∀ s, (machine backend).initial s → holds s)
    (preserved : ∀ {s a t}, holds s → Next s a t → holds t) (time : Nat) :
    holds (view (run.state time)) :=
  Run.invariant (realizedRun realizes run) holds initial preserved time

/-- Realization composes: a deployment that realizes another deployment, which realizes the model, realizes the
model. This is how a refined step (a carved production step inside a coarser deployed step) is added. -/
theorem Realizes.through {D' A' : Type} {fine : Machine D' A'} {coarse : Machine D A} {down : D' → D}
    (initial : ∀ d, fine.initial d → coarse.initial (down d))
    (step : ∀ {d a e}, fine.next d a e → down e = down d ∨ ∃ act, coarse.next (down d) act (down e))
    (realizes : Realizes coarse backend view) : Realizes fine backend (view ∘ down) where
  initial d start := realizes.initial _ (initial d start)
  step moved := by
    rcases step moved with same | ⟨act, next⟩
    · exact stutter (backend := backend) (view := view ∘ down) (congrArg view same)
    · exact realizes.step next

#print axioms deployed_invariant
#print axioms Realizes.through

end RTDB.System.Compose.Realization
