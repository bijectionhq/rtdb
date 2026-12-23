import RTDB.System.Compose.Realization
import RTDB.System.SuccessorCut
import RTDB.Writer.CutAdmission

set_option autoImplicit false

/-!
# RTDB.System.Compose.ProductionSteps

Link gap 1, arm by arm: the deployed RTDB as the machine its production step functions make, and the proof that it
realizes the composed model (`Realization.Realizes`), so the `Run` Bijection's B1 takes (`realizedRun`) is built from
production steps (`productionRun`).

The deployed state is the model's state and what only production holds: on each node, each database's writer seat
(`writer/src/pipeline/seat/phase.rs` `Phase`, seen as `SuccessorCut.Seat`) and its flush cut's phase
(`writer/src/pipeline/writer/cut_action.rs` `CutPhase`). Each production step is one `Step`:

* `keeper`: Logkeeper's step on the log, consuming the requests it answers (`Next.log`; that the keeper code takes
  this step is Logkeeper's ideal-step refinement, `Execution.born/next`).
* `seat`: one transition of a seat, by `seat_step` (Lean `Seat.step`, link `seat_machine` `link_seat_step` and
  `production_seat_step`). The model does not see the seat: the step is the model's `idle`.
* `cut`: one transition of a flush cut, by `cut_next` (Lean `CutAdmission.next`, link `cut_action` `link_cut_next` and
  `production_cut_step`), only where it admits the event. Also the model's `idle`.
* `writer`: a writer command on a running node (`Next.replica`). A submission is dispatched only by the writer its
  seat serves (`Phase::Writing`): the seat guards the writer arm (`unseated_submit_refused`). It is the model's
  submission: one group behind those in flight, let go by `BurstStep.maySend` (link `burst_step` `link_sends_next`).
  What the writer is told of a failed group is its `failed` command, with `BurstStep.holdsNone`.
* `ledger` and `object`: the root register and object store under the provider assumptions (`Next.ledger`,
  `Next.object`).
* `crash` and `restart`: process loss drops the node's replicas, seats and cuts (`Next.crash`, `Next.restart`).

`realizes` is the per-arm proof. `quiet` is a production invariant the model cannot state: a stopped process holds no
seat state, so a seat serves only on a running node (`serving_running`): no writer of a crashed process is seated.

The writer arm's session decision is linked where production decides it: the `claimed` step of `Writer.Session.step`
installs exactly when `recovery/cursor.rs` `holds` (taken by `cursor::claimed`) and `admits` (taken by `cursor::kept`)
pass (`RTDB.Link.writer_recovery.claimed_installs`); serving is `Kept::serving` over `serves` (`recovery_admits`) and
the acknowledgement is `ack_move` (link `acknowledged_end`). Not discharged here: `Database.Command.allows` and the
async callers that thread these decisions (TRACE closure row 1: `opening`, `bind_settled`, `install_committed`,
`acknowledge`); the publication admission (`roots::refused`, linked to `PublicationStep`) and the
commit-time stamping (`system_time::assign`) sit inside the `object` and `writer` arms by reading.
-/

namespace RTDB.System.Compose.ProductionSteps

open RTDB.System.Compose.Realization
open RTDB.System.SuccessorCut (Seat SeatEvent)

variable {Value : Type}

/-- The deployed RTDB: the model's state, and each node's writer seats and flush cuts per database. -/
structure Deployed (backend : Backend Value) where
  model : State backend
  seats : NodeId → DatabaseId → Seat
  cuts : NodeId → DatabaseId → RTDB.Writer.CutAdmission.Phase

/-- One production step. -/
inductive Step (backend : Backend Value) where
  | keeper (action : backend.Action)
  | seat (node : NodeId) (db : DatabaseId) (event : SeatEvent)
  | cut (node : NodeId) (db : DatabaseId) (event : RTDB.Writer.CutAdmission.Event)
  | writer (db : DatabaseId) (node : NodeId) (command : Database.Command)
  | ledger (db : DatabaseId) (node : NodeId) (action : Ledger.Action)
  | object (node : NodeId) (action : Store.Action)
  | crash (node : NodeId)
  | restart (node : NodeId)

/-- What each production step does to the deployed state. -/
inductive Moves {backend : Backend Value} : Deployed backend → Step backend → Deployed backend → Prop where
  | keeper {d : Deployed backend} {action : backend.Action} {log : backend.State} {pending : List Request} :
      backend.machine.next d.model.log action log →
      Request.consume d.model.pending (backend.requires d.model.log action log) = some pending →
      Moves d (.keeper action) { d with model := { d.model with log, pending } }
  | seat {d : Deployed backend} {node : NodeId} {db : DatabaseId} {event : SeatEvent} :
      (∃ (boot : Nat) (replicas : DatabaseId → Database.Replica), d.model.nodes node = .running boot replicas) →
      Moves d (.seat node db event)
        { d with seats := update d.seats node (update (d.seats node) db ((d.seats node db).step event)) }
  | cut {d : Deployed backend} {node : NodeId} {db : DatabaseId} {event : RTDB.Writer.CutAdmission.Event}
      {phase : RTDB.Writer.CutAdmission.Phase} :
      (∃ (boot : Nat) (replicas : DatabaseId → Database.Replica), d.model.nodes node = .running boot replicas) →
      RTDB.Writer.CutAdmission.next (d.cuts node db) event = some phase →
      Moves d (.cut node db event) { d with cuts := update d.cuts node (update (d.cuts node) db phase) }
  | writer {d : Deployed backend} {db : DatabaseId} {node : NodeId} {boot : Nat}
      {replicas : DatabaseId → Database.Replica} {command : Database.Command} :
      d.model.nodes node = .running boot replicas →
      command.allows (backend.journal d.model.log db) (d.model.store.ledgers db) ⟨node, boot⟩ (replicas db) →
      ((command.step (replicas db) d.model.nextProposal).2.any Request.Kind.opens = true →
        d.model.nextProposal ≤ maxProposal) →
      (∀ basis digest rest burst, command = .submit basis digest rest burst → ∃ epoch, (d.seats node db).serving = some epoch) →
      Moves d (.writer db node command) { d with model := d.model.applyCommand db ⟨node, boot⟩ replicas command }
  | ledger {d : Deployed backend} {db : DatabaseId} {node : NodeId} {boot : Nat}
      {replicas : DatabaseId → Database.Replica} {action : Ledger.Action} {ledger : Option Ledger} :
      d.model.nodes node = .running boot replicas → Database.ledgerAllows (replicas db).writer action →
      (applied : Ledger.Next (d.model.store.ledgers db) action ledger) →
      d.model.store.SettlementReady db action ledger →
      Moves d (.ledger db node action)
        { d with model := { d.model with store := d.model.store.updateLedger db applied } }
  | object {d : Deployed backend} {node : NodeId} {boot : Nat} {replicas : DatabaseId → Database.Replica}
      {action : Store.Action} {store : Store} :
      d.model.nodes node = .running boot replicas → Store.Next d.model.store action store →
      Moves d (.object node action) { d with model := { d.model with store } }
  | crash {d : Deployed backend} {node : NodeId} {boot : Nat} {replicas : DatabaseId → Database.Replica} :
      d.model.nodes node = .running boot replicas →
      Moves d (.crash node)
        { model := { d.model with nodes := update d.model.nodes node (.stopped boot) }
          seats := update d.seats node (fun _ => Seat.fresh)
          cuts := update d.cuts node (fun _ => .idle) }
  | restart {d : Deployed backend} {node : NodeId} {boot : Nat} :
      d.model.nodes node = .stopped boot →
      Moves d (.restart node)
        { d with model :=
            { d.model with nodes := update d.model.nodes node (.running (boot + 1) (fun _ => Database.freshReplica)) } }

/-- The deployed RTDB as a machine: it starts as the model starts, with every seat fresh and every cut idle. -/
def production (backend : Backend Value) : Machine (Deployed backend) (Step backend) where
  initial d := (machine backend).initial d.model ∧ (∀ node db, d.seats node db = Seat.fresh) ∧
    ∀ node db, d.cuts node db = .idle
  next := Moves

/-- **Production realizes the model**, arm by arm: each production step is the model step its arm names, and the seat
and cut steps, which the model does not see, are its `idle`. -/
theorem realizes (backend : Backend Value) : Realizes (production backend) backend Deployed.model where
  initial _ start := start.1
  step moved := by
    change Moves _ _ _ at moved
    cases moved with
    | keeper next consumed => exact ⟨_, Next.log next consumed⟩
    | seat _ => exact ⟨.idle, Next.idle _⟩
    | cut _ _ => exact ⟨.idle, Next.idle _⟩
    | writer live allows bound _ => exact ⟨_, Next.replica live allows bound⟩
    | ledger live allows applied ready => exact ⟨_, Next.ledger live allows applied ready⟩
    | object live stored => exact ⟨_, Next.object live stored⟩
    | crash live => exact ⟨_, Next.crash live⟩
    | restart stopped => exact ⟨_, Next.restart stopped⟩

/-- The `Run` Bijection takes (`RTDBSubstrate.run`), built from a run of production steps. -/
noncomputable def productionRun {backend : Backend Value} (run : Run (production backend)) : Run (machine backend) :=
  realizedRun (realizes backend) run

theorem productionRun_state {backend : Backend Value} (run : Run (production backend)) (time : Nat) :
    (productionRun run).state time = (run.state time).model := rfl

/-- Every model invariant holds of the production run at every instant. -/
theorem production_invariant {backend : Backend Value} (run : Run (production backend))
    (holds : State backend → Prop) (initial : ∀ s, (machine backend).initial s → holds s)
    (preserved : ∀ {s a t}, holds s → Next s a t → holds t) (time : Nat) : holds (run.state time).model :=
  deployed_invariant (realizes backend) run holds initial preserved time

/-! ## What only production holds -/

theorem applyCommand_nodes {backend : Backend Value} (s : State backend) (db : DatabaseId) (node : NodeId)
    (boot : Nat) (replicas : DatabaseId → Database.Replica) (command : Database.Command) :
    (s.applyCommand db ⟨node, boot⟩ replicas command).nodes =
      update s.nodes node (.running boot (update replicas db (command.step (replicas db) s.nextProposal).1)) :=
  rfl

/-- A stopped process holds no seat state: every seat of a stopped node is fresh. -/
def Quiet {backend : Backend Value} (d : Deployed backend) : Prop :=
  ∀ node boot, d.model.nodes node = .stopped boot → ∀ db, d.seats node db = Seat.fresh

theorem quiet_step {backend : Backend Value} {d e : Deployed backend} {a : Step backend} (quiet : Quiet d)
    (moved : Moves d a e) : Quiet e := by
  intro node boot stopped db
  cases moved with
  | keeper _ _ => exact quiet node boot stopped db
  | @seat node' _ _ live =>
    dsimp only at stopped ⊢
    obtain ⟨_, _, running⟩ := live
    by_cases same : node = node'
    · rw [same, running] at stopped
      cases stopped
    · rw [update_elsewhere _ same]
      exact quiet node boot stopped db
  | cut _ _ => exact quiet node boot stopped db
  | @writer _ node' _ _ _ _ _ _ _ =>
    dsimp only at stopped ⊢
    rw [applyCommand_nodes] at stopped
    by_cases same : node = node'
    · rw [same, update_at] at stopped
      cases stopped
    · rw [update_elsewhere _ same] at stopped
      exact quiet node boot stopped db
  | ledger _ _ _ _ => exact quiet node boot stopped db
  | object _ _ => exact quiet node boot stopped db
  | @crash node' _ _ _ =>
    dsimp only at stopped ⊢
    by_cases same : node = node'
    · simp [same]
    · rw [update_elsewhere _ same] at stopped
      rw [update_elsewhere _ same]
      exact quiet node boot stopped db
  | @restart node' _ _ =>
    dsimp only at stopped ⊢
    by_cases same : node = node'
    · rw [same, update_at] at stopped
      cases stopped
    · rw [update_elsewhere _ same] at stopped
      exact quiet node boot stopped db

theorem quiet {backend : Backend Value} (run : Run (production backend)) (time : Nat) : Quiet (run.state time) := by
  refine Run.invariant run Quiet ?_ (fun q moved => quiet_step q moved) time
  intro d start node _ _ db
  exact start.2.1 node db

/-- **A seat serves only on a running process**: after a crash no writer of the lost process is seated. -/
theorem serving_running {backend : Backend Value} (run : Run (production backend)) (time : Nat) {node : NodeId}
    {db : DatabaseId} {epoch : Nat} (serving : ((run.state time).seats node db).serving = some epoch) :
    ∃ boot replicas, (run.state time).model.nodes node = .running boot replicas := by
  cases h : (run.state time).model.nodes node with
  | running boot replicas => exact ⟨boot, replicas, rfl⟩
  | stopped boot =>
    rw [quiet run time node boot h db] at serving
    simp [Seat.fresh] at serving

/-! ## Fault controls: the production guards are not vacuous -/

/-- A submission the seat does not serve is no production step. -/
theorem unseated_submit_refused {backend : Backend Value} {d e : Deployed backend} {db : DatabaseId} {node : NodeId}
    {basis : Nat} {digest : Core.Digest} {rest : List Core.Digest} {burst : RTDB.Writer.Session.Burst}
    (unseated : (d.seats node db).serving = none) :
    ¬ Moves d (.writer db node (.submit basis digest rest burst)) e := by
  intro moved
  cases moved with
  | writer _ _ _ seated =>
    obtain ⟨epoch, serving⟩ := seated basis digest rest burst rfl
    rw [unseated] at serving
    cases serving

/-- A cut in flight does not begin again: `cut_next` refuses the begin outside an idle slot. -/
theorem begin_in_flight_refused {backend : Backend Value} {d e : Deployed backend} {node : NodeId}
    {db : DatabaseId} (busy : d.cuts node db ≠ .idle) : ¬ Moves d (.cut node db .begin) e := by
  intro moved
  cases moved with
  | cut _ stepped => exact busy ((RTDB.Writer.CutAdmission.begin_iff_idle _).1 (by simp [stepped]))

#print axioms realizes
#print axioms serving_running

end RTDB.System.Compose.ProductionSteps
