import Logkeeper.SuccessorCut

set_option autoImplicit false

/-!
# RTDB's side of Logkeeper's successor-cut contract

Logkeeper's `SuccessorCut.RtdbContract` asks two clauses of RTDB when it replaces a writer:
`onlySeal`, every replacement goes through `Heads::seal`, and `heldBound`, a recovery seal passed
to `Heads::seal` ends at or after the highest end RTDB recorded as acknowledged.

**Routes.** RTDB constructs no cut. Logkeeper's fence, recovery and repair are
`pub(in crate::log)`, and RTDB reaches a writer replacement only through
`DatabaseLog::{seal, seal_hot_at, recover_hot_at}` (`rust/crates/log/src/database_scope.rs`), each of
which calls `ScopedHeads::seal` (`scoped_head.rs`) and so Logkeeper's `Heads::seal`. No RTDB crate
builds `SegRequest::Repair` or `SegRequest::Fence` (only the simulated keeper in
`log/src/memory.rs` dispatches them). `Route` lists exactly those three entry points, so every
route enters through the seal (`onlySeal`).

**The held seal.** Only `recover_hot_at` passes a recovery seal, and its only caller is the
quarantine path (`cell/src/lifecycle/seats/quarantine.rs`, `install_quarantine_successor`), whose
held seal is the keeper's seal the withdrawn writer reported with its equivocation
(`writer/src/pipeline/quarantine.rs`, `quarantine_writer`). The writer reports that held seal only
when the end it acknowledged before withdrawing lies at or before the sent batch's `previous_last`
(`writer/src/pipeline/quarantine/bound.rs` `bounds`, linked to `reportsHeld`), and a withdrawn
writer acknowledges nothing more (`Final`), so `writerBound` proves `WriterBound` from the report.
The quarantine path refuses a held seal ending before the sent batch's `previous_last`
(`cell/src/lifecycle/quarantine_bound.rs` `reaches_acknowledged`, linked to `reachesAcknowledged`).
Together they give `heldBound`. Verus area `quarantine_bound` checks both functions and their
composition; link area `quarantine_bound` proves them equal to the Lean definitions.

The direction is Logkeeper's: a held seal ending *before* the acknowledged end becomes the cut and
loses acknowledged appends (`Logkeeper.SuccessorCut.heldBound_needed`).
-/

namespace RTDB.System.SuccessorCut

open _root_.Logkeeper.SuccessorCut

/-- RTDB's entry points that replace a writer. -/
inductive Route where
  /-- `DatabaseLog::seal`. -/
  | seal
  /-- `DatabaseLog::seal_hot_at`, the hand-off wake (`seats/wake.rs`). -/
  | sealHotAt
  /-- `DatabaseLog::recover_hot_at` with the held seal ending at `held`, the quarantine path. -/
  | recoverHotAt (held : Nat)
  deriving DecidableEq

/-- Every route calls `ScopedHeads::seal`, hence Logkeeper's `Heads::seal`. -/
def Route.entry : Route → Entry
  | _ => .seal

/-- The end of the recovery seal a route passes, if any. -/
def Route.held : Route → Option Nat
  | .recoverHotAt held => some held
  | _ => none

/-- `cell/src/lifecycle/quarantine_bound.rs` `reaches_acknowledged`: the held seal ends at or after
the sent batch's predecessor end. -/
def reachesAcknowledged (heldLast sentPrevious : Nat) : Bool :=
  decide (sentPrevious ≤ heldLast)

/-- The writer's premise: it acknowledged nothing past the predecessor end of the batch it sent
when the keeper answered equivocation. -/
def WriterBound (acked sentPrevious : Nat) : Prop :=
  acked ≤ sentPrevious

/-- `writer/src/pipeline/quarantine/bound.rs` `bounds`: the withdrawn writer reports the keeper's held
seal only when the end it acknowledged before withdrawing lies at or before the sent batch's
predecessor end. A writer with no acknowledged end reports none. -/
def reportsHeld (acknowledged : Option Nat) (sentPrevious : Nat) : Bool :=
  match acknowledged with
  | some held => decide (held ≤ sentPrevious)
  | none => false

/-- The writer's acknowledgements end with its withdrawal: every end `acked` it acknowledged is at
most the end `acknowledged` it held when it withdrew. Proved in Verus (area `retained_watch_ack`,
`final_acknowledgement`): `append.rs` `acknowledge_publication` moves the end only through
`stages/publish_order.rs` `Confirmed::acknowledge`, which advances it, never backwards, and only on
the writer the seat serves under the confirmed group's own epoch (`acknowledge_step`); the end only
advances along a run (`acked_monotone`) and stays put while the seat serves under no epoch of the
withdrawn writer (`acked_frozen`). The seat never serves the withdrawn epoch again: a writer starts
only through `seat/occupancy.rs` `SeatEpochs::occupy`, which admits an epoch only above every epoch
the seat served (`spent_stays`). The remaining premise is ownership: the withdrawal consumes the
withdrawn writer, so every writer served afterwards started by a later admitted attempt. -/
def Final (acked : Nat) (acknowledged : Option Nat) : Prop :=
  match acknowledged with
  | some held => acked ≤ held
  | none => True

/-- `WriterBound` from the writer's report: a writer that reported its held seal acknowledged
nothing past the sent batch's predecessor end. -/
theorem writerBound {acked sentPrevious : Nat} {acknowledged : Option Nat}
    (final : Final acked acknowledged) (reported : reportsHeld acknowledged sentPrevious = true) :
    WriterBound acked sentPrevious := by
  cases acknowledged with
  | none => simp [reportsHeld] at reported
  | some held =>
    simp only [reportsHeld, decide_eq_true_eq] at reported
    exact Nat.le_trans final reported

/-- The writer's report is not vacuous: past the sent predecessor end, or with no acknowledged end,
it reports no held seal. -/
theorem reportsHeld_refuses : reportsHeld (some 4) 3 = false ∧ reportsHeld none 3 = false := by
  decide

/-- What a route established before it reached the seal: on the quarantine path, the reported
sent batch whose predecessor end bounds the writer's acknowledgements and which the held seal
reaches. -/
def Admitted {M : Type} (r : Replacement M) : Route → Prop
  | .recoverHotAt held => ∃ sentPrevious,
      reachesAcknowledged held sentPrevious = true ∧ WriterBound r.acked sentPrevious
  | _ => True

/-- The quarantine route is admitted once the writer reported its held seal and the cell's check
passed. -/
theorem Admitted.ofReport {M : Type} {r : Replacement M} {held sentPrevious : Nat}
    {acknowledged : Option Nat} (final : Final r.acked acknowledged)
    (reported : reportsHeld acknowledged sentPrevious = true)
    (reaches : reachesAcknowledged held sentPrevious = true) : Admitted r (.recoverHotAt held) :=
  (⟨sentPrevious, reaches, writerBound final reported⟩ :
    ∃ sentPrevious, reachesAcknowledged held sentPrevious = true ∧ WriterBound r.acked sentPrevious)

/-- `RtdbContract.onlySeal`. -/
theorem onlySeal (route : Route) : route.entry = .seal := by
  cases route <;> rfl

/-- `RtdbContract.heldBound`. -/
theorem heldBound {M : Type} {r : Replacement M} {route : Route} (admitted : Admitted r route) :
    ∀ h, route.held = some h → r.acked ≤ h := by
  intro h held
  cases route with
  | seal => simp [Route.held] at held
  | sealHotAt => simp [Route.held] at held
  | recoverHotAt last =>
    simp only [Route.held, Option.some.injEq] at held
    subst held
    obtain ⟨sentPrevious, reaches, written⟩ := admitted
    exact Nat.le_trans written (of_decide_eq_true reaches)

/-- RTDB satisfies Logkeeper's contract on every admitted route. -/
theorem contract {M : Type} {r : Replacement M} {route : Route} (admitted : Admitted r route) :
    RtdbContract r route.held route.entry :=
  ⟨onlySeal route, heldBound admitted⟩

/-- With Logkeeper's seal obligations, every member an RTDB replacement repairs converges on one
end that loses no acknowledged append. -/
theorem converges {M : Type} {r : Replacement M} {route : Route}
    (lk : route.entry = .seal → SealObligations r route.held) (admitted : Admitted r route) :
    Converges r :=
  successor_converges lk (contract admitted)

/-- The quarantine check is not vacuous: a held seal ending before the sent batch's predecessor
end is refused. -/
theorem reachesAcknowledged_refuses : reachesAcknowledged 2 3 = false := by decide

end RTDB.System.SuccessorCut
