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
(`writer/src/pipeline/quarantine.rs`, `quarantine_writer`). The writer acknowledges only positions
it wrote before the batch it sent, so everything it acknowledged ends at or before that batch's
`previous_last`, and it withdraws on the equivocation before acknowledging anything else
(`WriterBound`, a premise of the writer). The quarantine path refuses a held seal ending before
the sent batch's `previous_last` (`reaches_acknowledged`, mirrored by `reachesAcknowledged`).
Together they give `heldBound`.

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

/-- `quarantine.rs` `reaches_acknowledged`: the held seal ends at or after the sent batch's
predecessor end. -/
def reachesAcknowledged (heldLast sentPrevious : Nat) : Bool :=
  decide (sentPrevious ≤ heldLast)

/-- The writer's premise: it acknowledged nothing past the predecessor end of the batch it sent
when the keeper answered equivocation. -/
def WriterBound (acked sentPrevious : Nat) : Prop :=
  acked ≤ sentPrevious

/-- What a route established before it reached the seal: on the quarantine path, the reported
sent batch whose predecessor end bounds the writer's acknowledgements and which the held seal
reaches. -/
def Admitted {M : Type} (r : Replacement M) : Route → Prop
  | .recoverHotAt held => ∃ sentPrevious,
      reachesAcknowledged held sentPrevious = true ∧ WriterBound r.acked sentPrevious
  | _ => True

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
