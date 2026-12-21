import RTDB.System.Compose.ClaimRefinement
import RTDB.System.Multi.ServingReservation

set_option autoImplicit false

namespace RTDB.System.Multi.NativeGrant

open Compose (DatabaseId SessionId NodeId)
open ServingAuthority (SeatGrant Current Eligible)
open _root_.Logkeeper

/-- A single observation of the held capability and the possibly narrowed
grant at this call. The boot is supplied by the owning process, the pool by
the segment DbRef, the epoch by the seat. No row survives withdrawal here. -/
structure Held where
  boot : Nat
  pool : Nat
  epoch : Nat
  grant : SeatGrant

abbrev ReadSeat := DatabaseId → NodeId → Option Held

variable {V : Type} {backend : Compose.Backend V} {s : Compose.State backend}
  {db : DatabaseId} {id : SessionId} {apps : DatabaseId → Compose.Database.Replica}
  {epoch cover proposal : Nat}

/-- The current seat is read once per call, never queried by a desired
epoch or boot. These are comparison coordinates of the caller. -/
def current (s : Compose.State backend) (pool : DatabaseId → Nat) (read : ReadSeat) : Current :=
  fun db id epoch =>
    match s.nodes id.node, read db id.node with
    | .running boot _, some seat =>
      if boot = id.boot ∧ seat.boot = boot ∧ seat.pool = pool db ∧ seat.epoch = epoch then
        some seat.grant
      else none
    | _, _ => none

theorem exact_scope (pool : DatabaseId → Nat) (read : ReadSeat)
    (running : s.nodes id.node = .running id.boot apps) :
    Eligible (current s pool read) db id epoch ↔
      ∃ r, read db id.node = some ⟨id.boot, pool db, epoch, .serving r⟩ ∧ r < epoch := by
  constructor
  · rintro ⟨r, delivered, fresh⟩
    refine ⟨r, ?_, fresh⟩
    unfold current at delivered
    rw [running] at delivered
    cases found : read db id.node with
    | none => rw [found] at delivered; contradiction
    | some seat =>
      rw [found] at delivered
      change (if id.boot = id.boot ∧ seat.boot = id.boot ∧ seat.pool = pool db ∧
        seat.epoch = epoch then some seat.grant else none) = some (.serving r) at delivered
      split at delivered
      next ok =>
        obtain ⟨_, boot, scoped, same⟩ := ok
        have grant := Option.some.inj delivered
        change some (Held.mk seat.boot seat.pool seat.epoch seat.grant) = _
        rw [boot, scoped, same, grant]
      · contradiction
  · rintro ⟨r, found, fresh⟩
    exact ⟨r, by simp [current, running, found], fresh⟩

/-- On an actual emitted append the proposal identifies the winning claim.
Annex writes may advance the register version. They preserve the writer
epoch to compare with the current seat independently of the caller. -/
theorem routed {W R X : Type} [DecidableEq W] {state : _root_.Logkeeper.Ideal.Sys Nat W R X}
    {turn : Compose.SuccessorClaim.Turn} {delivery : Compose.SuccessorClaim.Delivery}
    {segment key base claimTime sendTime pos : Nat} {writer : W} {guard : Writer.Guard}
    {target : DatabaseId} {issuer : SessionId} {requested : Nat} {digest : Core.Digest}
    (run : Compose.Run (Compose.machine backend))
    (won : Compose.SuccessorClaim.Won state turn delivery
      (Compose.emitted (run.state claimTime) (run.action claimTime))
      segment key writer db id guard epoch base proposal)
    (send : Compose.Request.mk target issuer (.append requested pos proposal digest) ∈
      Compose.emitted (run.state sendTime) (run.action sendTime))
    (ready : Compose.ControlEmission.Ready (run.state sendTime) target issuer apps
      requested cover proposal)
    (pool : DatabaseId → Nat) (read : ReadSeat) :
    claimTime < sendTime ∧ target = db ∧ issuer = id ∧ turn.seen.writerEpoch = some requested ∧
    (Eligible (current (run.state sendTime) pool read) target issuer requested ↔
      ∃ r, read db id.node = some ⟨id.boot, pool db, epoch, .serving r⟩ ∧ r < epoch) := by
  obtain ⟨earlier, rfl, rfl, rfl⟩ := won.append_origin run send
  refine ⟨earlier, rfl, rfl, ?_, exact_scope pool read ready.running⟩
  have first := (HeadAnnex.annex_writes_preserve_installation won.observed.first).2
  have second := (HeadAnnex.annex_writes_preserve_installation won.observed.second).2
  exact second.trans (first.trans (congrArg some won.version))

/-- The same transport and installed ledger can coexist with a stale seat,
wrong physical pool, superseding tenure, erasure wake or retirement. -/
theorem refused (pool : DatabaseId → Nat) (read : ReadSeat)
    (ready : Compose.ControlEmission.Ready s db id apps epoch cover proposal)
    (seat : Held) (found : read db id.node = some seat)
    (bad : seat.boot ≠ id.boot ∨ seat.pool ≠ pool db ∨ seat.epoch ≠ epoch ∨
      (∃ r, seat.grant = .erasureOnly r) ∨ epoch ≤ seat.grant.retired) :
    ¬ Eligible (current s pool read) db id epoch := by
  intro allowed
  obtain ⟨r, now, fresh⟩ := (exact_scope pool read ready.running).mp allowed
  have same := Option.some.inj (found.symm.trans now)
  subst seat
  simp [SeatGrant.retired, Nat.not_le.mpr fresh] at bad

/-- Consume the scoped sample at the ordinary writer window. The
occupant phase and installed ledger are still checked independently. -/
theorem admitted (pool : DatabaseId → Nat) (read : ReadSeat)
    (ready : Compose.ControlEmission.Ready s db id apps epoch cover proposal)
    (w : Schedule.W) (held : w.seatPhase epoch = .serving epoch)
    (retired : Nat) (fresh : retired < epoch)
    (found : read db id.node = some ⟨id.boot, pool db, epoch, .serving retired⟩) :
    (∃ ledger, s.store.ledgers db = some ledger ∧ Reclaim.Installed ledger.image epoch) ∧
    ∃ g, current s pool read db id epoch = some g ∧
      WriterOpening.ordinary (w.seatPhase epoch) g.admission g.retired epoch = true :=
  ServingAuthority.admitted ready w held
    ((exact_scope pool read ready.running).2 ⟨retired, found, fresh⟩)

end RTDB.System.Multi.NativeGrant
