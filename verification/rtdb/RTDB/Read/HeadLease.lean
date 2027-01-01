import RTDB.Log.Contract
import Logkeeper.ProtocolBasis
import Logkeeper.Ideal.Quorum
import RTDB.Read.Fresh

set_option autoImplicit false

/-!
# RTDB.Read.HeadLease

While a writer's head lease holds, its applied head covers every acknowledged commit, whoever acknowledged it.

A leased read sends no round, so nothing tells the writer that it was replaced. What stops a replacement from having
committed is time. An acknowledged append restarted the quiet window of a quorum of members, a successor's fence needs a
quorum, and the member in both does not admit it before its window has passed. The lease ends earlier than that, by the
rates of the two clocks (`Logkeeper.ProtocolBasis.headLeaseHoldsNs_excludes_silent_fence`).

`rust/crates/writer/src/pipeline/fresh.rs#SeatLifecycle::confirm_leased` asks
`rust/crates/writer/src/home_log.rs#LogSeat::led` for evidence before reading the applied position.
`rust/crates/writer/src/home_log_step.rs#leased` requires an open seat and the verdict of
`rust/crates/log/src/writer.rs#Writer::leads`, which delegates to Logkeeper.
`rust/crates/writer/src/pipeline/fresh/confirm_step.rs#leased` checks the database and returns the applied cut (Verus `fresh_cut`).

Instants are true time in nanoseconds.
The timing and fencing premises below belong to Logkeeper:

* `Held.clock` and `keeper`: X-5, the holder's clock and each acknowledging member's clock run within their rates, to
  within one tick (`coarsestTickNs`) at each of their two readings, and count suspension. It
  is accepted and not proved.
* `after`: the lease starts at a reading taken before the append is sent.
* `still`: a fenced member stores no append.
* `quiet` and `broken`: a member admits a fence of a live segment after its quiet window, or for the
  holder itself, which signs one only after it broke its own writer.
* `silenced` and `waited`: a declared loss names members that took no append after its evidence (X-4), and its End
  waits one quiet window after it (Logkeeper `TenureWait`).
-/

namespace RTDB.Read.HeadLease

open Logkeeper.ProtocolBasis Logkeeper.Ideal RTDB.Read.Fresh

variable {K : Type}

/-- A lease as the writer judges it: sent and judged at true instants, `elapsed` on its own clock. -/
structure Lease where
  sent : Nat
  judged : Nat
  elapsed : Nat
  quiet : Nat
  holder : Nat
  keeper : Nat

/-- The holder's elapsed time meets the lease bound at `judged`. -/
structure Held (lease : Lease) : Prop where
  clock : (lease.judged - lease.sent) * (rateScale - lease.holder) ≤
    (lease.elapsed + 2 * coarsestTickNs) * rateScale
  holds : headLeaseHoldsNs lease.elapsed lease.quiet lease.holder lease.keeper = true

/-- The segment's tenure ended at `took` for a successor: by a fence quorum, or by a declared loss. -/
inductive Ended (lease : Lease) (members : List K) (took : Nat) : Prop where
  | fenced (signed voted : K → Bool) (received admitted silence : K → Nat) (released : Nat)
      (append : Quorum members signed) (fence : Quorum members voted)
      (after : ∀ k, signed k = true → lease.sent ≤ received k)
      (still : ∀ k, signed k = true → voted k = true → received k ≤ admitted k)
      (keeper : ∀ k, signed k = true → received k ≤ admitted k →
        silence k * rateScale ≤ (admitted k - received k) * (rateScale + lease.keeper) +
          2 * coarsestTickNs * rateScale)
      (quiet : ∀ k, voted k = true →
        lease.quiet ≤ silence k + 1000 * keeperTimerUs ∨ released ≤ admitted k)
      (broken : lease.judged < released)
      (counted : ∀ k, voted k = true → admitted k ≤ took)
  | lost (evidence : Nat) (silenced : lease.sent ≤ evidence) (waited : evidence + lease.quiet ≤ took)

/-- A held lease is judged before any successor's tenure begins. -/
theorem Held.outlasts {lease : Lease} {members : List K} {took : Nat} (held : Held lease)
    (ended : Ended lease members took) : lease.judged < took := by
  rcases Nat.lt_or_ge lease.judged took with early | late
  · exact early
  · exfalso
    cases ended with
    | fenced signed voted received admitted silence released append fence after still keeper quiet broken counted =>
      obtain ⟨k, _, acknowledged, fences⟩ := quorum_intersect append fence
      have sentFirst := after k acknowledged
      have stored := still k acknowledged fences
      have inTime := counted k fences
      rcases quiet k fences with silent | own
      · have span : admitted k - received k ≤ lease.judged - lease.sent := by omega
        have bound := Nat.le_trans (keeper k acknowledged stored)
          (Nat.add_le_add_right (Nat.mul_le_mul_right (rateScale + lease.keeper) span) (2 * coarsestTickNs * rateScale))
        have before := headLeaseHoldsNs_excludes_silent_fence held.clock bound held.holds
        omega
      · omega
    | lost evidence silenced waited =>
      have bound : (lease.judged - lease.sent) * rateScale ≤
          (lease.judged - lease.sent) * (rateScale + lease.keeper) + 2 * coarsestTickNs * rateScale :=
        Nat.le_trans (Nat.mul_le_mul_left _ (Nat.le_add_right _ _)) (Nat.le_add_right _ _)
      have before := headLeaseHoldsNs_excludes_silent_fence held.clock bound held.holds
      omega

/-- Who acknowledged a position: a writer before this one, this writer, or one after it.
`earlier` is `RTDB.Writer.Safety.acks_survive_takeover`: a writer opens over every position acknowledged before it.
`own` is `RTDB.Writer.Safety.ack_only_committed_applied_own`: it acknowledges only what it applied. -/
inductive Source (lease : Lease) (members : List K) (opened : Nat) (applied : Nat → Nat) (ackTime position : Nat) :
    Prop where
  | earlier (covered : position ≤ opened)
  | own (covered : position ≤ applied ackTime)
  | later (took : Nat) (ended : Ended lease members took) (after : took ≤ ackTime)

/-- The head a leased read answers at covers every commit acknowledged before the read was invoked, across any
replacement of the writer. It is the hypothesis of `fresh_read_covers`, which a round's head meets by Logkeeper's
`t2i_fresh_read_covers_acks`. -/
theorem held_lease_covers {lease : Lease} {members : List K} {ackAt : Nat → Nat → Prop} {opened : Nat}
    {applied : Nat → Nat} {view : HeadObservation} (held : Held lease)
    (sources : ∀ ackTime position, ackAt ackTime position → Source lease members opened applied ackTime position)
    (opening : opened ≤ applied lease.judged) (grows : ∀ s t, s ≤ t → applied s ≤ applied t)
    (invoked : view.invoked ≤ lease.judged) (head : applied lease.judged ≤ view.head) :
    CoversAcks ackAt view := by
  intro ackTime position before acked
  have early : ackTime ≤ lease.judged := by omega
  cases sources ackTime position acked with
  | earlier covered => omega
  | own covered =>
    have grown := grows ackTime lease.judged early
    omega
  | later took ended after =>
    have outlasted := held.outlasts ended
    omega

/-- Control: a clock that runs at half speed and declares no error. The rule holds on its reading, and the only member
has already admitted a fence. -/
theorem an_undeclared_slow_clock_outlives_its_tenure :
    headLeaseHoldsNs 1000000 2100000 0 0 = true ∧
      Ended ⟨0, 2200000, 1000000, 2100000, 0, 0⟩ [()] 2100000 ∧
      ¬ Held ⟨0, 2200000, 1000000, 2100000, 0, 0⟩ := by
  have ended : Ended ⟨0, 2200000, 1000000, 2100000, 0, 0⟩ [()] 2100000 :=
    .fenced (fun _ => true) (fun _ => true) (fun _ => 0) (fun _ => 2100000) (fun _ => 2100000) 2200001
      (by unfold Quorum; decide) (by unfold Quorum; decide)
      (fun _ _ => Nat.le_refl 0) (fun _ _ _ => Nat.zero_le 2100000)
      (fun _ _ _ => show 2100000 * 1000000 ≤ (2100000 - 0) * (1000000 + 0) + 2 * 1000 * 1000000 by decide)
      (fun _ _ => .inl (show 2100000 ≤ 2100000 + 1000 * 1000 by decide))
      (show 2200000 < 2200001 by decide) (fun _ _ => Nat.le_refl 2100000)
  refine ⟨by decide, ended, fun held => ?_⟩
  have outlasted : 2200000 < 2100000 := held.outlasts ended
  exact absurd outlasted (by decide)

end RTDB.Read.HeadLease
