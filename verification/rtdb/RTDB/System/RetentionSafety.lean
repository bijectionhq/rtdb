import RTDB.Log.Contract
import Logkeeper.Lease
import RTDB.Reclaim.Kernel

set_option autoImplicit false

/-!
# RetentionSafety, derived: a stamped claim never lapses early

`spec/rtdb.allium` guarantee `RetentionSafety`: "A claim stops protecting only on a durable end record, a lease lapse
judged by a keeper-witnessed lower bound, or an attested declared loss." This module derives the lapse clause for a
claim armed from an erase's `t_e` (the RetentionSafety (receipts) row of the clock table). It is a corollary of catalog
laws and named premises only, with no shape unfolded and no induction of its own:

* **Lease** (the catalog composition WitnessedTime arming + Settlement end, `Logkeeper.Lease`): `grant_fence_sound`
  (the fence lies `retention` after every start the grant witness admits) and `expire_sound` (an end the fence decided
  is true of every span the judging witness admits).
* **WitnessedTime origin** (`Logkeeper.WitnessedTime.Stamp`): `ceiling_bounds` (a stamp's round began at or before its
  ceiling) and `ceiling_admitted` (the ceiling-only witness admits its own instant).
* **Premise X-7**, entering as `Bounds` hypotheses that RTDB discharges per verified round
  (`RTDB.System.Assumptions.keeper_round_bounds`, `aKeeperTime`): `WitnessIsALowerBound` for the judging round, the one
  RetentionSafety's `premises:` line names (`claim_never_lapses_before_its_retention`); and, for the reading from the
  stamp's round, `WitnessIsAnUpperBound` for that round (`stamped_claim_never_lapses_early`).

The receipt reader `Retained::at_floor` and staging release call `adapter_resolve::expired_deadline`.
It arms the stamped time through `rtdb_domain::lapse::arm` and keeps the deadline only when `rtdb_domain::lapse::lapsed` observes expiry at the folded floor.
These are `logkeeper_law::Lease::grant` and `Lease::expire`.
A refused arming never lapses.
An erasing receipt's time is its `t_e`,
a Logkeeper `Stamp` at its round's ceiling; any other witnessed grant's time is at or above that ceiling (`above`).
No retained receipt lapses early, so no retry executes twice (R15). Only the late side, an origin an ordering sample
pushed above the ceiling, is unbounded, and that is liveness.

It replaces the per-path proof `RTDB.System.Assumptions.retention_armed_above_a_ceiling_never_lapses_early`, which
reached into `armSound` and `passedSound` directly. That statement, with the arming and the lapse as raw `arm` and
`passed`, follows through the Lease laws `grant_of_arm` and `expire_passed_ne` (the `example` below), so no strength is
lost.

Countermodels (`Countermodels`, each decided): every hypothesis is needed.
* `above` (the stamp gate): an origin below the stamp's ceiling lapses before `retention` has run.
* `stamped` (X-7, upper bound): a stamp's round that began after its ceiling lapses early.
* `judged` (X-7, lower bound): a judging floor ahead of true time lapses early.
* `granted`: a fence armed from the floor instead (`Logkeeper.Lease.Independence.floor_arm`).
* `ended`: an end on silence (`Logkeeper.Lease.Independence.silent_end`); no evidence never ends a lease
  (`Logkeeper.Lease.expire_none`).
-/

namespace RTDB.System.Guarantee_RetentionSafety

open Logkeeper.WitnessedTime

/-- **RetentionSafety, lapse clause.** A claim granted `retention` after its origin (a lease armed on the ceiling-only
witness at `origin`) and ended by a lapse a witness judged, ended no earlier in true time than `retention` after its
origin. The one premise is X-7's lower bound for the judging round (`judged`), as RetentionSafety's `premises:` line
names it: production judges at the folded floor, a floor-only witness, whose `Bounds` has no ceiling half. -/
theorem claim_never_lapses_before_its_retention {D : Type} [DecidableEq D]
    {w' : Witness} {b' e' origin : Int} {retention : Nat} {l : Logkeeper.Lease.Lease D} {x : D}
    (granted : Logkeeper.Lease.grant canon ⟨none, some origin⟩ retention = some l)
    (judged : canon.Bounds w' b' e') (ended : Logkeeper.Lease.expire canon x w' l ≠ l) :
    origin + retention ≤ e' := by
  have armed := Logkeeper.Lease.grant_fence_sound canon_laws (Stamp.ceiling_admitted origin) granted
  have lapsed := Logkeeper.Lease.expire_sound canon_laws judged ended
  omega

/-- **From the stamp's round (R15).** With the origin at or above an erase stamp's ceiling, the claim ended no earlier
than `retention` after the true start of the stamp's round. Beyond the guarantee's clause this reads X-7's upper bound
for the stamp's round (`stamped`, `WitnessedInstant.WitnessIsAnUpperBound`), which RetentionSafety's `premises:` line
does not name: it is the at-most-once reading of a retained receipt, not RetentionSafety's promise. -/
theorem stamped_claim_never_lapses_early {D : Type} [DecidableEq D]
    {w w' : Witness} {b e b' e' c origin : Int} {retention : Nat} {l : Logkeeper.Lease.Lease D} {x : D}
    (stamped : canon.Bounds w b e) (ceiling : w.ceiling = some c) (above : c ≤ origin)
    (granted : Logkeeper.Lease.grant canon ⟨none, some origin⟩ retention = some l)
    (judged : canon.Bounds w' b' e') (ended : Logkeeper.Lease.expire canon x w' l ≠ l) :
    b + retention ≤ e' := by
  have began := Stamp.ceiling_bounds stamped ceiling
  have held := claim_never_lapses_before_its_retention granted judged ended
  omega

/-- The replaced statement, over a raw arming and a raw lapse, is the derivation's instance. -/
example {w w' : Witness} {b e b' e' c origin x : Int} {retention : Nat}
    (stamped : canon.Bounds w b e) (ceiling : w.ceiling = some c) (above : c ≤ origin)
    (harm : canon.arm ⟨none, some origin⟩ retention = some x)
    (judged : canon.Bounds w' b' e') (hpassed : canon.passed w' x = true) : b + retention ≤ e' :=
  stamped_claim_never_lapses_early (D := Unit) stamped ceiling above (Logkeeper.Lease.grant_of_arm harm) judged
    (Logkeeper.Lease.expire_passed_ne canon () w' (Logkeeper.Lease.pendingAt x) hpassed
      (Logkeeper.Lease.pendingAt_line x))

/-! ## Terminal history

`LifecycleActs::seal_terminal` arms a positive hold at the sealing round's ceiling.
`Seats::retained_terminal_cut` checks the same recorded deadline and the sealed parent's restorable floor.
Both call `rtdb_domain::lapse` (shell `terminal-disposal`).
The disposer uses `retention_hold_step` (`link_hold_until`) through `Reclaim.Kernel.verdict`.
An admitted fork here means passing this gate, before the independent checks for an undone span and exact cut.
The gate orders the start of the fork's witness round, without promising when the child finishes.
-/

open RTDB.Reclaim.Kernel

/-- After looking up a held terminal head, a fork needs both an unexpired lease and a restorable cut.
A keeper round overlapping expiry retries even when the lower bound alone would keep the hold. -/
def retainedTerminalCut (w : Witness) (deadline : Int) (floor cut : Nat) : Prop :=
  canon.judge w deadline = .notYet ∧ floor ≤ cut

/-- The gate's two one-sided checks, in the order used by `retained_terminal_cut`. -/
theorem retainedTerminalCut_iff (lo hi deadline : Int) (floor cut : Nat) :
    retainedTerminalCut ⟨some lo, some hi⟩ deadline floor cut ↔
      canon.passed ⟨some lo, none⟩ deadline = false ∧
      canon.before ⟨none, some hi⟩ deadline = true ∧ floor ≤ cut := by
  rw [retainedTerminalCut, Ops.judge_notYet_iff, and_assoc, canon_passed, canon_before]
  simp only [← Bool.not_eq_true, Witness.passed_some, Witness.before_some]

/-- The sealed history check and the public disposer preflight use the same lapse test.
A stored retirement can resume separately, but cannot grant destruction without a tombstone. -/
theorem sealed_history_blocks_disposal {p : Evidence} {deadline : Int}
    (held : p.ending.kind = .dropped (some deadline)) (fresh : p.tombstone = false)
    (intact : p.lineageDestroyed = false) (live : canon.passed p.witness deadline = false) :
    retentionHoldActive p.ending p.tombstone p.lineageDestroyed p.witness = some deadline ∧
      (∀ d, verdict p ≠ .gone d) ∧
      (p.hasFinalRetirement = false → verdict p = .await (.retentionHeld deadline)) := by
  rw [canon_passed] at live
  refine ⟨by simp [retentionHoldActive, held, fresh, intact, live], ?_, ?_⟩
  · intro d grant
    have observed := (gone_only_with_certified_or_excused_evidence grant).2.2.1
    simp [fresh] at observed
  · intro pending
    apply a_held_database_awaits
    simp [witnessedHold, admitted, retentionHoldActive, held, fresh, pending, intact, live]

/-- A tombstone may outlive the witness that licensed it.
Trace `Gone` back to the releasing pass, including when a later pass has no witness.
Absent whole-lineage destruction, `Gone` comes no earlier than the promised retention after the sealing
round began, and strictly after the start of every fork round admitted on that same deadline.
`held` requires the disposer to receive the sealed deadline on pending passes only.
`honest` requires X-7 bounds only for earlier unadmitted passes whose witness reached the deadline. -/
theorem terminal_gone_after_retention {passes : Nat → Evidence}
    {sealWitness : Witness} {sealedAt sealedBy upper deadline now : Int} {retention : Nat}
    (sealed : canon.Bounds sealWitness sealedAt sealedBy) (ceiling : sealWitness.ceiling = some upper)
    (armed : canon.arm ⟨none, some upper⟩ retention = some deadline)
    (hrun : Run passes) (held : ∀ i, admitted (passes i) = false → (passes i).ending.kind = .dropped (some deadline))
    {k : Nat} {db : Db} (gone : verdict (passes k) = .gone db)
    (honest : ∀ i, i < k → admitted (passes i) = false → (passes i).witness.passed deadline = true →
      ∃ b e, canon.Bounds (passes i).witness b e ∧ e ≤ now) :
    (∃ j, j ≤ k ∧ (passes j).lineageDestroyed = true) ∨
      (deadline ≤ now ∧ sealedAt + retention ≤ now ∧
       ∀ (w : Witness) (b e : Int) (floor cut : Nat), canon.Bounds w b e →
         retainedTerminalCut w deadline floor cut → b < now) := by
  obtain ⟨j, hj, pending, destroyed | passed⟩ :=
    keys_are_destroyed_only_after_the_hold_lapses_on_witnessed_time hrun held k db gone
  · exact Or.inl ⟨j, Nat.le_of_lt hj, destroyed⟩
  obtain ⟨_, _, judged, finished⟩ := honest j hj pending passed
  have ended := Logkeeper.Lease.expire_passed_ne canon () (passes j).witness
    (Logkeeper.Lease.pendingAt deadline)
    (by rw [Logkeeper.Lease.pendingAt_fence, canon_passed]; exact passed)
    (Logkeeper.Lease.pendingAt_line deadline)
  have reached := Logkeeper.Lease.expire_sound canon_laws judged ended
  rw [Logkeeper.Lease.pendingAt_fence] at reached
  have elapsed := stamped_claim_never_lapses_early sealed ceiling (Int.le_refl upper)
    (Logkeeper.Lease.grant_of_arm armed) judged ended
  refine Or.inr ⟨Int.le_trans reached finished, Int.le_trans elapsed finished, ?_⟩
  intro w b e floor cut bounds admitted
  refine Int.lt_of_lt_of_le (Logkeeper.Lease.use_precedes_end canon_laws bounds (Int.le_refl b) ?_ judged ended) finished
  rw [Logkeeper.Lease.usable_pending_iff canon w (Logkeeper.Lease.pendingAt_line deadline),
    Logkeeper.Lease.pendingAt_fence]
  exact ((canon.judge_notYet_iff w deadline).mp admitted.1).2

namespace Countermodels

/-- At the deadline the sealed-read lapse check alone (`confirm_sealed_hold`) can still keep the hold.
Using that check alone to admit a fork would let the fork start at the very instant a disposer can authorize retirement. -/
theorem overlapping_floor_does_not_authorize_a_fork :
    canon.Bounds ⟨some 99, some 100⟩ 100 100 ∧ canon.passed ⟨some 99, none⟩ 100 = false ∧
      ¬ retainedTerminalCut ⟨some 99, some 100⟩ 100 5 5 ∧
      canon.Bounds ⟨some 100, none⟩ 100 100 ∧
      verdict (Controls.heldDrop ⟨some 100, none⟩) = .retire ⟨1, false, some none⟩ := by
  rw [retainedTerminalCut_iff, canon_bounds]
  decide

/-- Without `above`: a stamp at ceiling 10 over the instant 10, a claim armed for 3 from the origin 5 below it, and a
judging floor at 8 true of the instant 8. The claim lapses at 8, before 10 + 3. -/
theorem an_origin_below_the_ceiling_lapses_early :
    (⟨none, some 10⟩ : Witness).Bounds 10 10 ∧ ¬ ((10 : Int) ≤ 5) ∧
      Logkeeper.Lease.grant (D := Unit) canon ⟨none, some 5⟩ 3 = some ⟨8, .pending⟩ ∧
      (⟨some 8, none⟩ : Witness).Bounds 8 8 ∧
      Logkeeper.Lease.expire canon () ⟨some 8, none⟩ (⟨8, .pending⟩ : Logkeeper.Lease.Lease Unit) ≠ ⟨8, .pending⟩ ∧
      ¬ ((10 : Int) + 3 ≤ 8) := by
  decide

/-- Without `stamped` (X-7's upper bound): the stamp's round truly began at 12, after its ceiling 10. -/
theorem a_round_begun_after_its_ceiling_lapses_early :
    ¬ (⟨none, some 10⟩ : Witness).Bounds 12 12 ∧
      Logkeeper.Lease.grant (D := Unit) canon ⟨none, some 10⟩ 3 = some ⟨13, .pending⟩ ∧
      (⟨some 13, none⟩ : Witness).Bounds 13 13 ∧
      Logkeeper.Lease.expire canon () ⟨some 13, none⟩ (⟨13, .pending⟩ : Logkeeper.Lease.Lease Unit) ≠ ⟨13, .pending⟩ ∧
      ¬ ((12 : Int) + 3 ≤ 13) := by
  decide

/-- Without `judged` (X-7's lower bound): a judging floor at 20 while true time is 8. -/
theorem a_floor_ahead_of_true_time_lapses_early :
    (⟨none, some 10⟩ : Witness).Bounds 10 10 ∧
      Logkeeper.Lease.grant (D := Unit) canon ⟨none, some 10⟩ 3 = some ⟨13, .pending⟩ ∧
      ¬ (⟨some 20, none⟩ : Witness).Bounds 8 8 ∧
      Logkeeper.Lease.expire canon () ⟨some 20, none⟩ (⟨13, .pending⟩ : Logkeeper.Lease.Lease Unit) ≠ ⟨13, .pending⟩ ∧
      ¬ ((10 : Int) + 3 ≤ 8) := by
  decide

end Countermodels

end RTDB.System.Guarantee_RetentionSafety
