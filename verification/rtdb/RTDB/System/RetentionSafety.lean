import Logkeeper.Lease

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

The claim is the production one: `tx` `Receipts::expired` and the release check call `adapter_resolve::receipt_expired`,
which is `rtdb_value::lapse::lapsed` (`logkeeper_law::Lease::expire` at the folded floor) of the receipt's deadline armed
from its stamped time (`logkeeper_law::arm_deadline`, the arming of `logkeeper_law::Lease::grant`; until `tx` arms it
through `rtdb_value::lapse::arm`, the saturating `lapse::deadline` puts a refused arming at `Timestamp::MAX`, which only
a floor at the end of time passes, so it only holds longer). An erasing receipt's time is its `t_e`,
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

namespace Countermodels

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
