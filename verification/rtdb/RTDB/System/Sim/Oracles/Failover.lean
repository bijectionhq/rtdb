import RTDB.System.Sim.Oracle

set_option autoImplicit false

namespace RTDB.System.Sim

structure KeeperRelease where
  keeper : Nat
  stream : Nat
  epoch : Nat
  addressee : Option String
  sequence : Nat

structure ReplacementPromise where
  keeper : Nat
  stream : Nat
  boot : Nat
  previousEpoch : Nat
  claimant : String
  sequence : Nat
  lastActivityMicros : Nat
  localMicros : Nat
  configuredQuietMicros : Nat

structure ClaimObservations where
  releases : List KeeperRelease
  replacements : List ReplacementPromise

private def releasedTo (claim : ReplacementPromise) (release : KeeperRelease) : Prop :=
  release.keeper = claim.keeper ∧ release.stream = claim.stream ∧
  release.epoch = claim.previousEpoch ∧ release.sequence < claim.sequence ∧
  (release.addressee = none ∨ release.addressee = some claim.claimant)

private instance (claim : ReplacementPromise) (release : KeeperRelease) : Decidable (releasedTo claim release) := by
  unfold releasedTo
  infer_instance

private def sameKeeperClock (first second : ReplacementPromise) : Prop :=
  first.keeper = second.keeper ∧ first.stream = second.stream ∧ first.boot = second.boot

private def spaced (prior claim : ReplacementPromise) : Prop :=
  sameKeeperClock prior claim → prior.sequence < claim.sequence →
  prior.localMicros + claim.configuredQuietMicros ≤ claim.localMicros

private instance (prior claim : ReplacementPromise) : Decidable (spaced prior claim) := by
  unfold spaced sameKeeperClock
  infer_instance

private def quietAtKeeper (claim : ReplacementPromise) : Prop :=
  claim.lastActivityMicros + claim.configuredQuietMicros ≤ claim.localMicros

private instance (claim : ReplacementPromise) : Decidable (quietAtKeeper claim) := by
  unfold quietAtKeeper
  infer_instance

def failover : Oracle ClaimObservations where
  name := .failover
  Holds := fun trace => ∀ claim ∈ trace.replacements,
    (∃ release ∈ trace.releases, releasedTo claim release) ∨
    (quietAtKeeper claim ∧ ∀ prior ∈ trace.replacements, spaced prior claim)
  check := fun trace => trace.replacements.all fun claim =>
    (trace.releases.any fun release => decide (releasedTo claim release)) ||
    (decide (quietAtKeeper claim) && trace.replacements.all (fun prior => decide (spaced prior claim)))
  decides := by
    intro trace
    simp only [List.all_eq_true, List.any_eq_true, Bool.or_eq_true, Bool.and_eq_true, decide_eq_true_eq]
  antecedent := fun trace => !trace.replacements.isEmpty

private def early : ReplacementPromise := ⟨0, 7, 0, 2, "node-a", 4, 100, 110, 30⟩
private def directed : KeeperRelease := ⟨0, 7, 2, some "node-a", 3⟩

example : failover.check ⟨[], [{ early with localMicros := 130 }]⟩ = true := by decide
example : failover.check ⟨[directed], [early]⟩ = true := by decide
example : failover.check ⟨[{ directed with addressee := none }], [early]⟩ = true := by decide

theorem early_replacement_rejected : failover.check ⟨[], [early]⟩ = false := by decide

theorem misdirected_release_rejected : failover.check
    ⟨[{ directed with addressee := some "node-b" }], [early]⟩ = false := by decide

theorem quiet_replacements_respect_spacing : failover.check
    ⟨[], [{ early with localMicros := 130 },
          { early with previousEpoch := 3, sequence := 5, localMicros := 140 }]⟩ = false := by decide

example : failover.check
    ⟨[], [{ early with localMicros := 130 },
          { early with boot := 1, previousEpoch := 3, sequence := 5, lastActivityMicros := 0, localMicros := 30 }]⟩
    = true := by decide

end RTDB.System.Sim
