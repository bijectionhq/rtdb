import Std
import RTDB.Core.History

namespace RTDB.Writer

inductive Guard where
  | none | quiet (ms : Nat)
  deriving Repr, DecidableEq

inductive Plan (Actor : Type) where
  | stay
  | claim (guard : Guard) (expect : Option Nat)
  | release (to : Option Actor) (retire : Bool)
  deriving Repr, DecidableEq

structure Claim where
  owner : Nat
  epoch : Nat
  cover : Nat

structure AppendAttempt where
  call : Nat
  owner : Nat
  epoch : Nat
  first : Nat

structure FencedLog where
  claimed : Claim → Prop
  opened : Claim → Prop
  effective : Nat → Nat → Nat → Prop
  acknowledged : Nat → Nat → Nat → Prop
  fenced : AppendAttempt → Prop
  appended : AppendAttempt → Nat → Prop
  headLin : Nat → Nat → Prop
  opening_is_claim (claim : Claim) : opened claim → claimed claim
  effective_has_opening {owner epoch index : Nat} : effective owner epoch index →
    ∃ cover, opened ⟨owner, epoch, cover⟩
  cover_bounds_earlier (claim : Claim) : claimed claim →
    ∀ owner epoch index, epoch < claim.epoch →
      (acknowledged owner epoch index → index ≤ claim.cover) ∧
      (effective owner epoch index → index ≤ claim.cover)
  after_cover (claim : Claim) : opened claim →
    ∀ index, effective claim.owner claim.epoch index → claim.cover < index
  appended_effective {attempt : AppendAttempt} {index : Nat} : appended attempt index →
    effective attempt.owner attempt.epoch index
  definite_fence {attempt : AppendAttempt} :
    fenced attempt → ∀ index, ¬ appended attempt index
  epochs_unique {a b epoch i j : Nat} : effective a epoch i → effective b epoch j → a = b
  head_covers_acks {invoked head : Nat} : headLin invoked head →
    ∀ owner epoch index, acknowledged owner epoch index → index ≤ invoked → index ≤ head

structure TerminalLog extends FencedLog where
  claimedGuarded : Claim → Guard → Prop
  ended : Nat → Prop
  quietHead : Claim → Nat → Prop
  guarded_claim_is_claim (claim : Claim) (guard : Guard) :
    claimedGuarded claim guard → claimed claim
  seal_exact (claim : Claim) : claimed claim →
    ∀ z, quietHead claim z → claim.cover = z
  end_terminal {z : Nat} : ended z → ∀ owner epoch index, effective owner epoch index → index ≤ z

end RTDB.Writer

namespace RTDB.Writer.Safety

theorem one_effective_tenure (log : FencedLog) {previous next oldEpoch newEpoch p q : Nat}
    (older : oldEpoch < newEpoch) (acked : log.acknowledged previous oldEpoch p)
    (effective : log.effective next newEpoch q) : p < q := by
  obtain ⟨cover, opened⟩ := log.effective_has_opening effective
  let claim : Claim := ⟨next, newEpoch, cover⟩
  have sealed := log.opening_is_claim claim opened
  exact Nat.lt_of_le_of_lt ((log.cover_bounds_earlier claim sealed previous oldEpoch p older).1 acked)
    (log.after_cover claim opened q effective)

theorem acks_survive_takeover (log : FencedLog) {claim : Claim} {owner epoch p : Nat}
    (sealed : log.claimed claim) (older : epoch < claim.epoch)
    (acked : log.acknowledged owner epoch p) : p ≤ claim.cover :=
  (log.cover_bounds_earlier claim sealed owner epoch p older).1 acked

end RTDB.Writer.Safety
