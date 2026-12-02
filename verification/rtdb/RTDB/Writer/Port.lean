import Std

namespace RTDB.Writer

inductive TenureKind where
  | writer | custody
  deriving Repr, DecidableEq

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

structure FencedLog where
  claimed : Claim → Prop
  effective : Nat → Nat → Nat → Prop
  acknowledged : Nat → Nat → Nat → Prop
  fenced : Nat → Nat → Nat → Prop
  headLin : Nat → Nat → Prop
  cover_bounds_earlier (claim : Claim) : claimed claim →
    ∀ owner epoch index, epoch < claim.epoch →
      (acknowledged owner epoch index → index ≤ claim.cover) ∧
      (effective owner epoch index → index ≤ claim.cover)
  after_cover (claim : Claim) : claimed claim →
    ∀ index, effective claim.owner claim.epoch index → claim.cover < index
  definite_fence {owner epoch index : Nat} :
    fenced owner epoch index → ¬ effective owner epoch index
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
