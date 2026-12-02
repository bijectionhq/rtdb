import RTDB.Link.Generated
import RTDB.Multi.Activation
import RTDB.Serve.Lease

namespace RTDB.Link.activation

open RTDB.Multi.Activation RTDB.Serve.Lease

theorem link_at_inspected_head (inspected cover : Nat) :
    at_inspected_head inspected cover ↔ atInspectedHead inspected cover := Iff.rfl

theorem link_can_publish (authorized : Bool) (source base : Nat) :
    can_publish authorized source base ↔ canPublish authorized source base := by
  cases authorized <;> simp [can_publish, canPublish]

theorem link_fresh (requested now window : Nat) : fresh requested now window ↔ valid requested now window := by
  simp [fresh, valid]
  omega

theorem link_drained (observed now window rho : Nat) (validOrder : observed ≤ now) (validRate : rho < scale)
    (windowFit : window * (scale + rho) ≤ 2 ^ 128 - 1)
    (elapsedFits : (now - observed) * (scale - rho) ≤ 2 ^ 128 - 1) :
    drained observed now window rho ↔ drainElapsed observed now window rho := by
  have rate : rho < 1000000 := validRate
  have slow : ((1000000 - rho : Nat) : Int) = 1000000 - rho := Int.ofNat_sub (Nat.le_of_lt rate)
  have fast : ((1000000 + rho : Nat) : Int) = 1000000 + rho := by simp
  have windowProduct : ((window * (1000000 + rho) : Nat) : Int) =
      (window : Int) * (1000000 + rho) := by simp [fast]
  have elapsedProduct : (((now - observed) * (1000000 - rho) : Nat) : Int) =
      ((now : Int) - observed) * (1000000 - rho) := by
    simp [Int.ofNat_sub validOrder, slow]
  simp only [drained, drainElapsed, ← windowProduct, ← elapsedProduct, Int.ofNat_le]
  have windowBound : window * (1000000 + rho) ≤ 340282366920938463463374607431768211455 := windowFit
  have elapsedBound : (now - observed) * (1000000 - rho) ≤ 340282366920938463463374607431768211455 := elapsedFits
  simp [scale, validOrder, rate, windowBound, elapsedBound]

end RTDB.Link.activation
