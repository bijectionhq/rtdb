import RTDB.Link.Generated
import RTDB.Recovery.RootChain

/-! `counted` in Verus area `fold`, which `linked_is_counted` proves equal to the chain that `tx/src/replay/chain.rs`
`FrameChain` holds, is Lean `RTDB.Multi.RootChain.linkN`. The digest of a frame and the link stay parameters. -/

namespace RTDB.Link.root_chain

open RTDB.Multi.RootChain

theorem link_counted (seed : List UInt8) (step : List UInt8 → List UInt8 → List UInt8) (log : Int → List UInt8)
    (base : Nat) : ∀ count : Nat,
    counted seed step log (base : Int) count =
      linkN step (fun position => log (position : Int)) seed (base + 1) count
  | 0 => by
    unfold counted
    simp [linkN]
  | count + 1 => by
    have before := link_counted seed step log base count
    have less : asNatural (((count + 1 : Nat) : Int) - 1) = count := by
      rw [asNatural_of_nonneg _ (by omega)]
      omega
    have last : (base : Int) + ((count + 1 : Nat) : Int) = ((base + 1 + count : Nat) : Int) := by omega
    rw [linkN_add step _ count 1]
    unfold counted
    rw [ite_eq_right (by omega), less, last, before]
    rfl

#print axioms link_counted

end RTDB.Link.root_chain
