import RTDB.Writer.Safety
import RTDB.Multi.Activation
import RTDB.Serve.Lease

namespace RTDB.Writer.Controls

open Session

private def beforeInstall : State := ⟨.install 1 4, 1, 4⟩

private def withoutInstall (s : State) (basis : Nat) : List Effect :=
  if s.applied = basis then [.append s.seen (basis + 1)] else []

theorem append_before_install :
    step beforeInstall (.submit 4) = (beforeInstall, []) ∧
      .append 1 5 ∈ withoutInstall beforeInstall 4 := by decide

private def beforeCatchUp : State := ⟨.install 1 4, 1, 3⟩

private def withoutCatchUp (cover : Nat) : List Effect := [.serve cover]

theorem serve_before_catchup :
    .serve 4 ∉ (step beforeCatchUp (.ledgerInstalled 1)).2 ∧
      .serve 4 ∈ withoutCatchUp 4 := by decide

private def waitingForApply : State := ⟨.writable 1 4, 1, 4⟩

private def withoutApply (through : Nat) : List Effect := [.ack through]

theorem ack_before_apply :
    .ack 5 ∉ (step waitingForApply (.readBack 1 5 true)).2 ∧
      .ack 5 ∈ withoutApply 5 := by decide

private def nextAtSeen (seen : Nat) : Option Nat := some seen

theorem claim_at_seen : nextEpoch 1 = some 2 ∧ ¬ ∀ e, nextAtSeen 1 = some e → 1 < e := by
  refine ⟨rfl, ?_⟩
  intro bad
  exact Nat.lt_irrefl _ (bad 1 rfl)

private def afterAnyFence (same whole : Bool) (applied basis : Nat) : Bool :=
  same && whole && decide (applied = basis)

theorem reappend_after_writer_fence :
    canRetake true true false 4 4 = false ∧ afterAnyFence true true 4 4 = true := by decide

private def publishWhileOpen (base : Nat) : Bool := decide (base = 4)

theorem publish_without_end :
    Multi.Activation.mayPublish .open 4 = false ∧ publishWhileOpen 4 = true := by decide

end RTDB.Writer.Controls
