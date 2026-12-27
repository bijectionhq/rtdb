import RTDB.Link.Generated
import Logkeeper.Catalog
import Logkeeper.Settlement

namespace RTDB.Link.logkeeper_law

open Logkeeper.Settlement

theorem link_claim_survives_loss (frontier position : Nat) :
    claim_survives_loss frontier position ↔
      Frontier.lossVerdict frontier (position, ()) = .decided (position, ()) := by
  by_cases h : position ≤ frontier <;> simp [claim_survives_loss, Frontier.lossVerdict, h]

theorem link_raises_spec (w : Writer Unit Nat) (lines : Lines Nat) (i : Nat) :
    raises_spec w.record.isSome (lines[i]? == some .revoked) (w.incidents.contains i) ↔
      Writer.raises w lines i = true := by
  simp [raises_spec, Writer.raises, and_assoc]

theorem link_witness_before (hi fence : Int) (margin : Nat) :
    witness_before (some hi) (fence - margin) ↔
      Logkeeper.Catalog.Credential.live Logkeeper.WitnessedTime.canon margin ⟨none, some hi⟩
        (Logkeeper.Lease.pendingAt fence : Logkeeper.Catalog.Credential.Credential Unit) = true := by
  rw [Logkeeper.Catalog.Credential.pendingAt_live_iff]
  simp only [witness_before]
  omega

theorem link_budget_admits_spec (held ask limit : Nat) :
    budget_admits_spec held ask limit ↔
      (Logkeeper.Budget.slots limit).admit held ask = true := by
  rw [Logkeeper.Budget.slots_admit_iff]
  unfold budget_admits_spec
  omega

end RTDB.Link.logkeeper_law
