import RTDB.Link.Generated
import RTDB.Cell.ReceiptRace

namespace RTDB.Link.record_replace

open RTDB.Cell

theorem link_admitted (issued now skew through : Int) :
    admitted issued now skew through ↔ ReceiptRace.checks (Out := Unit) issued now skew through = none := by
  by_cases expired : issued ≤ through
  · have passed : ¬through < issued := by omega
    simp [admitted, ReceiptRace.checks, expired, passed]
  · have fresh : through < issued := by omega
    by_cases ahead : now + skew < issued
    · have late : ¬issued ≤ now + skew := by omega
      simp [admitted, ReceiptRace.checks, expired, fresh, ahead, late]
    · have timely : issued ≤ now + skew := by omega
      simp [admitted, ReceiptRace.checks, expired, fresh, ahead, timely]

#print axioms link_admitted

end RTDB.Link.record_replace
