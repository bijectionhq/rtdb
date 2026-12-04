import RTDB.Core.Temporal.Ref

namespace RTDB.Query.ReadAdmission

open RTDB.Core.Temporal

variable {Key Value : Type}

structure ScanDomain (Key : Type) where
  basis : Basis
  meets : Key → Bool

def admittedErases (events : List (Event Key Value)) (scan : ScanDomain Key) : List (Event Key Value) :=
  events.filter fun event => event.op.isErase && event.time ≤ scan.basis.seen && scan.meets event.iid

theorem admitted_erase_iff (events : List (Event Key Value)) (scan : ScanDomain Key) (event : Event Key Value) :
    event ∈ admittedErases events scan ↔ event ∈ events ∧ event.op.isErase = true ∧
      event.time ≤ scan.basis.seen ∧ scan.meets event.iid = true := by
  simp [admittedErases, and_assoc]

theorem a_scan_omits_versions_covered_by_an_admitted_erase [DecidableEq Key]
    {events : List (Event Key Value)} {scan : ScanDomain Key} {marker version : Event Key Value}
    (admitted : marker ∈ admittedErases events scan) (ordinary : version.op.isErase = false)
    (covered : erases marker version = true) : version ∉ liveAdmitted events scan.basis := by
  intro visible
  obtain ⟨recorded, _, seen, _⟩ := (admitted_erase_iff events scan marker).mp admitted
  have kept := (live_admitted_ordinary_iff events scan.basis version ordinary).mp visible
  have unmasked := ((captured_non_erase_iff events scan.basis version ordinary).mp kept.1).2 marker recorded
  simp [admittedMask, seen, covered] at unmasked

end RTDB.Query.ReadAdmission
