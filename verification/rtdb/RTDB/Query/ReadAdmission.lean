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

def readsEnded (defaultTime includesExpired : Bool) : Bool :=
  !(defaultTime && !includesExpired)

def standingClaim (atCut ended : Bool) : Bool :=
  atCut && !ended

/-- All scans of a table contribute to its row claim, even scans with different point restrictions. -/
theorem standing_iff_all_current (atCut : Bool) (scans : List (Bool × Bool)) :
    standingClaim atCut (scans.any fun s => readsEnded s.1 s.2) = true ↔
      atCut = true ∧ ∀ s ∈ scans, s.1 = true ∧ s.2 = false := by
  simp [standingClaim, readsEnded, List.any_eq_false]

def declaredClaim (ownClaim sameTable providerKind sameName : Bool) (declared claimed : Nat) : Bool :=
  ownClaim && sameTable && providerKind && sameName && decide (declared = claimed)

/-- Matching a name on one table and a generation on another cannot admit a claim. -/
theorem claim_has_one_witness {D : Type} (declarations : List D) (ownClaim : Bool)
    (sameTable providerKind sameName : D → Bool) (generation : D → Nat) (claimed : Nat) :
    (declarations.any fun d => declaredClaim ownClaim (sameTable d) (providerKind d)
        (sameName d) (generation d) claimed) = true ↔
      ∃ d ∈ declarations, ownClaim = true ∧ sameTable d = true ∧ providerKind d = true ∧
        sameName d = true ∧ generation d = claimed := by
  simp [List.any_eq_true, declaredClaim, and_assoc]

end RTDB.Query.ReadAdmission
