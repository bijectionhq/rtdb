import RTDB.Link.Generated
import RTDB.Erase.FamilyHead
import RTDB.System.RegionReturn

/-! `keys/src/family_head/recovery/witness/record_step.rs` `follows` and `exposed`, the contracts of `revision_follows` and
`exposure_step` in Verus area `witness_record`, are Lean `RTDB.Erase.FamilyHead.advance` and `registerExposure`. Lean keeps the
whole journal, and Rust the revision of its last attempt.

`published` and `declares`, the contracts of `publication_step` and `grant_step`, are the functions of the same names in Lean
`RTDB.System.RegionReturn`. -/

namespace RTDB.Link.witness_record

open RTDB.Erase.FamilyHead

/-- The revision of the last attempt. -/
def last : Journal → Option Nat
  | [] => none
  | _ :: rest => some (rest.length + 1)

theorem link_follows (journal : Journal) (attempt : Attempt) :
    follows (last journal) attempt.revision ↔ advance journal attempt true = some (journal ++ [attempt]) := by
  cases journal with
  | nil => simp [follows, last, advance]
  | cons first rest => simp [follows, last, advance]

/-- What the register holds after a step that is not refused. -/
def settled (observed : Attempt) : ExposureStep → Option Attempt
  | .Keep => some observed
  | .Move => some observed
  | .Refuse => none

theorem link_exposed (held observed : Attempt) :
    settled observed (exposed (decide (held = observed)) held.revision observed.revision) =
      registerExposure held observed := by
  unfold exposed registerExposure
  by_cases same : held = observed
  · simp [same, settled]
  · by_cases later : held.revision < observed.revision <;> simp [same, later, settled]

/-- The step of the model that a step of the witness is. -/
def publication : PublicationStep → RTDB.System.RegionReturn.Publication
  | .Publish => .publish
  | .Stale => .stale
  | .Lost => .lost

theorem link_published (lost : Bool) (latest : Option Nat) (next : Nat) :
    publication (published lost latest next) = RTDB.System.RegionReturn.published lost latest next := by
  cases lost with
  | true => simp [published, RTDB.System.RegionReturn.published, publication]
  | false =>
    cases latest with
    | none => simp [published, RTDB.System.RegionReturn.published, publication]
    | some latest =>
      by_cases before : latest < next <;>
        simp [published, RTDB.System.RegionReturn.published, publication, before]

theorem link_declares (unheld newest : Bool) :
    declares unheld newest ↔ RTDB.System.RegionReturn.declares unheld newest = true := by
  cases unheld <;> cases newest <;> simp [declares, RTDB.System.RegionReturn.declares]

#print axioms link_follows
#print axioms link_exposed
#print axioms link_published
#print axioms link_declares

end RTDB.Link.witness_record
