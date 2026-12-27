import RTDB.Link.Generated
import RTDB.Erase.FamilyHead
import RTDB.System.RegionReturn

/-! `dr-recovery/src/family_head/recovery/witness/record_step.rs` `follows` and `exposed`, the contracts of `revision_follows` and
`exposure_step` in Verus area `witness_record`, are Lean `RTDB.Erase.FamilyHead.advance` and `registerExposure`. Lean keeps the
whole journal, and Rust the revision of its last attempt.

`published` and `declares`, the contracts of `publication_step` and `grant_step`, are the functions of the same names in Lean
`RTDB.System.RegionReturn`. -/

namespace RTDB.Link.witness_record

open RTDB.Erase.FamilyHead

private def registrationOf : ShipmentStep → Registration
  | .insert => .Insert
  | .keep => .Keep
  | .repeated => .Repeated
  | .conflict => .Conflict

theorem link_registration_spec (fresh : Bool) (prior : Option Bool) :
    registration_spec fresh prior = registrationOf (shipmentStep fresh prior) := by
  cases fresh <;> rcases prior with _ | (_ | _) <;> simp [registration_spec, registrationOf, shipmentStep]

theorem link_bucket_family_matches_spec (domain founder : Bool) :
    bucket_family_matches_spec domain founder ↔ belongsToFamily domain founder := by
  simp [bucket_family_matches_spec, belongsToFamily]

#print axioms link_registration_spec
#print axioms link_bucket_family_matches_spec

theorem link_same_name_spec (held asked : List UInt8) :
    same_name_spec held asked ↔ identicalName held asked := by
  simp [same_name_spec, identicalName]

#print axioms link_same_name_spec

theorem link_put_landed (next : Nat) (read : Option (Nat × Bool)) :
    put_landed next read ↔ confirmsPut next read := by
  simp [put_landed, confirmsPut]

theorem link_same_exposure (cut region fence : Bool) :
    same_exposure cut region fence ↔ sameExposure cut region fence := by
  simp [same_exposure, sameExposure, and_assoc]

#print axioms link_put_landed
#print axioms link_same_exposure

theorem link_certifies_cut (sameDomain : Bool) (tenure : RTDB.System.RegionReturn.KeeperTenure)
    (requested cut : Nat) :
    certifies_cut sameDomain tenure.database requested (decide (tenure.base ≤ cut ∧ cut ≤ tenure.through)) ↔
      RTDB.System.RegionReturn.certifiesCut sameDomain tenure requested cut := by
  simp [certifies_cut, RTDB.System.RegionReturn.certifiesCut, Nat.lt_succ_iff, and_assoc]

#print axioms link_certifies_cut

/-- The revision of the last attempt. -/
def last : Journal → Option Nat
  | [] => none
  | _ :: rest => some (rest.length + 1)

theorem link_follows (journal : Journal) (attempt : Attempt) :
    follows (last journal) attempt.revision ↔ advance journal attempt true = some (journal ++ [attempt]) := by
  cases journal with
  | nil => simp [follows, last, advance]
  | cons first rest => simp [follows, last, advance]

theorem link_decided_spec (journal : Journal) (attempt : Attempt) :
    decided_spec (last journal) attempt.revision ↔ Decided journal attempt := by
  cases journal <;> simp [decided_spec, last, Decided] <;> omega

theorem link_winner_matches (journal : Journal) (attempt winner : Attempt)
    (positive : 0 < attempt.revision) (entry : journal[attempt.revision - 1]? = some winner) :
    winner_matches winner.revision attempt.revision (decide (winner = attempt)) ↔ Won journal attempt := by
  by_cases same : winner = attempt <;> simp [winner_matches, Won, positive, entry, same]

#print axioms link_winner_matches

theorem a_retry_recovers_the_same_winner (journal extension : Journal) (attempt : Attempt)
    (closed : decided_spec (last journal) attempt.revision) :
    Won (journal ++ extension) attempt ↔ Won journal attempt :=
  decided_outcome_is_final extension ((link_decided_spec journal attempt).mp closed)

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
#print axioms link_decided_spec
#print axioms a_retry_recovers_the_same_winner
#print axioms link_exposed
#print axioms link_published
#print axioms link_declares

theorem link_checked_barrier {B : Type} [Nonempty B] (same : Bool) (barrier : B) :
    checked_barrier same barrier = RTDB.System.RegionReturn.checkedBarrier same barrier := by
  cases same <;> simp [checked_barrier, RTDB.System.RegionReturn.checkedBarrier]

theorem link_replay_mark_spec {M : Type} [Nonempty M] (previous : Option (Bool × M)) :
    replay_mark_spec previous = RTDB.System.RegionReturn.replayMark previous := by
  rcases previous with _ | ⟨(_ | _), mark⟩ <;> simp [replay_mark_spec, RTDB.System.RegionReturn.replayMark]

#print axioms link_checked_barrier
#print axioms link_replay_mark_spec

end RTDB.Link.witness_record
