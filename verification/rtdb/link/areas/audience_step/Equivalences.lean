import RTDB.Link.Generated
import RTDB.Cell.FixedAudience

/-! `domain/src/audience_step.rs` `admitted`, the contract of `admits` in Verus area `audience_step`, is
`RTDB.Cell.FixedAudience.Access.admits`. -/

namespace RTDB.Link.audience_step

open RTDB.Cell

def admissionOf : FixedAudience.Access → Admission
  | .hidden => .NoOne
  | .unrestricted => .Everyone
  | .restricted _ _ => .Listed

/-- Whether the audience lists the proved member. Production asks this only of a restricted database. -/
def listedIn : FixedAudience.Access → Option FixedAudience.Member → Option Bool
  | .restricted audience _, some member => some (audience.contains member)
  | _, _ => none

theorem link_admitted (access : FixedAudience.Access) (member : Option FixedAudience.Member) :
    admitted (admissionOf access) (listedIn access member) ↔ access.admits member = true := by
  cases access <;> cases member <;>
    simp [admitted, admissionOf, listedIn, FixedAudience.Access.admits]

def ownOf : Option Bool → OwnAudience
  | none => .Closed
  | some true => .Admits
  | some false => .Refuses

def listenerOf : FixedAudience.Listener → ForkAudience
  | .child => .Admits
  | .parent => .AsksParent
  | .nobody => .Refuses

theorem link_fork_audience_spec (vote : Option Bool) (reserved : Bool) :
    fork_audience_spec (ownOf vote) reserved = listenerOf (FixedAudience.forkListener vote reserved) := by
  rcases vote with _ | (_ | _) <;> cases reserved <;> rfl

theorem link_reservation_pool_spec {P : Type} [Nonempty P] (source key : Bool) (pool : Option P) :
    reservation_pool_spec source key pool = FixedAudience.reservationPool source key pool := by
  cases source <;> cases key <;> rfl

#print axioms link_fork_audience_spec
#print axioms link_reservation_pool_spec
#print axioms link_admitted

theorem link_consented (child name receipt audience ceilings : Bool) :
    consented child name receipt audience ceilings ↔
      FixedAudience.samePublication child name receipt audience ceilings := by
  simp [consented, FixedAudience.samePublication, and_assoc, and_left_comm, and_comm]

theorem link_assigned (principal : Bool) (key : Option Bool) :
    assigned principal key ↔ FixedAudience.copyOwner principal key := by
  rcases key with _ | (_ | _) <;> simp [assigned, FixedAudience.copyOwner]

theorem link_live_observation (within lost : Bool) :
    live_observation within lost ↔ FixedAudience.liveObservation within lost := by
  cases lost <;> simp [live_observation, FixedAudience.liveObservation]

theorem link_allowed (live revoked : Bool) :
    allowed live revoked ↔ FixedAudience.copyAllowed live revoked := by
  cases revoked <;> simp [allowed, FixedAudience.copyAllowed]

#print axioms link_consented
#print axioms link_assigned
#print axioms link_live_observation
#print axioms link_allowed

end RTDB.Link.audience_step
