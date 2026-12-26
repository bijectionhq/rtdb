import RTDB.Link.Generated
import RTDB.Writer.SessionClaim

namespace RTDB.Link.claim_step

open RTDB.Writer

theorem link_crosses (start stop edge : Int) : crosses start stop edge ↔ SessionClaim.crosses start stop edge := by
  simp [crosses, SessionClaim.crosses]

theorem link_boundary (start stop : Int) (v : SessionClaim.Version) :
    boundary start stop v.validFrom v.validTo ↔ SessionClaim.boundary start stop v := by
  simp [boundary, crosses, SessionClaim.boundary, SessionClaim.crosses]

/-- How a stored version states when it was written: by its position where it has one. -/
def stamp : Option Nat → Int → Nat ⊕ Int
  | some place, _ => .inl place
  | none, time => .inr time

theorem link_later (position : Nat) (time : Int) (written : Option Nat) (writtenAt : Int)
    (key : Option Int) (validFrom validTo : Int) :
    later position time written writtenAt ↔
      SessionClaim.later position time ⟨key, stamp written writtenAt, validFrom, validTo⟩ := by
  cases written <;> simp [later, stamp, SessionClaim.later]

theorem link_resolution_spec (digest single empty : Bool) :
    resolution_spec digest single empty ↔ SessionClaim.resolution digest single empty := by
  cases digest <;> cases single <;> cases empty <;> simp [resolution_spec, SessionClaim.resolution]

theorem link_vacant_spec (validation session missed : Bool) :
    vacant_spec validation session missed ↔ SessionClaim.vacant validation session missed := by
  cases validation <;> cases session <;> cases missed <;> simp [vacant_spec, SessionClaim.vacant]

#print axioms link_resolution_spec
#print axioms link_vacant_spec
#print axioms link_crosses
#print axioms link_boundary
#print axioms link_later

end RTDB.Link.claim_step
