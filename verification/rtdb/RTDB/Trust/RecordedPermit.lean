import Std

set_option autoImplicit false

/-!
# Opening a recorded write permit

Structural evidence identifies the issuer of a write.
A reader using that evidence for a particular cell must also establish realm membership.
Neither judgment grants a new write.
-/

namespace RTDB.Trust.RecordedPermit

def coordinates (sourceNil incarnationNil : Bool) : Prop :=
  sourceNil = false ∧ incarnationNil = false

def wholeAudience (members valid : Nat) : Prop :=
  0 < members ∧ valid ≤ members ∧ members - valid = 0

theorem an_invalid_selector_blocks_the_audience {members valid : Nat} (missing : valid < members) :
    ¬ wholeAudience members valid := by
  unfold wholeAudience
  omega

theorem an_admitted_audience_has_a_valid_selector {members valid : Nat}
    (admitted : wholeAudience members valid) : 0 < valid ∧ members = valid := by
  unfold wholeAudience at admitted
  omega

def subject (blank nul : Bool) : Prop := blank = false ∧ nul = false

def issuer (web host userInfo query fragment : Bool) : Prop :=
  web = true ∧ host = true ∧ userInfo = false ∧ query = false ∧ fragment = false

/-- Local accounts and keys name a cell. An issued subject carries no local binding. -/
def inRealm (valid : Bool) (home : Option Bool) : Prop :=
  valid = true ∧ home ≠ some false

def supported (version : Nat) (unidentified : Bool) : Prop :=
  version = 1 ∧ unidentified = false

/-- An actor of this cell cannot supply a missing authority coordinate or a missing identifier. -/
theorem an_actor_needs_every_coordinate (sourceNil incarnationNil : Bool) (version : Nat) (missing here : Bool) :
    (coordinates sourceNil incarnationNil ∧ supported version missing ∧ inRealm true (some here)) ↔
    sourceNil = false ∧ incarnationNil = false ∧ version = 1 ∧ missing = false ∧ here = true := by
  cases here <;> simp [coordinates, supported, inRealm, and_assoc]

theorem an_issued_identity_has_a_host_and_no_user_info (web host userInfo query fragment blank nul : Bool)
    (origin : issuer web host userInfo query fragment) (name : subject blank nul) :
    host = true ∧ userInfo = false ∧ blank = false ∧ nul = false :=
  ⟨origin.2.1, origin.2.2.1, name⟩

end RTDB.Trust.RecordedPermit
