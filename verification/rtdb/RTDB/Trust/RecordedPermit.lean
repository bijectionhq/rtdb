import Std

set_option autoImplicit false

/-!
# Opening a recorded write permit

Structural evidence identifies the issuer of a write.
A reader using that evidence for a particular cell must also establish realm membership.
Neither judgment grants a new write.
-/

namespace RTDB.Trust.RecordedPermit

def subject (blank nul : Bool) : Prop := blank = false ∧ nul = false

def issuer (web host userInfo query fragment : Bool) : Prop :=
  web = true ∧ host = true ∧ userInfo = false ∧ query = false ∧ fragment = false

/-- Local accounts and keys name a cell. An issued subject carries no local binding. -/
def inRealm (valid : Bool) (home : Option Bool) : Prop :=
  valid = true ∧ home ≠ some false

inductive Origin where
  | configured (key valid : Bool)
  | chain (valid : Bool)
  | named (blank nul : Bool)

def supported (version : Nat) (unidentified : Bool) (origin : Origin) : Prop :=
  version = 1 ∧ unidentified = false ∧
    match origin with
    | .configured key valid => valid = true ∧ key = false
    | .chain valid => valid = true
    | .named blank nul => subject blank nul

theorem a_key_requires_a_chain_in_its_own_cell (version : Nat) (missing configured here : Bool) :
    (supported version missing (if configured then .configured true true else .chain true) ∧
      inRealm true (some here)) ↔
    version = 1 ∧ missing = false ∧ configured = false ∧ here = true := by
  cases configured <;> cases here <;> simp [supported, inRealm]

theorem a_named_account_requires_a_subject (version : Nat) (missing blank nul : Bool)
    (recorded : supported version missing (.named blank nul)) :
    blank = false ∧ nul = false :=
  recorded.2.2

theorem an_issued_identity_has_a_host_and_no_user_info (web host userInfo query fragment blank nul : Bool)
    (origin : issuer web host userInfo query fragment) (name : subject blank nul) :
    host = true ∧ userInfo = false ∧ blank = false ∧ nul = false :=
  ⟨origin.2.1, origin.2.2.1, name⟩

end RTDB.Trust.RecordedPermit
