namespace RTDB.Cell.PeerOrder

inductive Check where
  | membership
  | deny
  | unavailable
  deriving DecidableEq

inductive Standing where
  | confirmed
  | absent
  | unread
  deriving DecidableEq

inductive Requirement where
  | certificate
  | record
  | forbidden
  deriving DecidableEq

def coordinator (designated : Option Bool) (shipping : Bool) : Check :=
  if designated = some true then .membership
  else if shipping ∧ designated = none then .unavailable else .deny

def observation : Option Bool → Standing
  | some true => .confirmed
  | some false => .absent
  | none => .unread

def permitted (need : Requirement) (result : Standing) : Prop :=
  need = .certificate ∨ (need = .record ∧ result = .confirmed)

theorem unread_only_serves_certificate (need : Requirement) :
    permitted need (observation none) ↔ need = .certificate := by
  simp [permitted, observation]

theorem image_requires_both_records (designated published : Option Bool) (shipping : Bool) :
    (coordinator designated shipping = .membership ∧ permitted .record (observation published)) ↔
      designated = some true ∧ published = some true := by
  cases designated with
  | none => cases shipping <;> simp [coordinator]
  | some d =>
    cases d <;> cases published with
    | none => simp [coordinator, permitted, observation]
    | some p => cases p <;> simp [coordinator, permitted, observation]

theorem only_missing_shipper_reports_unavailable (designated : Option Bool) (shipping : Bool) :
    coordinator designated shipping = .unavailable ↔ shipping ∧ designated = none := by
  cases designated with
  | none => cases shipping <;> decide
  | some d => cases d <;> cases shipping <;> decide

end RTDB.Cell.PeerOrder
