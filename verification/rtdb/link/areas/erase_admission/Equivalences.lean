import RTDB.Link.Generated
import RTDB.Writer.EraseAdmission

namespace RTDB.Link.erase_admission

open RTDB.Writer

theorem link_is_leg_live_spec (expiry grant : Option Int) :
    is_leg_live_spec expiry grant ↔ EraseAdmission.legLive expiry grant := by
  cases expiry <;> cases grant <;> simp [is_leg_live_spec, EraseAdmission.legLive]

theorem link_runs_from_spec (request : Option Int) (commit : Int) :
    runs_from_spec request commit = EraseAdmission.origin request commit := by
  cases request with
  | none => simp [runs_from_spec, EraseAdmission.origin]
  | some start =>
    simp only [runs_from_spec, EraseAdmission.origin, Option.getD]
    split <;> omega

theorem link_agrees_spec (decision ceiling assigned witness : Int) :
    agrees_spec decision ceiling assigned witness ↔ EraseAdmission.witnessed decision ceiling assigned witness := by
  unfold agrees_spec EraseAdmission.witnessed
  omega

private theorem if_lt_eq_min (a b : Int) : (if a < b then a else b) = min a b := by
  rw [Int.min_def]
  split <;> split <;> omega

private theorem if_lt_eq_max (a b : Int) : (if a < b then b else a) = max a b := by
  rw [Int.max_def]
  split <;> split <;> omega

private theorem min_self_eq (a : Int) : min a a = a := by
  rw [Int.min_def]
  split <;> omega

private theorem min_comm_eq (a b : Int) : min a b = min b a := by
  rw [Int.min_def, Int.min_def]
  split <;> split <;> omega

private theorem min_assoc_eq (a b c : Int) : min (min a b) c = min a (min b c) := by
  by_cases h1 : a ≤ b <;> by_cases h2 : b ≤ c <;> by_cases h3 : a ≤ c <;>
    simp [Int.min_def, h1, h2, h3] <;> omega

theorem link_resolution_deadline_spec (commit legal : Int) (family first : Option Int) :
    resolution_deadline_spec commit legal family first = EraseAdmission.resolutionDeadline commit legal family first := by
  cases family with
  | none =>
    cases first with
    | none =>
      simp only [resolution_deadline_spec, EraseAdmission.resolutionDeadline, Option.getD,
        if_lt_eq_max, min_self_eq]
    | some prior =>
      simp only [resolution_deadline_spec, EraseAdmission.resolutionDeadline, Option.getD,
        if_lt_eq_min, if_lt_eq_max]
      rw [min_comm_eq prior legal, ← min_assoc_eq, min_self_eq]
  | some issued =>
    cases first with
    | none =>
      simp only [resolution_deadline_spec, EraseAdmission.resolutionDeadline, Option.getD,
        if_lt_eq_min, if_lt_eq_max]
      rw [min_comm_eq issued legal, ← min_assoc_eq, min_self_eq]
    | some prior =>
      simp only [resolution_deadline_spec, EraseAdmission.resolutionDeadline, Option.getD,
        if_lt_eq_min, if_lt_eq_max]
      rw [min_comm_eq prior (min issued legal), min_comm_eq issued legal, min_assoc_eq]

theorem link_keep_copy_spec {E : Type} [Nonempty E] (answer : Except E Bool) :
    keep_copy_spec answer = EraseAdmission.retainCopy answer := by
  cases answer with
  | error => rfl
  | ok erased => cases erased <;> simp [keep_copy_spec, EraseAdmission.retainCopy]

theorem link_single_step {T : Type} [Nonempty T] (first : Option T) (another : Bool) :
    single_step first another = EraseAdmission.uniqueStep first another := by
  cases another <;> simp [single_step, EraseAdmission.uniqueStep]

theorem link_copies_match_spec (puts copies : Nat) :
    copies_match_spec puts copies ↔ EraseAdmission.counted puts copies := by
  simp [copies_match_spec, EraseAdmission.counted]

theorem link_same_order (canonical slot fingerprint : Bool) :
    same_order canonical slot fingerprint ↔ EraseAdmission.sameOrder canonical slot fingerprint := by
  cases canonical <;> cases slot <;> cases fingerprint <;> simp [same_order, EraseAdmission.sameOrder]

theorem link_names_member_spec (member database : Vector UInt8 16) :
    names_member_spec member database ↔ EraseAdmission.localMember member.toList database.toList := by
  simp [names_member_spec, EraseAdmission.localMember]

theorem link_in_namespace_spec (ns : Option (Vector UInt8 32)) (expected : Vector UInt8 32) :
    in_namespace_spec ns expected ↔ EraseAdmission.inNamespace (ns.map Vector.toList) expected.toList := by
  cases ns <;> simp [in_namespace_spec, EraseAdmission.inNamespace]

theorem link_replay_receipt_spec {T : Type} [Nonempty T] (same : Bool) (receipt : T) :
    replay_receipt_spec same receipt = EraseAdmission.replayReceipt same receipt := by
  cases same <;> simp [replay_receipt_spec, EraseAdmission.replayReceipt]

theorem link_unique_resolution (duplicate ordered : Bool) :
    unique_resolution duplicate ordered ↔ EraseAdmission.uniqueResolution duplicate ordered := by
  cases duplicate <;> cases ordered <;> simp [unique_resolution, EraseAdmission.uniqueResolution]

theorem link_resolution_receipt (canonical slot fingerprint applied adapter : Bool) (start commit : Int) :
    resolution_receipt canonical slot fingerprint applied adapter start commit ↔
      EraseAdmission.resolutionReceipt canonical slot fingerprint applied adapter start commit := by
  cases adapter <;> simp [resolution_receipt, EraseAdmission.resolutionReceipt, EraseAdmission.sameOrder, and_assoc]

theorem link_resolution_metadata (edits floors : Bool) (settlement : Option Bool) :
    resolution_metadata edits floors settlement ↔ EraseAdmission.resolutionMetadata edits floors settlement := by
  cases settlement with
  | none => cases edits <;> cases floors <;> simp [resolution_metadata, EraseAdmission.resolutionMetadata]
  | some release =>
    cases release <;> cases edits <;> cases floors <;> simp [resolution_metadata, EraseAdmission.resolutionMetadata]

theorem link_takes_models (part : Nat) :
    takes_models part ↔ EraseAdmission.takesModels part := by
  simp [takes_models, EraseAdmission.takesModels]

#print axioms link_names_member_spec
#print axioms link_in_namespace_spec
#print axioms link_replay_receipt_spec
#print axioms link_unique_resolution
#print axioms link_resolution_receipt
#print axioms link_resolution_metadata
#print axioms link_takes_models
#print axioms EraseAdmission.retry_keeps_the_member_and_receipt
#print axioms EraseAdmission.resolution_confines_the_staging_edit
#print axioms link_keep_copy_spec
#print axioms link_single_step
#print axioms link_copies_match_spec
#print axioms link_same_order
#print axioms EraseAdmission.a_kept_copy_has_all_its_answers
#print axioms EraseAdmission.one_preparation_for_the_order
#print axioms link_resolution_deadline_spec
#print axioms link_agrees_spec
#print axioms link_is_leg_live_spec
#print axioms link_runs_from_spec

end RTDB.Link.erase_admission
