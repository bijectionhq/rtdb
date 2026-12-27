import RTDB.Link.Generated
import RTDB.Core.ClientWatch

namespace RTDB.Link.client_watch

/-- The mirror of a generated `WatchAdmission`. -/
def watchAdmissionOf : WatchAdmission → RTDB.Core.ClientWatch.WatchAdmission
  | .Answer => .answer
  | .Join => .join
  | .Register => .register

/-- The mirror of a generated `PrincipalStep`. -/
def principalStepOf : PrincipalStep → RTDB.Core.ClientWatch.PrincipalStep
  | .Keep => .keep
  | .Select => .select
  | .Refuse => .refuse

/-- The mirror of a generated `LaneUpkeep`. -/
def laneUpkeepOf : LaneUpkeep → RTDB.Core.ClientWatch.LaneUpkeep
  | .Keep => .keep
  | .Close => .close
  | .Rotate => .rotate

/-- The mirror of a generated `LaneAfterRelease`. -/
def laneAfterReleaseOf : LaneAfterRelease → RTDB.Core.ClientWatch.LaneAfterRelease
  | .Carries => .carries
  | .Idles => .idles
  | .Drained => .drained

/-- The mirror of a generated `LostRegistration`. -/
def lostRegistrationOf : LostRegistration → RTDB.Core.ClientWatch.LostRegistration
  | .Unrelated => .unrelated
  | .OldGone => .oldGone
  | .KeepOld => .keepOld
  | .Unplaced => .unplaced

/-- The mirror of a generated `RegistrationRole`. -/
def registrationRoleOf : RegistrationRole → RTDB.Core.ClientWatch.RegistrationRole
  | .Stale => .stale
  | .Leaving => .leaving
  | .Current => .current

/-- The mirror of a generated `ReplyForm`. -/
def replyFormOf : ReplyForm → RTDB.Core.ClientWatch.ReplyForm
  | .Subscribed => .subscribed
  | .Unsubscribed => .unsubscribed
  | .Refusal => .refusal
  | .Changed => .changed
  | .Rescan => .rescan
  | .OtherEvent => .otherEvent
  | .Unreadable => .unreadable

/-- The mirror of a generated `LeavingStep`. -/
def leavingStepOf : LeavingStep → RTDB.Core.ClientWatch.LeavingStep
  | .Stay => .stay
  | .Progress => .progress
  | .Ended => .ended
  | .Abandon => .abandon

theorem link_session_reclaimable_spec (handles : Nat) (idle_expired : Bool) :
    session_reclaimable_spec handles idle_expired ↔ RTDB.Core.ClientWatch.sessionReclaimable handles idle_expired := by
  rfl

theorem link_next_identity_spec (last : Nat) (valid : last < 2 ^ 64) :
    next_identity_spec last = RTDB.Core.ClientWatch.nextIdentity last := by
  unfold next_identity_spec RTDB.Core.ClientWatch.nextIdentity
  by_cases exhausted : last = 18446744073709551615
  · subst last
    rfl
  · have fits : last + 1 < 2 ^ 64 := by omega
    rw [ite_eq_right exhausted, ite_eq_left fits]
    exact congrArg some (clipUnsigned_nat 64 (last + 1) fits)

theorem link_watch_admission_spec (known_change : Bool) (start : Nat) (after : Nat) :
    watchAdmissionOf (watch_admission_spec known_change start after) = RTDB.Core.ClientWatch.watchAdmission known_change start after := by
  by_cases covered : start ≤ after <;> cases known_change <;>
    simp [watch_admission_spec, RTDB.Core.ClientWatch.watchAdmission, covered, watchAdmissionOf]

theorem link_passes_cut_spec (pos : Nat) (cut : Nat) :
    passes_cut_spec pos cut ↔ RTDB.Core.ClientWatch.passesCut pos cut := by
  rfl

theorem link_event_is_usable_spec (through : Nat) (start : Nat) (resumable : Bool) :
    event_is_usable_spec through start resumable ↔ RTDB.Core.ClientWatch.eventIsUsable through start resumable := by
  rfl

theorem link_principal_step_spec (selected : Bool) (same : Bool) :
    principalStepOf (principal_step_spec selected same) = RTDB.Core.ClientWatch.principalStep selected same := by
  cases selected <;> cases same <;> rfl

theorem link_forgets_principal_spec (refused : Bool) (principal_lane : Bool) :
    forgets_principal_spec refused principal_lane ↔ RTDB.Core.ClientWatch.forgetsPrincipal refused principal_lane := by
  rfl

theorem link_lane_accepts_spec (full : Bool) (retiring : Bool) :
    lane_accepts_spec full retiring ↔ RTDB.Core.ClientWatch.laneAccepts full retiring := by
  simp [lane_accepts_spec, RTDB.Core.ClientWatch.laneAccepts]

theorem link_lane_upkeep_spec (idle : Bool) (idle_expired : Bool) (rotation_due : Bool) :
    laneUpkeepOf (lane_upkeep_spec idle idle_expired rotation_due) = RTDB.Core.ClientWatch.laneUpkeep idle idle_expired rotation_due := by
  cases idle <;> cases idle_expired <;> cases rotation_due <;> rfl

theorem link_lane_after_release_spec (empty : Bool) (retiring : Bool) :
    laneAfterReleaseOf (lane_after_release_spec empty retiring) = RTDB.Core.ClientWatch.laneAfterRelease empty retiring := by
  cases empty <;> cases retiring <;> rfl

theorem link_registration_moves_spec (current : Bool) (leaving : Bool) :
    registration_moves_spec current leaving ↔ RTDB.Core.ClientWatch.registrationMoves current leaving := by
  simp [registration_moves_spec, RTDB.Core.ClientWatch.registrationMoves]

theorem link_registration_role_spec (leaving : Bool) (current : Bool) :
    registrationRoleOf (registration_role_spec leaving current) = RTDB.Core.ClientWatch.registrationRole leaving current := by
  cases leaving <;> cases current <;> rfl

theorem link_lost_registration_spec (role : RegistrationRole) (has_old : Bool) :
    lostRegistrationOf (lost_registration_spec role has_old) = RTDB.Core.ClientWatch.lostRegistration (registrationRoleOf role) has_old := by
  cases role <;> cases has_old <;> rfl

theorem link_keeps_old_spec (failed_is_current : Bool) (has_old : Bool) :
    keeps_old_spec failed_is_current has_old ↔ RTDB.Core.ClientWatch.keepsOld failed_is_current has_old := by
  rfl

theorem link_moves_from_full_lane_spec (overflow : Bool) (shared : Bool) :
    moves_from_full_lane_spec overflow shared ↔ RTDB.Core.ClientWatch.movesFromFullLane overflow shared := by
  simp [moves_from_full_lane_spec, RTDB.Core.ClientWatch.movesFromFullLane]

theorem link_page_ends_registration_spec (ended : Bool) (stopped : Bool) :
    page_ends_registration_spec ended stopped ↔ RTDB.Core.ClientWatch.pageEndsRegistration ended stopped := by
  rfl

theorem link_leaving_step_spec (form : ReplyForm) :
    leavingStepOf (leaving_step_spec form) = RTDB.Core.ClientWatch.leavingStep (replyFormOf form) := by
  cases form <;> rfl

theorem link_confirmation_batch_full_spec (pending : Nat) (most : Nat) :
    confirmation_batch_full_spec pending most ↔ RTDB.Core.ClientWatch.confirmationBatchFull pending most := by
  rfl

theorem link_confirmations_correspond_spec (replies : Nat) (asked : Nat) (same_scopes : Bool) :
    confirmations_correspond_spec replies asked same_scopes ↔ RTDB.Core.ClientWatch.confirmationsCorrespond replies asked same_scopes := by
  rfl

#print axioms link_session_reclaimable_spec
#print axioms link_next_identity_spec
#print axioms link_watch_admission_spec
#print axioms link_passes_cut_spec
#print axioms link_event_is_usable_spec
#print axioms link_principal_step_spec
#print axioms link_forgets_principal_spec
#print axioms link_lane_accepts_spec
#print axioms link_lane_upkeep_spec
#print axioms link_lane_after_release_spec
#print axioms link_registration_moves_spec
#print axioms link_registration_role_spec
#print axioms link_lost_registration_spec
#print axioms link_keeps_old_spec
#print axioms link_moves_from_full_lane_spec
#print axioms link_page_ends_registration_spec
#print axioms link_leaving_step_spec
#print axioms link_confirmation_batch_full_spec
#print axioms link_confirmations_correspond_spec

end RTDB.Link.client_watch
