import RTDB.Link.Generated
import RTDB.Cell.HostedSuspension
import RTDB.Cell.Membership
import RTDB.Cell.PrincipalRevocations
import RTDB.Cell.Settlement
import RTDB.Cell.StoreAdmission

namespace RTDB.Link.control_words

open RTDB.Cell

/-- The order already names the held epoch and retry key.
Only a resume needs equality of the two caller identities. -/
theorem link_lift_allowed (c : HostedSuspension.Caller) (s : HostedSuspension.Suspension) :
    lift_allowed c.operator s.byCell s.reliedOn (decide (c.principal = s.beganBy)) ↔
      HostedSuspension.lifts c s.epoch s.retryKey s = true := by
  cases op : c.operator <;> cases cell : s.byCell <;> cases held : s.reliedOn <;>
    simp [lift_allowed, HostedSuspension.lifts, op, cell, held]

theorem link_undo_allowed (c : HostedSuspension.Caller) (s : HostedSuspension.Suspension) :
    undo_allowed c.operator s.byCell s.reliedOn ↔
      HostedSuspension.undoes c s.epoch s.retryKey s = true := by
  cases op : c.operator <;> cases cell : s.byCell <;> cases held : s.reliedOn <;>
    simp [undo_allowed, HostedSuspension.undoes, op, cell, held]

#print axioms link_lift_allowed
#print axioms link_undo_allowed

theorem link_told_spec (ended written : Bool) : told_spec ended written ↔ Settlement.appliedReport ended written := by
  cases ended <;> cases written <;> simp [told_spec, Settlement.appliedReport]

#print axioms link_told_spec

theorem link_plan_stands_spec {Owner : Type} (named unscanned ordered witnessed : Bool)
    (owners : List Owner) (sorted identified : Bool) :
    plan_stands_spec named unscanned ordered witnessed owners.length sorted identified ↔
      PrincipalRevocations.validPlan named unscanned ordered witnessed owners sorted identified := by
  cases owners <;> cases unscanned <;> simp [plan_stands_spec, PrincipalRevocations.validPlan, and_assoc]

theorem link_closure_stands {Item Owner : Type} [DecidableEq Item] [DecidableEq Owner]
    (planned completed : List Item) (owners installed : List Owner) (disposed supplied : Bool) :
    closure_stands (decide (completed = planned)) disposed (decide (installed = owners)) supplied ↔
      PrincipalRevocations.closesPlan planned completed owners installed disposed supplied := by
  simp [closure_stands, PrincipalRevocations.closesPlan, and_assoc, and_left_comm]

theorem link_can_bootstrap {Item Owner : Type} [DecidableEq Owner] (legacy : List Item)
    (owners : List Owner) (grantRoot : Owner) (emptyScans : Bool) :
    can_bootstrap legacy.length (decide (owners = [grantRoot])) emptyScans ↔
      PrincipalRevocations.bootstrap legacy owners grantRoot emptyScans := by
  cases legacy <;> simp [can_bootstrap, PrincipalRevocations.bootstrap]

#print axioms link_plan_stands_spec
#print axioms link_closure_stands
#print axioms link_can_bootstrap

theorem link_is_published (version : Nat) :
    is_published version ↔ PrincipalRevocations.publishedRoots version := by
  unfold is_published PrincipalRevocations.publishedRoots
  omega

theorem link_admits_snapshot (incarnation : Nat) (valid : Bool) (version count : Nat) :
    admits_snapshot incarnation valid version count ↔
      PrincipalRevocations.admittedSnapshot incarnation valid version count := by
  cases valid <;> simp [admits_snapshot, PrincipalRevocations.admittedSnapshot] <;> omega

theorem link_installed_epoch (held : Option Nat) (requested : Nat) :
    installed_epoch held requested ↔ PrincipalRevocations.installedEpoch held requested := by
  cases held <;> simp [installed_epoch, PrincipalRevocations.installedEpoch]

#print axioms link_is_published
#print axioms link_admits_snapshot
#print axioms link_installed_epoch

theorem link_policy_current (configured : Option (Vector UInt8 32)) (digest : Vector UInt8 32) :
    policy_current configured digest ↔ PrincipalRevocations.policyCurrent configured digest := by
  simp [policy_current, PrincipalRevocations.policyCurrent]

theorem link_retry_revocations (attempted observed : Nat) :
    retry_revocations attempted observed ↔ PrincipalRevocations.retryRevocations attempted observed := by
  simp [retry_revocations, PrincipalRevocations.retryRevocations]

theorem link_reopened_signer {Key : Type} [DecidableEq Key] (staged opened : Key × Nat) (requested : Nat) :
    reopened_signer (decide (staged = opened)) opened.2 requested ↔
      PrincipalRevocations.reopenedSigner staged opened requested := by
  simp [reopened_signer, PrincipalRevocations.reopenedSigner]

theorem link_fresh_signer {Key : Type} [DecidableEq Key] (prior : Option Key) (opened : Key) :
    fresh_signer (prior.map fun key => decide (key = opened)) ↔ PrincipalRevocations.freshSigner prior opened := by
  cases prior <;> simp [fresh_signer, PrincipalRevocations.freshSigner]

#print axioms link_policy_current
#print axioms link_retry_revocations
#print axioms link_reopened_signer
#print axioms link_fresh_signer

private def cutRole : Family → PrincipalRevocations.CutRole
  | .Issuance | .Ingress | .Egress | .Relays | .Writers | .Homes | .Lifecycle => .holder
  | .Revocations | .RevocationFolds => .terminal
  | .Grants | .Births | .Publications | .Receipts | .Staging | .Pins | .Tickets
  | .HeldAnswers | .Logs | .Checkpoints | .Backups => .record

private def actionOf : Disposed → PrincipalRevocations.Disposition
  | .Fenced => .fence
  | .Retired => .retire
  | .CarriedOn => .carry

theorem link_disposal_permitted (how : Disposed) (family : Family) (proved : Bool) :
    disposal_permitted how family proved ↔ PrincipalRevocations.cutPermits (cutRole family) (actionOf how) proved := by
  cases family <;> cases how <;> simp [disposal_permitted, PrincipalRevocations.cutPermits, cutRole, actionOf]

theorem a_fold_reaches_the_successor (how : Disposed) (proved : Bool)
    (accepted : disposal_permitted how .RevocationFolds proved) :
    actionOf how = .carry ∧ proved = true :=
  PrincipalRevocations.terminal_survives _ _ ((link_disposal_permitted how .RevocationFolds proved).mp accepted)

/-- The roster supplies the exact registration comparison and the recorded deadline. -/
private def observed {Tag : Type} [DecidableEq Tag] (current : Option (Tag × Int))
    (expected : Option Tag) : Option HeldSeat :=
  current.map fun (tag, expiresAt) => ⟨decide (some tag = expected), expiresAt⟩

theorem link_seat_admitted {Tag : Type} [DecidableEq Tag] (now : Int)
    (current : Option (Tag × Int)) (expected : Option Tag) :
    seat_admitted (observed current expected) expected.isSome now ↔
      Membership.controlRegistrationApplies now current expected = true := by
  cases current with
  | none =>
    cases expected <;> simp [seat_admitted, observed, Membership.controlRegistrationApplies, Membership.casApplies]
  | some pair =>
    rcases pair with ⟨tag, expiry⟩
    cases expected <;> simp [seat_admitted, observed, Membership.controlRegistrationApplies, Membership.casApplies]

theorem link_stays (expiry now : Int) :
    stays expiry now ↔ Membership.liveMatch (fun _ : Int => true) id now expiry = true := by
  simp [stays, Membership.liveMatch]

theorem link_lease_held (expires : Option Int) (now : Int) :
    lease_held expires now ↔ expires.any (Membership.liveMatch (fun _ : Int => true) id now) = true := by
  cases expires <;> simp [lease_held, Membership.liveMatch, Option.any]

theorem link_settled_for_node {Node : Type} [DecidableEq Node] (row : Option Node) (asked : Node) :
    settled_for_node (row.map fun held => decide (held = asked)) ↔ Membership.logAuthority row asked := by
  cases row <;> simp [settled_for_node, Membership.logAuthority]

theorem link_member_read_settles (present certifiedMiss : Bool) :
    member_read_settles present certifiedMiss ↔ Membership.memberReadSettles present certifiedMiss := by
  cases present <;> cases certifiedMiss <;> simp [member_read_settles, Membership.memberReadSettles]

theorem link_completes_listing (terminal missing : Bool) :
    completes_listing terminal missing ↔ Membership.completeListing terminal missing := by
  cases terminal <;> cases missing <;> simp [completes_listing, Membership.completeListing]

theorem link_proves_absence (exhaustive : Bool) (names unread : Nat) :
    proves_absence exhaustive names unread ↔ Membership.settledAbsence exhaustive names unread := by
  simp [proves_absence, Membership.settledAbsence, and_assoc]

theorem link_retire_delta (version : Option Nat) (floor : Nat) :
    retire_delta version floor ↔ Membership.retireDelta version floor := by
  cases version <;> simp [retire_delta, Membership.retireDelta]

theorem link_retire_checkpoint (version : Option Nat) (floor : Nat) :
    retire_checkpoint version floor ↔ Membership.retireCheckpoint version floor := by
  cases version <;> simp [retire_checkpoint, Membership.retireCheckpoint]

theorem link_pending_key_order {Request : Type} (row : Option (Request × Option Request)) :
    pending_key_order (row.map fun held => held.2.isSome) ↔ Settlement.pendingKeyOrder row := by
  cases row with
  | none => simp [pending_key_order, Settlement.pendingKeyOrder]
  | some pair =>
    rcases pair with ⟨first, prior⟩
    cases prior <;> simp [pending_key_order, Settlement.pendingKeyOrder]

theorem link_last_acceptance (upper : Int) (term behind : Nat) :
    last_acceptance upper term behind = StoreAdmission.acceptanceEnd upper term behind := by
  unfold last_acceptance StoreAdmission.acceptanceEnd
  rw [Int.min_def]
  split <;> split <;> omega

theorem link_wait_complete (lower closes : Int) :
    wait_complete lower closes ↔ StoreAdmission.waitComplete lower closes := by
  simp only [wait_complete, StoreAdmission.waitComplete_iff]

theorem admission_excludes_older_appends (upper lower allowed : Int) (term behind : Nat)
    (representable : lower ≤ 9223372036854775807) (earlier : allowed ≤ upper)
    (done : wait_complete lower (last_acceptance upper term behind)) :
    allowed + (term : Int) + (behind : Int) < lower := by
  rw [link_wait_complete, link_last_acceptance] at done
  exact StoreAdmission.every_earlier_observation_has_expired upper lower allowed term behind representable earlier done

#print axioms link_disposal_permitted
#print axioms a_fold_reaches_the_successor
#print axioms link_last_acceptance
#print axioms link_wait_complete
#print axioms admission_excludes_older_appends
#print axioms link_seat_admitted
#print axioms link_stays
#print axioms link_lease_held
#print axioms link_settled_for_node
#print axioms link_member_read_settles
#print axioms link_completes_listing
#print axioms link_proves_absence
#print axioms link_retire_delta
#print axioms link_retire_checkpoint
#print axioms link_pending_key_order

end RTDB.Link.control_words
