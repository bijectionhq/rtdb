import RTDB.Link.Generated
import RTDB.Erase.Outstanding

namespace RTDB.Link.erase_outstanding

open RTDB.Erase

theorem link_candidate_spec {T E : Type} [Nonempty T] [Nonempty E]
    (reading : Except (E × Bool) (T × Bool)) :
    candidate_spec reading = Outstanding.candidate reading := by
  cases reading with
  | error failure =>
    obtain ⟨reason, held⟩ := failure
    cases held <;> rfl
  | ok pair =>
    obtain ⟨state, purged⟩ := pair
    cases purged <;> rfl

theorem link_undated (lines : Nat) :
    undated lines ↔ Outstanding.NeedsUndated lines := by
  simp [undated, Outstanding.NeedsUndated]

#print axioms link_candidate_spec
#print axioms link_undated
#print axioms Outstanding.only_a_purged_read_can_reach_the_archive
#print axioms Outstanding.a_wait_never_reports_an_empty_set

theorem link_read_late_roots (count : Nat) :
    read_late_roots count ↔ Outstanding.NeedsReview count := by
  simp [read_late_roots, Outstanding.NeedsReview]

theorem link_database_owes_root_flag (disposed judged : Bool) :
    database_owes_root_flag disposed judged ↔ Outstanding.RootOwed disposed judged := by
  cases disposed <;> cases judged <;> simp [database_owes_root_flag, Outstanding.RootOwed]

theorem link_resolve_late_spec {T D E : Type} [Nonempty T] [Nonempty D] [Nonempty E]
    (since : T) (reading : Except E (Option D)) :
    resolve_late_spec since reading = Outstanding.lateDebt since reading := by
  cases reading with
  | error => rfl
  | ok record => cases record <;> rfl

theorem link_originates (units resolves : Nat) :
    originates units resolves ↔ Outstanding.Originates units resolves := by
  simp [originates, Outstanding.Originates]

theorem link_stands_in (moved origin closes : Bool) :
    stands_in moved origin closes ↔ Outstanding.Reopens moved origin closes := by
  cases moved <;> cases origin <;> cases closes <;> simp [stands_in, Outstanding.Reopens]

theorem link_payment_covers (covered : Option Bool) :
    payment_covers covered ↔ Outstanding.Covered covered := by
  simp [payment_covers, Outstanding.Covered]

theorem link_borrowed_job_spec {T : Type} [Nonempty T] (own source : Nat)
    (reading : Option (T × Bool)) :
    borrowed_job_spec own source reading = Outstanding.borrowedJob own source reading := by
  cases reading with
  | none => by_cases later : own < source <;> simp [borrowed_job_spec, Outstanding.borrowedJob, later]
  | some pair =>
    obtain ⟨progress, same⟩ := pair
    cases same <;> by_cases later : own < source <;> simp [borrowed_job_spec, Outstanding.borrowedJob, later]

theorem link_waits_for_audit_flag (debt root : Bool) :
    waits_for_audit_flag debt root ↔ Outstanding.AuditPending debt root := by
  cases debt <;> cases root <;> simp [waits_for_audit_flag, Outstanding.AuditPending]

theorem link_audited_under_flag (passed debt : Bool) :
    audited_under_flag passed debt ↔ Outstanding.MaskAudited passed debt := by
  cases passed <;> cases debt <;> simp [audited_under_flag, Outstanding.MaskAudited]

theorem link_recovery_source (sameBucket covered : Bool) :
    recovery_source sameBucket covered ↔ Outstanding.RecoverySource sameBucket covered := by
  cases sameBucket <;> cases covered <;> simp [recovery_source, Outstanding.RecoverySource]

theorem link_read_subjects (root search : Bool) :
    read_subjects root search ↔ Outstanding.MayReadSubjects root search := by
  cases root <;> cases search <;> simp [read_subjects, Outstanding.MayReadSubjects]

theorem link_read_logs (settles discharged omitted : Bool) :
    read_logs settles discharged omitted ↔ Outstanding.MayReadLogs settles discharged omitted := by
  cases settles <;> cases discharged <;> cases omitted <;> simp [read_logs, Outstanding.MayReadLogs]

def actionOf {E : Type} : Except E Prepared → Except E Outstanding.Action
  | .error reason => .error reason
  | .ok .Withdraw => .ok .withdraw
  | .ok .Publish => .ok .publish

theorem link_prepared_action_spec {E : Type} [Nonempty E] (reading : Except E Bool) :
    actionOf (prepared_action_spec reading) = Outstanding.afterArming reading := by
  cases reading with
  | error => rfl
  | ok debt => cases debt <;> rfl

#print axioms link_waits_for_audit_flag
#print axioms link_audited_under_flag
#print axioms link_recovery_source
#print axioms link_read_subjects
#print axioms link_read_logs
#print axioms link_prepared_action_spec
#print axioms Outstanding.publication_answers_new_failures
#print axioms Outstanding.log_review_requires_disposals
#print axioms link_originates
#print axioms link_stands_in
#print axioms link_payment_covers
#print axioms link_borrowed_job_spec
#print axioms Outstanding.reopened_payment_is_covered
#print axioms link_read_late_roots
#print axioms link_database_owes_root_flag
#print axioms link_resolve_late_spec
#print axioms Outstanding.omission_requires_disposal
#print axioms Outstanding.a_live_copy_keeps_its_date

end RTDB.Link.erase_outstanding
