import RTDB.Recovery.Cursor
import RTDB.Recovery.Install
import RTDB.Recovery.Trace
import RTDB.Read.Changes

namespace RTDB.Recovery.Controls

theorem unchecked_overlap_would_miss_rewrite :
    Recovery.Cursor.decide 4 2 true (some false) = .regressed ∧
      Recovery.Cursor.decide 4 2 true none = .skip := by decide

theorem overlap_cannot_be_applied_twice :
    Recovery.Cursor.decide 4 4 true (some true) ≠ .apply := by decide

theorem next_record_must_extend_the_chain :
    Recovery.Cursor.decide 4 5 false none ≠ .apply := by decide

theorem a_missing_position_cannot_be_skipped :
    Recovery.Cursor.decide 4 6 true none ≠ .skip := by decide

theorem a_checkpoint_with_a_different_fold_cannot_be_installed :
    let announced : Install.ImageHeader := ⟨0, 1, 3, 5, 2, [], 7⟩
    let decoded := { announced with fold := 8 }
    let summary : Install.CandidateSummary := ⟨some ⟨0, 1, 2⟩, 2, announced, decoded, 2, 2, some (2, 2)⟩
    Install.admitCandidate summary = .error .foldMismatch := by
  simp [Install.admitCandidate, Install.announcedInEvidence, Recovery.Image.supported]

theorem the_own_applied_seal_suffices_for_writable_readiness :
    Recovery.Readiness.readiness 4 4 true (some 4) 5 true = .writable 4 := by decide

theorem durability_without_application_cannot_acknowledge :
    RTDB.Read.Ack.mayAcknowledge 5 5 4 true ≠ true := by decide

theorem a_version_before_the_codec_window_is_unsupported :
    Recovery.Image.supported 4 2 ≠ true := by decide

theorem a_change_group_cannot_ignore_an_erasure_after_its_cut :
    RTDB.Read.Changes.groupVisible ⟨4, 6⟩ 4 ⟨true, false, some 5⟩ = .ok false := by
  simp [RTDB.Read.Changes.groupVisible]

theorem a_trace_cannot_acknowledge_unapplied_history :
    (match Recovery.Trace.verify [.append 1, .ack 1 1 true] with
    | .error .earlyAck => true
    | _ => false) = true := by decide

theorem a_trace_cannot_trim_away_its_only_base :
    (match Recovery.Trace.verify [.append 1, .apply 1, .announce 2 1, .trim 3] with
    | .error .uncoveredFloor => true
    | _ => false) = true := by
  simp [Recovery.Trace.verify, Recovery.Trace.step, Recovery.Select.bases,
    Recovery.Select.eligible, List.foldlM, Bind.bind, Except.bind]

theorem a_trace_cannot_install_below_a_committed_acknowledgement :
    (match Recovery.Trace.verify [.append 1, .apply 1, .announce 2 1, .apply 2, .ack 2 2 true, .install 2 1] with
    | .error .lostAcknowledgement => true
    | _ => false) = true := by decide

theorem a_trace_cannot_reopen_below_a_committed_acknowledgement :
    (match Recovery.Trace.verify [.append 1, .apply 1, .ack 1 1 true, .reopen 0] with
    | .error .lostAcknowledgement => true
    | _ => false) = true := by decide

theorem a_trace_can_reopen_below_an_unacknowledged_suffix :
    (match Recovery.Trace.verify [.append 1, .append 2, .apply 1, .apply 2, .ack 1 2 true, .reopen 1] with
    | .ok state => state.cut == 1 && state.acked == 1
    | _ => false) = true := by decide

theorem a_trace_cannot_install_an_unknown_base :
    (match Recovery.Trace.verify [.append 1, .apply 1, .announce 2 1, .install 1 2] with
    | .error .unknownBase => true
    | _ => false) = true := by
  simp [Recovery.Trace.verify, Recovery.Trace.step, Recovery.Select.bases,
    Recovery.Select.eligible, List.foldlM, Bind.bind, Except.bind]

theorem a_trace_cannot_rewind_a_retained_floor :
    (match Recovery.Trace.verify [.append 1, .apply 1, .announce 2 1, .trim 2, .trim 1] with
    | .error .uncoveredFloor => true
    | _ => false) = true := by
  simp [Recovery.Trace.verify, Recovery.Trace.step, Recovery.Select.bases,
    Recovery.Select.eligible, List.foldlM, Bind.bind, Except.bind]

theorem recovery_can_serve_then_acknowledge_a_new_write :
    (match Recovery.Trace.verify
        [.append 1, .apply 1, .ack 1 1 true, .announce 2 1, .trim 2, .install 2 2,
          .ready "fresh" 2 2 true false none, .append 3, .apply 3,
          .ready "writable" 3 3 true true (some 3), .ack 3 3 true] with
    | .ok state => state.cut = 3 ∧ state.acked = 3 ∧ state.floor = 2
    | .error _ => False) := by
  simp [Recovery.Trace.verify, Recovery.Trace.step, Recovery.Trace.verdictName,
    Recovery.Select.bases, Recovery.Select.eligible, Recovery.Readiness.readiness,
    RTDB.Read.Ack.mayAcknowledge, List.foldlM, Bind.bind, Except.bind, Pure.pure, Except.pure]

theorem duplicate_delivery_cannot_advance_a_trace :
    (match Recovery.Trace.verify [.append 1, .apply 1, .duplicate 1] with
    | .ok state => state.cut
    | .error _ => 0) = 1 := by decide

theorem a_trace_cannot_apply_a_gap :
    (match Recovery.Trace.verify [.append 1, .append 2, .apply 2] with
    | .error .invalidApply => true
    | _ => false) = true := by decide

theorem a_trace_cannot_certify_an_unapplied_image :
    (match Recovery.Trace.verify [.append 1, .announce 2 1] with
    | .error .invalidAnnouncement => true
    | _ => false) = true := by decide

theorem a_trace_cannot_duplicate_an_unseen_position :
    (match Recovery.Trace.verify [.append 1, .duplicate 1] with
    | .error .invalidDuplicate => true
    | _ => false) = true := by decide

theorem a_trace_cannot_report_freshness_from_an_acknowledged_view :
    (match Recovery.Trace.verify [.ready "fresh" 0 0 false false none] with
    | .error .dishonestReadiness => true
    | _ => false) = true := by decide

theorem a_trace_cannot_report_writable_before_its_own_seal_is_applied :
    (match Recovery.Trace.verify [.append 1, .ready "writable" 1 1 true true (some 1)] with
    | .error .dishonestReadiness => true
    | _ => false) = true := by decide

theorem a_trace_cannot_claim_regression_from_an_acknowledged_view :
    (match Recovery.Trace.verify [.append 1, .apply 1, .ready "regressed" 0 1 false false none] with
    | .error .dishonestReadiness => true
    | _ => false) = true := by decide

end RTDB.Recovery.Controls
