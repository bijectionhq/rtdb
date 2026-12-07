//! The single pure owed-snapshot function read by both `SourceKinds::probe` (X12'''') and
//! `SourceSupervisor`'s M9 lost-snapshot restart decision so neither an adapter nor the
//! supervisor restates the rule.

use rtdb_source_state::{Cursor, OwnedBinding};

/// Returns `true` iff `binding` still owes a snapshot:
/// - its frontier is unfixed (`None`), OR
/// - its folded `cursor` is strictly below its fixed frontier (`frontier.cursor_below(cursor)`).
pub fn owes_snapshot(binding: &OwnedBinding, cursor: Option<&Cursor>) -> bool {
    match &binding.frontier {
        None => true,
        Some(frontier) => frontier.cursor_below(cursor),
    }
}

/// Read by `SourceKinds::probe` BEFORE calling the kind (X12''''):
/// when `snapshot_resumable` is false (Postgres) and the binding owes a snapshot, the probe
/// answers `Pending` with zero upstream calls. For Kafka (`snapshot_resumable == true`) this is
/// always `false`.
pub fn probe_owes_unresumable_snapshot(
    snapshot_resumable: bool,
    binding: &OwnedBinding,
    cursor: Option<&Cursor>,
) -> bool {
    !snapshot_resumable && owes_snapshot(binding, cursor)
}

/// Read by `SourceSupervisor` before opening (M9, X12''''):
/// when `snapshot_resumable` is false, the frontier IS fixed, and `owes_snapshot` is true (i.e.
/// the binding lost its exported snapshot session mid-snapshot), the supervisor calls
/// `IngestPort::restart` before opening. An unfixed frontier is an ordinary from-start open.
pub fn supervisor_needs_snapshot_restart(
    snapshot_resumable: bool,
    binding: &OwnedBinding,
    cursor: Option<&Cursor>,
) -> bool {
    !snapshot_resumable && binding.frontier.is_some() && owes_snapshot(binding, cursor)
}

#[cfg(test)]
mod tests {
    use rtdb_source_state::{
        CredentialRef, DecodeEnvironment, Frontier, LaneCursor, MapperSpec, Mark,
        OwnedBindingState, RefusalPolicy, SourceKindId, UpstreamId,
    };

    use super::*;

    fn binding(kind: SourceKindId, frontier: Option<Frontier>) -> OwnedBinding {
        OwnedBinding {
            owner: [1; 16],
            kind,
            settings: vec![],
            credential: CredentialRef::new("c").unwrap(),
            bound_at: 1,
            decode_env: DecodeEnvironment::default(),
            mapper: MapperSpec::mirror(vec![]),
            refusal_policy: RefusalPolicy::Halt,
            lease: None,
            frontier,
            upstream: None,
            state: OwnedBindingState::Running,
        }
    }

    #[test]
    fn single_owed_snapshot_predicate_drives_both_probe_skip_and_m9_restart() {
        let up = UpstreamId::postgres("sys-1", "db").unwrap();
        let unfixed = binding(SourceKindId::Postgres, None);
        assert!(owes_snapshot(&unfixed, None));
        assert!(probe_owes_unresumable_snapshot(false, &unfixed, None));
        assert!(!supervisor_needs_snapshot_restart(false, &unfixed, None), "unfixed frontier is ordinary from-start open");

        let frontier = Frontier::postgres(up.clone(), 100).unwrap();
        let fixed = binding(SourceKindId::Postgres, Some(frontier));
        let mid_snap = Cursor::single(up.clone(), LaneCursor::Through(Mark::snapshot(100, 2)));
        assert!(owes_snapshot(&fixed, Some(&mid_snap)));
        assert!(probe_owes_unresumable_snapshot(false, &fixed, Some(&mid_snap)));
        assert!(supervisor_needs_snapshot_restart(false, &fixed, Some(&mid_snap)));

        let streaming = Cursor::single(up, LaneCursor::Through(Mark::stream(100)));
        assert!(!owes_snapshot(&fixed, Some(&streaming)));
        assert!(!probe_owes_unresumable_snapshot(false, &fixed, Some(&streaming)));
        assert!(!supervisor_needs_snapshot_restart(false, &fixed, Some(&streaming)));

        // Kafka has snapshot_resumable = true -> neither probe skip nor M9 restart ever triggers.
        let kafka_unfixed = binding(SourceKindId::Kafka, None);
        assert!(!probe_owes_unresumable_snapshot(true, &kafka_unfixed, None));
        assert!(!supervisor_needs_snapshot_restart(true, &kafka_unfixed, None));
    }
}
