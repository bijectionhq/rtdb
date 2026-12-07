//! Pure Verus-verifiable pool snapshot monotonicity, freshness, and liveness lookup steps (Pass C4).
//!
//! Self-contained module with no async or store types.

/// Three-valued liveness answer for writer-key and node-id lookups (I05-15, T24):
/// a missing or stale snapshot is [`LookupStatus::Unknown`], never collapsed into `Absent`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LookupStatus<M> {
    Live(M),
    Absent,
    Unknown,
}

/// Pure view of one member entry inside a snapshot for Verus-verifiable lookup steps.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotMember<N, M> {
    pub node: N,
    pub writer_key: Option<[u8; 32]>,
    pub expires_at_millis: i64,
    pub record: M,
}

/// Pure view of a pool membership snapshot (no async, no store types).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SnapshotView<'a, N, M> {
    pub updated_at_millis: i64,
    pub members: &'a [SnapshotMember<N, M>],
}

/// Pure snapshot monotonicity predicate (no async, no store types; Pass C4).
pub const fn should_install_snapshot(current_version: Option<u64>, incoming_version: u64) -> bool {
    match current_version {
        Some(cur) => incoming_version >= cur,
        None => true,
    }
}

/// Pure snapshot freshness predicate (no async, no store types; Pass C4).
pub const fn is_snapshot_fresh(updated_at_millis: i64, now_millis: i64, max_staleness_millis: i64) -> bool {
    let age = match now_millis.checked_sub(updated_at_millis) {
        Some(diff) => diff,
        None => {
            if now_millis >= 0 {
                i64::MAX
            } else {
                i64::MIN
            }
        }
    };
    age <= max_staleness_millis
}

/// Pure writer-key lookup over a snapshot view (no async, no store types; Pass C4).
pub fn lookup_by_writer_key<N, M: Clone>(
    snapshot: Option<SnapshotView<'_, N, M>>,
    max_staleness_millis: i64,
    writer_key: [u8; 32],
    now_millis: i64,
) -> LookupStatus<M> {
    let snap = match snapshot {
        Some(s) => {
            if !is_snapshot_fresh(s.updated_at_millis, now_millis, max_staleness_millis) {
                return LookupStatus::Unknown;
            }
            s
        }
        None => return LookupStatus::Unknown,
    };
    let mut i: usize = 0;
    while i < snap.members.len() {
        let member = &snap.members[i];
        if let Some(key) = &member.writer_key {
            if key.as_slice() == writer_key.as_slice() && member.expires_at_millis > now_millis {
                return LookupStatus::Live(member.record.clone());
            }
        }
        i += 1;
    }
    LookupStatus::Absent
}

/// Pure node-id lookup over a snapshot view (no async, no store types; Pass C4).
pub fn lookup_by_node<N: PartialEq, M: Clone>(
    snapshot: Option<SnapshotView<'_, N, M>>,
    max_staleness_millis: i64,
    node: &N,
    now_millis: i64,
) -> LookupStatus<M> {
    let snap = match snapshot {
        Some(s) => {
            if !is_snapshot_fresh(s.updated_at_millis, now_millis, max_staleness_millis) {
                return LookupStatus::Unknown;
            }
            s
        }
        None => return LookupStatus::Unknown,
    };
    let mut i: usize = 0;
    while i < snap.members.len() {
        let member = &snap.members[i];
        if member.node == *node && member.expires_at_millis > now_millis {
            return LookupStatus::Live(member.record.clone());
        }
        i += 1;
    }
    LookupStatus::Absent
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_step_enforces_monotonicity_freshness_and_three_valued_lookups() {
        assert!(should_install_snapshot(None, 1));
        assert!(should_install_snapshot(Some(5), 5));
        assert!(should_install_snapshot(Some(5), 6));
        assert!(!should_install_snapshot(Some(5), 4));

        assert!(is_snapshot_fresh(100, 150, 50));
        assert!(!is_snapshot_fresh(100, 151, 50));
        assert!(is_snapshot_fresh(-1, i64::MAX, i64::MAX));
        assert!(!is_snapshot_fresh(-1, i64::MAX, i64::MAX - 1));
        assert!(is_snapshot_fresh(i64::MIN, 0, i64::MAX));
        assert!(!is_snapshot_fresh(i64::MIN, 0, i64::MAX - 1));
        assert!(is_snapshot_fresh(i64::MAX, i64::MIN, i64::MIN));
        assert!(is_snapshot_fresh(1, i64::MIN, 0));

        let members = [SnapshotMember {
            node: "n1",
            writer_key: Some([3; 32]),
            expires_at_millis: 500,
            record: 42u32,
        }];
        let view = SnapshotView { updated_at_millis: 100, members: &members };
        assert_eq!(lookup_by_writer_key(None::<SnapshotView<'_, &str, u32>>, 500, [3; 32], 200), LookupStatus::Unknown);
        assert_eq!(lookup_by_writer_key(Some(view), 500, [3; 32], 200), LookupStatus::Live(42));
        assert_eq!(lookup_by_writer_key(Some(view), 500, [3; 32], 500), LookupStatus::Absent);
        assert_eq!(lookup_by_writer_key(Some(view), 500, [4; 32], 200), LookupStatus::Absent);
        assert_eq!(lookup_by_writer_key(Some(view), 500, [3; 32], 700), LookupStatus::Unknown);

        assert_eq!(lookup_by_node(None::<SnapshotView<'_, &str, u32>>, 500, &"n1", 200), LookupStatus::Unknown);
        assert_eq!(lookup_by_node(Some(view), 500, &"n1", 200), LookupStatus::Live(42));
        assert_eq!(lookup_by_node(Some(view), 500, &"n1", 500), LookupStatus::Absent);
        assert_eq!(lookup_by_node(Some(view), 500, &"n2", 200), LookupStatus::Absent);
        assert_eq!(lookup_by_node(Some(view), 500, &"n1", 700), LookupStatus::Unknown);
    }
}
