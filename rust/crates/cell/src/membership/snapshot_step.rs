//! Pure Verus-verifiable pool snapshot monotonicity, freshness, and liveness lookup steps (Pass C4).
//!
//! Self-contained module with no async or store types.
//!
//! `verification/verus/membership_step` mounts this file; its contracts state `install`, `fresh` and `lookup` of
//! `RTDB.Cell.Membership`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
#[cfg(verus_keep_ghost)]
use vstd::std_specs::cmp::PartialEqSpec;

#[cfg(verus_keep_ghost)]
verus! {

/// `install`'s guard: an incoming snapshot replaces the held one at an equal or higher version.
pub open spec fn snapshot_supersedes(current: u64, incoming: u64) -> bool {
    current <= incoming
}

/// `liveMatch`'s expiry half: a member record is live strictly before its expiry.
pub open spec fn advertisement_live(expires_at: int, now: int) -> bool {
    now < expires_at
}

/// The snapshot's age, saturated into `i64` as the code computes it.
pub open spec fn saturated_age(updated_at: int, now: int) -> int {
    let age = now - updated_at;
    if age > i64::MAX as int {
        i64::MAX as int
    } else if age < i64::MIN as int {
        i64::MIN as int
    } else {
        age
    }
}

/// `fresh`, with the code's saturated age.
pub open spec fn snapshot_fresh(updated_at: int, now: int, max_staleness: int) -> bool {
    saturated_age(updated_at, now) <= max_staleness
}

/// A held snapshot that is fresh at `now`; a missing one never is.
pub open spec fn fresh_view<N, M>(snapshot: Option<SnapshotView<'_, N, M>>, now: i64, max_staleness: i64) -> bool {
    match snapshot {
        Some(view) => snapshot_fresh(view.updated_at_millis as int, now as int, max_staleness as int),
        None => false,
    }
}

/// `by_writer_key`'s key match: the member advertises exactly this writer key.
pub open spec fn writer_key_matches<N, M>(member: SnapshotMember<N, M>, writer_key: [u8; 32]) -> bool {
    match member.writer_key {
        Some(key) => key@ =~= writer_key@,
        None => false,
    }
}

/// `liveMatch` for `by_writer_key`.
pub open spec fn live_by_writer_key<N, M>(member: SnapshotMember<N, M>, writer_key: [u8; 32], now: i64) -> bool {
    writer_key_matches(member, writer_key) && advertisement_live(member.expires_at_millis as int, now as int)
}

/// `liveMatch` for `by_node`, under `N`'s equality.
pub open spec fn live_by_node<N: PartialEq, M>(member: SnapshotMember<N, M>, node: N, now: i64) -> bool {
    member.node.eq_spec(&node) && advertisement_live(member.expires_at_millis as int, now as int)
}

/// `lookup` by writer key: a missing or stale snapshot is `Unknown`, never `Absent`; in a fresh one `Absent` means no
/// live match and `Live` is (a clone of) the record of the first live match.
pub open spec fn looks_up_writer_key<N, M: Clone>(
    snapshot: Option<SnapshotView<'_, N, M>>,
    now: i64,
    max_staleness: i64,
    writer_key: [u8; 32],
    status: LookupStatus<M>,
) -> bool {
    if !fresh_view(snapshot, now, max_staleness) {
        status is Unknown
    } else {
        let members = snapshot->Some_0.members@;
        match status {
            LookupStatus::Unknown => false,
            LookupStatus::Absent =>
                forall|i: int| 0 <= i < members.len() ==> !live_by_writer_key(#[trigger] members[i], writer_key, now),
            LookupStatus::Live(record) => exists|i: int|
                0 <= i < members.len() && live_by_writer_key(#[trigger] members[i], writer_key, now)
                    && cloned(members[i].record, record)
                    && forall|j: int| 0 <= j < i ==> !live_by_writer_key(#[trigger] members[j], writer_key, now),
        }
    }
}

/// `lookup` by node, under `N`'s equality: as [`looks_up_writer_key`].
pub open spec fn looks_up_node<N: PartialEq, M: Clone>(
    snapshot: Option<SnapshotView<'_, N, M>>,
    now: i64,
    max_staleness: i64,
    node: N,
    status: LookupStatus<M>,
) -> bool {
    if !fresh_view(snapshot, now, max_staleness) {
        status is Unknown
    } else {
        let members = snapshot->Some_0.members@;
        match status {
            LookupStatus::Unknown => false,
            LookupStatus::Absent =>
                forall|i: int| 0 <= i < members.len() ==> !live_by_node(#[trigger] members[i], node, now),
            LookupStatus::Live(record) => exists|i: int|
                0 <= i < members.len() && live_by_node(#[trigger] members[i], node, now)
                    && cloned(members[i].record, record)
                    && forall|j: int| 0 <= j < i ==> !live_by_node(#[trigger] members[j], node, now),
        }
    }
}

}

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
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match current_version {
        Some(current) => snapshot_supersedes(current, incoming_version),
        None => true,
    },
))]
pub const fn should_install_snapshot(current_version: Option<u64>, incoming_version: u64) -> bool {
    match current_version {
        Some(cur) => incoming_version >= cur,
        None => true,
    }
}

/// Pure snapshot freshness predicate (no async, no store types; Pass C4).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == snapshot_fresh(updated_at_millis as int, now_millis as int, max_staleness_millis as int),
))]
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
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures looks_up_writer_key(snapshot, now_millis, max_staleness_millis, writer_key, out),
))]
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
    #[cfg_attr(verus_keep_ghost, verus_spec(invariant
        snapshot == Some(snap),
        fresh_view(snapshot, now_millis, max_staleness_millis),
        i <= snap.members@.len(),
        forall|j: int| 0 <= j < i ==> !live_by_writer_key(#[trigger] snap.members@[j], writer_key, now_millis),
        decreases snap.members@.len() - i,
    ))]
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
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures N::obeys_eq_spec() ==> looks_up_node(snapshot, now_millis, max_staleness_millis, *node, out),
))]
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
    #[cfg_attr(verus_keep_ghost, verus_spec(invariant
        snapshot == Some(snap),
        fresh_view(snapshot, now_millis, max_staleness_millis),
        i <= snap.members@.len(),
        N::obeys_eq_spec() ==> forall|j: int| 0 <= j < i ==> !live_by_node(#[trigger] snap.members@[j], *node, now_millis),
        decreases snap.members@.len() - i,
    ))]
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
