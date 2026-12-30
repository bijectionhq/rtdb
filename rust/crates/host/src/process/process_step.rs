//! Limits, roles and routing decisions of the processes a host starts.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn least(value: int, limit: int) -> int { if value <= limit { value } else { limit } }

pub open spec fn compacting(threads: usize) -> bool { threads > 0 }
}

/// A node keeps its own served log or asks the nodes of its pool.
pub(super) enum ClaimSource<N, P> {
    Own(N),
    Pool(P),
}

impl<N, P> ClaimSource<N, P> {
    /// Only a local log supplies the node's watch and keeper probe.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match self {
            ClaimSource::Own(node) => out == Some(node),
            ClaimSource::Pool(_) => out is None,
        },
    ))]
    pub(super) fn own(&self) -> Option<&N> {
        match self {
            Self::Own(node) => Some(node),
            Self::Pool(_) => None,
        }
    }
}

/// Read the pool summary only for a standing member of a classified pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (standing && require_summary),
))]
pub(super) fn needs_summary(standing: bool, require_summary: bool) -> bool {
    standing && require_summary
}

/// A policy version or digest can be checked only against its own cell's roots.
#[cfg_attr(feature = "servers", allow(dead_code, reason = "Only a host without client servers implements CellTrustRoots."))]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (requested@ == served@),
))]
pub(super) fn serves_policy(requested: &str, served: &str) -> bool {
    requested == served
}

/// A followed read goes on only while the name leads to the same database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (current == followed),
))]
pub(super) fn still_serves(current: u128, followed: u128) -> bool {
    current == followed
}

/// A requested database id can skip a parked probe for a locally held seat.
/// The caller still admits the read by name before opening a snapshot.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (held != Some(true)),
))]
pub(super) fn probe_parked(held: Option<bool>) -> bool {
    !matches!(held, Some(true))
}

/// A router lists each eligible endpoint once.
#[allow(dead_code, reason = "Verus w14_c07_steps target; runtime_step::include_endpoint runs in runtime.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (eligible && !listed),
))]
pub(super) fn endpoint_joins(eligible: bool, listed: bool) -> bool {
    eligible && !listed
}

/// A node starts when it writes nothing or the cell admits its build to write.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (reads_only || admitted),
))]
pub(super) fn may_start(reads_only: bool, admitted: bool) -> bool {
    reads_only || admitted
}

/// The databases a node may hold open, as its envelope states them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == least(most as int, u32::MAX as int),
))]
pub(super) fn open_limit(most: usize) -> u32 {
    if most <= u32::MAX as usize { most as u32 } else { u32::MAX }
}

/// The cache of a cut view in the address space of this process.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == least(bytes as int, usize::MAX as int),
))]
pub(super) fn view_cache_bytes(bytes: u64) -> usize {
    if bytes <= usize::MAX as u64 { bytes as usize } else { usize::MAX }
}

/// Keep a weak entry only while both its configuration and its cache have owners.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (owners != 0 && users != 0),
))]
pub(super) fn keep_nvme_entry(owners: usize, users: usize) -> bool {
    owners > 0 && users > 0
}

/// Only clones of the same node configuration share the cache.
/// The caller must still upgrade the weak reference.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if same_owner { Some(cache) } else { None },
))]
pub(super) fn nvme_candidate<T>(same_owner: bool, cache: &T) -> Option<&T> {
    if same_owner { Some(cache) } else { None }
}

/// Whether a database stays within the retained bytes that its pool publishes, whatever it holds unpublished.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> unpublished <= quota,
))]
pub(super) fn covers_unpublished(quota: u64, unpublished: u64) -> bool {
    unpublished <= quota
}

/// A node whose pool has workers compacts nothing itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if local { configured } else { 0 },
))]
pub(super) fn compaction_threads(local: bool, configured: usize) -> usize {
    if local { configured } else { 0 }
}

/// A node with a compaction thread is told of merges that are too small.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> compacting(threads),
))]
pub(super) fn compacts(threads: usize) -> bool {
    threads > 0
}

/// A node binds its client port when it speaks one of the client protocols.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (pgwire || grpc),
))]
pub(super) fn serves_clients(pgwire: bool, grpc: bool) -> bool {
    pgwire || grpc
}

/// A member record stands for this process while it names its address and does not drain.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_address && !draining),
))]
pub(super) fn member_stands(same_address: bool, draining: bool) -> bool {
    same_address && !draining
}

/// A byte count of this process as the pool and its governor state it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == bytes as int,
))]
pub(super) fn wide_bytes(bytes: usize) -> u64 {
    bytes as u64
}

/// Whether the storage domain that a process opened is the one that the records of the cell give its pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (recorded@ == opened@),
))]
pub(super) fn owns_domain(recorded: &str, opened: &str) -> bool {
    recorded == opened
}

/// A node in a classified pool also waits for the pool's membership summary.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (standing && (require_summary ==> summary_seen)),
))]
pub(super) fn membership_ready(standing: bool, require_summary: bool, summary_seen: bool) -> bool {
    standing && (!require_summary || summary_seen)
}

#[test]
fn only_a_known_local_seat_skips_the_parked_probe() {
    assert!(probe_parked(None));
    assert!(probe_parked(Some(false)));
    assert!(!probe_parked(Some(true)));
}

#[test]
fn nvme_entries_need_both_lifetimes_and_match_by_owner() {
    assert!(!keep_nvme_entry(0, 0));
    assert!(!keep_nvme_entry(0, 1));
    assert!(!keep_nvme_entry(1, 0));
    assert!(keep_nvme_entry(1, 1));
    assert!(keep_nvme_entry(2, 3));
    let cache = 7;
    assert_eq!(nvme_candidate(false, &cache), None);
    assert_eq!(nvme_candidate(true, &cache), Some(&cache));
}

#[test]
fn a_summary_never_substitutes_for_a_standing_member() {
    assert!(!membership_ready(false, true, true));
    assert!(!membership_ready(false, false, false));
    assert!(!membership_ready(true, true, false));
    assert!(membership_ready(true, true, true));
    assert!(membership_ready(true, false, false));
}

#[test]
fn only_local_claims_supply_a_watch_source() {
    let local: ClaimSource<u8, u8> = ClaimSource::Own(7);
    let remote: ClaimSource<u8, u8> = ClaimSource::Pool(9);
    assert_eq!(local.own(), Some(&7));
    assert_eq!(remote.own(), None);
}

#[test]
fn only_standing_classified_members_read_a_summary() {
    assert!(!needs_summary(false, false));
    assert!(!needs_summary(false, true));
    assert!(!needs_summary(true, false));
    assert!(needs_summary(true, true));
}
