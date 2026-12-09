// Pass C4 `membership_step`: laws of `MembershipAgent::renew_once`'s pure steps
// (`rust/crates/cell/src/membership/renew_step.rs`) and of a published `PoolView`'s snapshot steps
// (`rust/crates/cell/src/membership/snapshot_step.rs`), a4f401bd49. `agent.rs` and `membership.rs` call them, as
// `shells/membership.json` binds; `RTDB.Cell.Membership` states them as `renew`, `install`, `fresh` and `lookup`.
use crate::renew::{RenewState, RenewWriteOutcome, plan_renew, renew_step};
use crate::snapshot::{
    SnapshotView, is_snapshot_fresh, live_by_writer_key, lookup_by_node, lookup_by_writer_key,
    should_install_snapshot, snapshot_fresh,
};
use vstd::prelude::*;

verus! {

// Renewal: only a present foreign record displaces.

pub fn a_displaced_agent_plans_no_write_and_stays_displaced(
    now: i64, prior_expiry: Option<i64>, outcome: RenewWriteOutcome<u64>,
) {
    let current = RenewState::<u64>::Displaced;
    let plan = plan_renew(&current);
    let next = renew_step(&current, now, prior_expiry, outcome);
    assert(plan is None && next is Displaced);
}

pub fn only_a_present_foreign_record_displaces(
    current: RenewState<u64>, now: i64, prior_expiry: Option<i64>, outcome: RenewWriteOutcome<u64>,
)
    requires !(current is Displaced),
{
    let ghost written = outcome;
    let next = renew_step(&current, now, prior_expiry, outcome);
    assert(next is Displaced <==> written is ConflictForeignPresent);
}

pub fn an_advertising_agent_expects_its_own_tag(tag: u64, expires_at: i64) {
    let current = RenewState::Active { tag, expires_at_millis: expires_at };
    let plan = plan_renew(&current);
    assert(plan == Some((Some(tag), Some(expires_at))));
}

// A renewal whose CAS applied but whose reply was lost reads its own record back and adopts it.
pub fn an_unexpired_own_record_is_adopted_live(current: RenewState<u64>, now: i64, prior_expiry: Option<i64>, tag: u64, expires_at: i64)
    requires !(current is Displaced), now < expires_at,
{
    let next = renew_step(&current, now, prior_expiry, RenewWriteOutcome::ConflictOwnPresent { tag, expires_at_millis: expires_at });
    assert(next == RenewState::Active { tag, expires_at_millis: expires_at });
}

pub fn an_expired_own_record_lapses_with_its_tag(current: RenewState<u64>, now: i64, prior_expiry: Option<i64>, tag: u64, expires_at: i64)
    requires !(current is Displaced), expires_at <= now,
{
    let next = renew_step(&current, now, prior_expiry, RenewWriteOutcome::ConflictOwnPresent { tag, expires_at_millis: expires_at });
    assert(next is Lapsed && next->Lapsed_last_tag == Some(tag));
}

// An absent record (an expired record deleted) lapses with no last tag, so the next write is an Absent-CAS.
pub fn an_absent_record_lapses_to_an_absent_cas_rejoin(current: RenewState<u64>, now: i64)
    requires !(current is Displaced),
{
    let planned = plan_renew(&current);
    let prior_expiry = match planned {
        Some((_, prior)) => prior,
        None => None,
    };
    let next = renew_step(&current, now, prior_expiry, RenewWriteOutcome::ConflictAbsent);
    assert(next is Lapsed && next->Lapsed_last_tag is None);
    let plan = plan_renew(&next);
    assert(plan is Some && plan->Some_0.0 is None);
}

pub fn a_transport_error_keeps_an_unexpired_advertisement(tag: u64, expires_at: i64, now: i64)
    requires now < expires_at,
{
    let current = RenewState::Active { tag, expires_at_millis: expires_at };
    let next = renew_step(&current, now, Some(expires_at), RenewWriteOutcome::TransportError);
    assert(next == RenewState::Active { tag, expires_at_millis: expires_at });
}

pub fn a_transport_error_lapses_an_expired_advertisement_at_its_expiry(tag: u64, expires_at: i64, now: i64)
    requires expires_at <= now,
{
    let current = RenewState::Active { tag, expires_at_millis: expires_at };
    let next = renew_step(&current, now, Some(expires_at), RenewWriteOutcome::TransportError);
    assert(next == RenewState::Lapsed { since_millis: expires_at, last_tag: Some(tag) });
}

// Snapshots: monotone installation and three-valued liveness.

pub fn an_older_snapshot_never_replaces_a_newer_one(current: u64, incoming: u64) {
    let install = should_install_snapshot(Some(current), incoming);
    let first = should_install_snapshot(None, incoming);
    assert(install == (current <= incoming));
    assert(first);
}

pub fn freshness_is_the_staleness_bound(updated_at: i64, now: i64, max_staleness: i64)
    requires
        i64::MIN <= now - updated_at <= i64::MAX,
{
    let fresh = is_snapshot_fresh(updated_at, now, max_staleness);
    assert(fresh == (now - updated_at <= max_staleness));
}

pub fn a_missing_snapshot_is_unknown(max_staleness: i64, writer_key: [u8; 32], node: u64, now: i64) {
    let by_key = lookup_by_writer_key(None::<SnapshotView<'_, u64, u64>>, max_staleness, writer_key, now);
    let by_node = lookup_by_node(None::<SnapshotView<'_, u64, u64>>, max_staleness, &node, now);
    assert(by_key is Unknown);
    assert(by_node is Unknown);
}

pub fn a_stale_snapshot_is_unknown_never_absent(
    snapshot: SnapshotView<'_, u64, u64>, max_staleness: i64, writer_key: [u8; 32], node: u64, now: i64,
)
    requires !snapshot_fresh(snapshot.updated_at_millis as int, now as int, max_staleness as int),
{
    let by_key = lookup_by_writer_key(Some(snapshot), max_staleness, writer_key, now);
    let by_node = lookup_by_node(Some(snapshot), max_staleness, &node, now);
    assert(by_key is Unknown);
    assert(by_node is Unknown);
}

pub fn a_fresh_snapshot_without_a_live_match_is_absent(
    snapshot: SnapshotView<'_, u64, u64>, max_staleness: i64, writer_key: [u8; 32], now: i64,
)
    requires
        snapshot_fresh(snapshot.updated_at_millis as int, now as int, max_staleness as int),
        forall|i: int| 0 <= i < snapshot.members@.len()
            ==> !live_by_writer_key(#[trigger] snapshot.members@[i], writer_key, now),
{
    let status = lookup_by_writer_key(Some(snapshot), max_staleness, writer_key, now);
    assert(status is Absent);
}

pub fn live_is_an_unexpired_match_in_a_fresh_snapshot(
    snapshot: SnapshotView<'_, u64, u64>, max_staleness: i64, node: u64, now: i64,
) {
    let status = lookup_by_node(Some(snapshot), max_staleness, &node, now);
    if status is Live {
        assert(snapshot_fresh(snapshot.updated_at_millis as int, now as int, max_staleness as int));
        assert(exists|i: int| 0 <= i < snapshot.members@.len()
            && (#[trigger] snapshot.members@[i]).node == node && now < snapshot.members@[i].expires_at_millis);
    }
}

pub fn a_fresh_snapshot_is_never_unknown(
    snapshot: SnapshotView<'_, u64, u64>, max_staleness: i64, writer_key: [u8; 32], node: u64, now: i64,
)
    requires snapshot_fresh(snapshot.updated_at_millis as int, now as int, max_staleness as int),
{
    let by_key = lookup_by_writer_key(Some(snapshot), max_staleness, writer_key, now);
    let by_node = lookup_by_node(Some(snapshot), max_staleness, &node, now);
    assert(!(by_key is Unknown) && !(by_node is Unknown));
}

}
