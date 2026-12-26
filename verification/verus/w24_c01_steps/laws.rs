//! Composition laws for the decisions used by the four production callers.

use crate::{feed_step, frame_step, otlp_step, purge_step, transition_step};
use vstd::prelude::*;

verus! {

fn attach_wins_discard(id: u128, child: u128, root: Option<u128>) {
    let bound = transition_step::reserved_child(id, child, root);
    let parked = transition_step::born_discard(id, child, root, Some(false));
    let attached = transition_step::born_discard(id, child, root, Some(true));
    let direct = transition_step::born_discard(id, child, root, None);
    assert((parked is End) == bound);
    assert((attached is KeepAttached) == bound);
    assert((direct is NoReservation) == bound);
    assert(!(attached is End) && !(direct is End));
    assert(!bound ==> parked is WrongChild && attached is WrongChild && direct is WrongChild);
}

/// Two headers that state one length are one header, so a protocol name has one encoding.
proof fn a_length_has_one_header(high: u8, low: u8, other_high: u8, other_low: u8)
    requires frame_step::stated(high, low) == frame_step::stated(other_high, other_low),
    ensures high == other_high, low == other_low,
{
}

/// A frame that a writer keeps within the limit is one that a reader with the same limit takes, and its name ends within it.
proof fn a_written_frame_is_admitted(protocol: nat, body: nat, limit: int)
    requires frame_step::framed(protocol as int, body as int) <= limit,
    ensures
        frame_step::admitted(frame_step::framed(protocol as int, body as int), limit),
        2 + protocol <= frame_step::framed(protocol as int, body as int),
{
}

/// The room for a request does not depend on whether a tag or the next row is charged first.
proof fn a_charge_ignores_the_order_of_rows_and_tags(held: int, name: int, key: int, value: int)
    ensures
        otlp_step::with_tag(otlp_step::with_row(held, name), key, value)
            == otlp_step::with_row(otlp_step::with_tag(held, key, value), name),
{
}

/// One more observation in the overflow bucket counts once.
proof fn a_last_bucket_adds_its_observations(buckets: Seq<u64>, last: u64)
    ensures otlp_step::total(buckets.push(last)) == otlp_step::total(buckets) + last,
{
    assert(buckets.push(last).drop_last() =~= buckets);
}

/// A batch never fails more points than it had, whatever a destination says.
proof fn a_batch_fails_no_more_than_it_sent(count: u64, rejected: u64)
    ensures otlp_step::refused(count, rejected) <= count,
{
}

fn a_mark_stays_in_the_history(marker: u64, cut: u64, later: u64) {
    let seen = transition_step::marked_by(marker, cut);
    let kept = transition_step::marked_by(marker, later);
    assert(seen && cut <= later ==> kept);
}

fn a_quiet_control_kept_its_database_and_head(same: bool, before: u64, after: u64) {
    let turn = transition_step::after_control(same, before, after);
    let head = transition_step::holds_head(Some(before), after);
    assert((turn is Trim) == (same && head));
}

fn a_sealed_database_never_closes_again(leases: usize) {
    let available = purge_step::member_is_open(true, leases);
    assert(!available);
}

fn a_direct_child_has_one_retained_birth(owners: usize, parent: bool, at: u64, other: u64) {
    let active = purge_step::history_retained(owners);
    let root = purge_step::registered_root(Some(true));
    let absent = purge_step::registered_root(None);
    let child = purge_step::direct_child(owners, parent, Some(at), other);
    let missing = purge_step::direct_child(owners, parent, None, other);
    assert(!root && !absent && !missing);
    assert(child == (active && parent && at == other));
}

fn settlement_does_not_release_retained_keys(owners: usize, keys: bool) {
    let peers = purge_step::scan_peers(2);
    let pending = purge_step::awaiting_member(Some(owners));
    let settled = purge_step::awaiting_member(None);
    let before = purge_step::erase_status_is_pending(pending, keys);
    let after = purge_step::erase_status_is_pending(settled, keys);
    assert(peers && !settled);
    assert(before == (owners > 0 || keys));
    assert(after == keys);
}

fn the_last_key_target_covers_both_erasures(prior: u64, next: u64, told: u64) {
    let latest = purge_step::latest_key_target(prior, next);
    let first = purge_step::release_key_expired(Some(prior), told);
    let second = purge_step::release_key_expired(Some(next), told);
    let both = purge_step::release_key_expired(Some(latest), told);
    assert(both == (first && second));
}

fn an_absent_reading_has_no_restore_target(selected: Option<i64>) {
    let found = transition_step::same_reading(None, selected);
    assert(!found);
}

/// A page that is archived below one tip stays archived when the journal goes on.
proof fn an_archived_page_stays_archived(last: u64, tip: u64, later: u64)
    requires feed_step::archived(last, tip), tip <= later,
    ensures feed_step::archived(last, later),
{
}

}
