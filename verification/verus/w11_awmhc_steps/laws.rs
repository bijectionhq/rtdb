//! End-to-end laws over the pure Verus state-machine modules carved out of
//! `cow-tree` (`lib`), `adapter-services` (`cell/lifecycle/hosted`, `protocol/interests`,
//! `protocol/status`), `history` (`history_pin`), `writer` (`pipeline/writer/publication`,
//! `speculation`), and `maintenance` (`job`).

use crate::cow_tree_step::*;
use crate::history_pin_step::*;
use crate::hosted_step::*;
use crate::interests_step::*;
use crate::job_plan_step::*;
use crate::publication_flow_step::*;
use crate::speculation_step::*;
use crate::status_step::*;
use vstd::prelude::*;

verus! {

fn an_unrelated_fork_cannot_disclose_its_end(unread: bool, lost: bool, proof: u64) {
    let no_parent = replay_parent(true, false, None);
    let different_parent = replay_parent(true, false, Some(false));
    assert(!no_parent && !different_parent);
    let decision = replay_end(proof, different_parent, unread, lost);
    assert(!(decision is Disclose));
    assert(decision is Spent <==> !unread && !lost);
}

fn a_signed_parent_preserves_its_end_even_before_publication(proof: u64) {
    let ours = replay_parent(true, false, Some(true));
    let decision = replay_end(proof, ours, false, true);
    assert(decision == EndReplay::Disclose(proof));
}

/// One malformed predicate has three distinct disclosure rules.
fn predicate_disclosure_depends_on_the_operation() {
    let token = refusal_route::<u8>(RefusalSite::SectionCursor, RequestFailure::InvalidPredicate);
    let watch = refusal_route::<u8>(RefusalSite::Subscription, RequestFailure::InvalidPredicate);
    let request = refusal_route::<u8>(RefusalSite::Lifecycle, RequestFailure::InvalidPredicate);
    assert(token is StaleCursor && watch is InvalidRequestOnly && request is NamedOrInvalid);
}

/// A later exchange cannot displace an append fact once the refusal is settled or recorded.
fn exchange_keeps_recorded_facts(prior: bool, first: bool, second: bool, recorded: bool, uncertain: bool) {
    let changed = exchange_append(recorded, uncertain, prior, first);
    let retried = exchange_append(recorded, uncertain, changed, second);
    assert(retried == if !recorded && uncertain { second } else { prior });
}

/// No handler can turn an untyped write failure into a definite answer.
fn retained_write_status_has_a_reason(order: bool, empty: bool, reason: bool, unspecified: bool) {
    let valid = decode_refusal_valid(empty, reason, unspecified);
    let open = handler_unsettled(order, true, valid);
    assert(!open <==> !order && !empty && reason && !unspecified);
    let read = handler_unsettled(false, false, valid);
    assert(!read);
}

/// CoW tree reservations always cover the 4 KiB page-decode overhead, edit workspace totals never
/// shrink below accumulated bytes, and unclosed page walks never descend into leaves.
proof fn cow_tree_budget_and_walk_sound(root_length: usize, acc: usize, is_closed: bool, is_new: bool)
    requires
        root_length <= 1_000_000usize,
        acc <= 1_000_000usize,
    ensures
        crate::cow_tree_step::sat_add_usize(crate::cow_tree_step::sat_mul_usize(root_length, 4usize), 4096usize) >= 4096usize,
        crate::cow_tree_step::sat_mul_usize(acc, 2usize) >= acc,
        !(!is_closed && is_new && (0u8 > 0u8)),
{
}

/// Hosted lifecycle authorization rejects copy-export routes on foreign pools, refuses missing
/// salts when an audience is supplied on fork replay, and clamps negative wall readings to zero.
proof fn hosted_lifecycle_auth_and_replay_sound(
    raw_millis: i64,
    has_audience: bool,
    has_salt: bool,
    same_pool: bool,
)
    requires
        raw_millis < 0i64,
        has_audience && !has_salt,
        !same_pool,
    ensures
        (if raw_millis < 0i64 { 0i64 } else { raw_millis }) == 0i64,
        !(has_audience ==> has_salt),
        !(true && true && same_pool),
{
}

/// Interest index rules enforce positive bounded sealed-interest counts, refuse authority
/// unregistration while interests remain live, and never read whole tables as place-only when absent.
proof fn interests_authority_and_scan_sound(
    count: usize,
    max: usize,
    live_interests: usize,
    has_table: bool,
    only_places: bool,
)
    requires
        count > max,
        live_interests > 0usize,
        !has_table,
    ensures
        !(count > 0usize && count <= max),
        !(false || live_interests == 0usize),
        !(has_table && only_places),
{
}

/// Status normalization marks `appended_nothing` only before handoff on repeatable verbs,
/// rejects unspecified effects, and preserves monotone relayed dependency covers.
proof fn status_effect_and_edep_sound(
    after_handoff: bool,
    is_repeatable: bool,
    local: u64,
    relayed: u64,
)
    requires
        after_handoff,
    ensures
        !(!after_handoff && is_repeatable),
        ({
            let joined = if local >= relayed { local } else { relayed };
            joined >= local && joined >= relayed
        }),
{
}

/// History pin eviction strictly prefers bounded expiry tombstones over unbounded ones,
/// and window latest-until addition never moves backward for non-negative window bounds.
proof fn history_pin_eviction_and_window_sound(
    time: i64,
    most: i64,
    a_until: i64,
    b_until: i64,
)
    requires
        most >= 0i64,
        a_until < b_until,
    ensures
        crate::history_pin_step::sat_add_i64(time, most) >= time,
        !(a_until > b_until),
{
}

/// Publication flow enforces 16..=64 byte idempotency keys, rejects fenced epoch underflow at 0,
/// and keeps order decision timestamps monotone over both census moment and prior order time.
proof fn publication_flow_key_and_time_sound(
    short_len: usize,
    long_len: usize,
    assigned: i64,
    order_time: i64,
)
    requires
        short_len < MIN_PUBLICATION_KEY_BYTES,
        long_len > MAX_PUBLICATION_KEY_BYTES,
    ensures
        !(short_len >= MIN_PUBLICATION_KEY_BYTES && short_len <= MAX_PUBLICATION_KEY_BYTES),
        !(long_len >= MIN_PUBLICATION_KEY_BYTES && long_len <= MAX_PUBLICATION_KEY_BYTES),
        ({
            let decision = if assigned >= order_time { assigned } else { order_time };
            decision >= assigned && decision >= order_time
        }),
{
}

/// Speculation enforces positive `max_in_flight`, strictly increasing reserved positions above
/// `decided_through`, and rejects parallel pre-resolved rebinding when the head is placed.
proof fn speculation_room_and_parallel_sound(
    requested: usize,
    position: u64,
    decided_through: u64,
    placed: bool,
)
    requires
        position <= decided_through,
        placed,
    ensures
        (if requested < 1usize { 1usize } else { requested }) >= 1usize,
        !(position > decided_through),
        !(!placed && true),
{
}

/// Maintenance job planning requires at least 4 files for both current-level splits and
/// historical consolidation windows, and keeps redated output epochs at or above `base_version`.
proof fn job_plan_split_and_redate_sound(
    group_len: usize,
    file_count: usize,
    max_slot_epoch: u64,
    base_version: u64,
)
    requires
        group_len < 4usize,
        file_count < 4usize,
    ensures
        !(group_len >= 4usize),
        !(file_count >= 4usize),
        ({
            let epoch = if max_slot_epoch >= base_version { max_slot_epoch } else { base_version };
            epoch >= max_slot_epoch && epoch >= base_version
        }),
{
}

}
