//! Composition laws for the decisions used by the six production callers.

use crate::{admission_step, ast_step, minted_step, endpoint_step, net_step, read_step};
use vstd::prelude::*;

verus! {

/// M59. Reopening an advertisement preserves the listener name and its allocation policy.
fn memory_name_round_trip(scheme: &[u8], name: &[u8], address: &[u8])
    requires address@ == scheme@ + name@,
{
    assert(address@.subrange(0, scheme@.len() as int) =~= scheme@);
    match endpoint_step::memory_offset(address, scheme) {
        Some(start) => {
            let reopened = address.split_at(start).1;
            assert(reopened@ =~= name@);
            assert(name@.len() > 0);
            let original = net_step::ephemeral(name);
            let recovered = net_step::ephemeral(reopened);
            assert(original == recovered);
        },
        None => assert(name@.len() == 0),
    }
}

/// M59. Every accepted name re-encodes to the complete address.
fn memory_name_reencodes(address: &[u8], scheme: &[u8]) {
    if let Some(start) = endpoint_step::memory_offset(address, scheme) {
        let suffix = address.split_at(start).1;
        assert(suffix@.len() > 0);
        assert(scheme@ + suffix@ =~= address@);
    }
}

/// The byte tested at any offset of an admitted host cannot start a second address component.
fn host_has_no_inner_component(host: &[u8], port: u16, blank: bool, at: usize) {
    let accepted = endpoint_step::names_endpoint(port, host, blank);
    if accepted && at < host.len() {
        let delimiter = endpoint_step::reserved(host[at]);
        assert(!delimiter && port > 0 && !blank);
    }
}

/// Resolving the name and failing an earlier address both spend the same deadline.
fn retries_cannot_renew_a_dial(start: u128, budget: u128, resolved: u128, retry: u128)
    requires start <= resolved <= retry,
{
    let deadline = start.saturating_add(budget);
    let first = deadline.saturating_sub(resolved);
    let remaining = deadline.saturating_sub(retry);
    let initial = net_step::may_dial(first);
    let again = net_step::may_dial(remaining);
    assert(again <==> retry < deadline);
    assert(again ==> initial && remaining <= first);
    assert(again ==> retry as int - start + remaining <= budget);
    assert(again && resolved < retry ==> remaining < first);
}

/// A ready expiry timer vetoes even a sample that was live on all three clocks.
fn io_requires_a_live_sample_and_pending_timer(
    closed: bool, regressed: bool, reversed: bool, due: bool, elapsed: u128, lifetime: u128,
    usable: bool, wall: i64, endpoint: i64, ready: bool,
) {
    let ordered = net_step::tick_window(regressed, reversed, due);
    let current = net_step::peer_window(elapsed, lifetime, usable, wall, endpoint);
    let timer = if !closed && ordered && current { Some(ready) } else { None };
    let pass = net_step::io_after_poll(timer);
    assert(pass <==> (!closed && !regressed && !reversed && !due && elapsed < lifetime
        && usable && wall < endpoint && !ready));
}

/// A transport may consume any prefix of what it was offered, including nothing.
/// The consumed bytes and an unshortened retry reconstruct the entire original frame.
fn partial_write_reassembles(buf: &[u8], short: bool, written: usize) {
    let offered = net_step::write_prefix(buf, short);
    if written <= offered.len() {
        let sent = offered.split_at(written).0;
        let remaining = buf.split_at(written).1;
        let retry = net_step::write_prefix(remaining, false);
        assert(sent@ =~= buf@.subrange(0, written as int));
        assert(sent@ + retry@ =~= buf@);
    }
}

/// Read room and write credit agree. Neither a partial transfer nor a second short offer loses the tail.
fn successive_short_transfers(frame: &[u8], first: usize, second: usize) {
    let offered = net_step::write_prefix(frame, true);
    match net_step::short_part(frame.len()) {
        None => assert(offered@ == frame@),
        Some(room) => assert(offered@.len() == room && room > 0),
    }
    if first <= offered.len() {
        let sent = offered.split_at(first).0;
        let rest = frame.split_at(first).1;
        let again = net_step::write_prefix(rest, true);
        if second <= again.len() {
            let next = again.split_at(second).0;
            let tail = rest.split_at(second).1;
            assert(sent@ =~= frame@.subrange(0, first as int));
            assert(next@ =~= rest@.subrange(0, second as int));
            assert(next@ + tail@ =~= rest@);
            assert(sent@ + rest@ =~= frame@);
            assert(sent@ + (next@ + tail@) == frame@);
            assert(first as int + second + tail@.len() == frame@.len());
        }
    }
}

/// Both listener policies retain precisely the admitted trust store.
fn clients_use_the_imported_store<T>(anchors: usize, imported: T, mandatory: bool) {
    let admitted = net_step::nonempty_store(anchors, imported);
    match admitted {
        None => { assert(anchors == 0); }
        Some(store) => {
            let policy = net_step::chain_policy(store, mandatory);
            let selected = net_step::client_checks(&policy);
            assert(anchors > 0);
            assert(selected matches Some(actual) && *actual == imported);
        }
    }
}

/// Making presentation optional retains the exact chain verifier and admission callback.
fn configured_clients_keep_checks<T>(checks: T, mandatory: bool) {
    let policy = net_step::chain_policy(checks, mandatory);
    let required = net_step::client_mandatory(&policy);
    let selected = net_step::client_checks(&policy);
    assert(required == mandatory);
    assert(selected matches Some(actual) && *actual == checks);
}

/// A frontier gives back the recorded time that it stores, and no two recorded times are stored alike.
proof fn a_frontier_keeps_the_recorded_time(system_time: i64, one: i64, other: i64)
    ensures
        read_step::stored(read_step::recorded(system_time)) == system_time,
        read_step::recorded(one) == read_step::recorded(other) ==> one == other,
{
}

/// The horizon of a minted key is always a time that a frontier can hold, and minting it again changes nothing.
proof fn a_minted_horizon_is_a_recorded_time(horizon: i64)
    ensures
        read_step::recorded(minted_step::minted(horizon)) is Some,
        minted_step::minted(minted_step::minted(horizon)) == minted_step::minted(horizon),
{
}

/// A reservation that begins later never ends earlier, and one that begins before the end of time stands when it begins.
proof fn a_later_reservation_ends_no_earlier(began: i64, later: i64)
    requires began <= later,
    ensures
        admission_step::ends_at(began) <= admission_step::ends_at(later),
        began < i64::MAX ==> net_step::stands(true, began, admission_step::ends_at(began) as i64),
{
}

/// A certificate that stands at a time stood at each earlier one.
proof fn a_standing_certificate_stood_before(usable: bool, earlier: i64, now: i64, end: i64)
    requires earlier <= now, net_step::stands(usable, now, end),
    ensures net_step::stands(usable, earlier, end),
{
}

/// An anonymous function needs the same parameters in whichever order its placeholders are met, and never more than there are places.
proof fn parameters_ignore_the_order_of_placeholders(found: usize, one: usize, other: usize)
    requires found == 0 || ast_step::is_place(found), ast_step::is_place(one), ast_step::is_place(other),
    ensures
        ast_step::needs(ast_step::needs(found, one), other) == ast_step::needs(ast_step::needs(found, other), one),
        ast_step::is_place(ast_step::needs(ast_step::needs(found, one), other)),
{
}

}
