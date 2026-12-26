use vstd::prelude::*;

use crate::{family_step as family, ingress_call_step as feed};
use crate::ingress_step::{authorizing_pool, key_claim, handed_on, needs_witness, writer_read_verb, KeyClaim, WriterRead};
use crate::ingress_step::{slot_action, Slot};
use crate::table::{is_mutating, is_repeatable, work, Verb};
use crate::route_step::{PoolRpc, ingress_only, owner_feed, pool_feature};
use crate::pool_relay_step as relay;
use crate::pool_rule::{check_sole_header, read_selector, selector_fields, Selector};

verus! {

/// The service prefix cannot shift the method boundary, even when it contains other slashes.
fn method_frame_round_trip(path: &[u8], start: usize)
    requires
        0 < start <= path@.len(),
        path@[start as int - 1] == 47,
        forall|i: int| start <= i < path@.len() ==> #[trigger] path@[i] != 47,
{
    match crate::ingress_step::method_start(path) {
        None => assert(false),
        Some(found) => {
            if found < start { assert(path@[start as int - 1] != 47); }
            if start < found { assert(path@[found as int - 1] != 47); }
            assert(found == start);
        },
    }
}

/// The same two checks used on the constant path table make client authority exact on raw bytes.
fn path_bytes_authorize_home(
    path: &[u8], feeds: (&[u8], &[u8]), private: (&[u8], &[u8]), exchanges: (&[u8], &[u8]),
    target: u64, home: u64,
) {
    if relay::owner_paths(feeds, private, exchanges) && relay::family_paths(private, exchanges) {
        let rpc = crate::route_step::classify(path, feeds, private, exchanges);
        let internal = ingress_only(rpc);
        let feature = pool_feature(rpc, false, true);
        let route = authorizing_pool(internal, feature.is_some(), &target, Some(&home));
        assert(internal <==> relay::member(path@, relay::paths(private)));
        assert(feature == Some(true) <==> path@ == private.1@ || relay::member(path@, relay::paths(exchanges)));
        assert(route is Ok <==> relay::member(path@, relay::paths(feeds)) || relay::member(path@, relay::paths(exchanges)));
    }
}

/// M59 at the decoded field boundary.
/// An explicit home remains a claim even if it equals the destination.
/// The certificate must authorize the original claim, and only a crossing needs the relay feature.
fn selector_authority(
    path: &[u8], owners: (&[u8], &[u8]), private: (&[u8], &[u8]), members: (&[u8], &[u8]),
    target: u64, home: Option<u64>, extra: Option<(u64, Option<u64>)>,
) {
    let selector = match home {
        None => Selector::Direct(target),
        Some(pool) => Selector::Through { destination: target, home: pool },
    };
    let fields = selector_fields(selector);
    let single = check_sole_header(Some(fields), extra);
    assert(single is Ok <==> extra is None);
    if let Ok((named, claim)) = single {
        let parsed = match claim {
            None => None,
            Some(pool) => Some(Ok::<u64, ()>(pool)),
        };
        let opened = read_selector(named, parsed);
        assert(opened is Ok);
        if let Ok(route) = opened {
            let (destination, authorized) = selector_fields(route);
            assert(destination == target && authorized == home);
            if relay::owner_paths(owners, private, members) && relay::family_paths(private, members) {
                let rpc = crate::route_step::classify(path, owners, private, members);
                let internal = ingress_only(rpc);
                let feature = pool_feature(rpc, false, true);
                let trust = authorizing_pool(internal, feature.is_some(), &destination, authorized.as_ref());
                assert(trust is Ok <==> !relay::member(path@, relay::paths(private)) && (
                    home is None || relay::member(path@, relay::paths(owners)) || relay::member(path@, relay::paths(members))
                ));
                if let Ok(pool) = trust {
                    let required = crate::ingress_step::relay_requirement(*pool != destination, feature);
                    match home {
                        None => assert(*pool == target && required is None),
                        Some(origin) => {
                            assert(*pool == origin);
                            assert(required is None <==> origin == target);
                            assert(origin != target ==> required == Some(relay::member(path@, relay::paths(members))));
                        },
                    }
                }
            }
        }
    }
}

/// A client may name a home only for an owner feed or a member exchange.
/// A private probe cannot use its family feature to acquire client authority.
fn pool_path_authority(rpc: PoolRpc, target: u64, home: u64) {
    let private = ingress_only(rpc);
    let owner = owner_feed(rpc);
    let feature = pool_feature(rpc, false, true);
    let route = authorizing_pool(private, feature.is_some(), &target, Some(&home));
    assert(route is Ok <==> (owner || rpc is MemberExchange));
    if let Ok(pool) = route {
        let required = crate::ingress_step::relay_requirement(*pool != target, feature);
        assert(*pool == home);
        assert(home == target ==> required is None);
        assert(home != target ==> required == Some(!owner));
    }
}

/// One probe compares the trimmed field and consumes exactly one separator, even for an empty field.
fn header_probe_advances(names: &[u8], from: usize, feature: &[u8])
    requires from <= names@.len(),
{
    let end = family::name_end(names, from);
    let start = family::name_start(names, from, end);
    let stop = family::name_stop(names, start, end);
    let found = family::names_feature(names, start, stop, feature);
    assert(from <= start <= stop <= end <= names@.len());
    assert(found <==> family::spells(names@, start as int, stop as int, feature@));
    if start < stop {
        assert(!family::blank(names@[start as int]) && !family::blank(names@[stop - 1]));
    }
    match family::next_name(names.len(), end) {
        Some(next) => {
            assert(from < next <= names@.len() && next == end + 1);
            assert(names@[next - 1] == 44);
        },
        None => { assert(end == names@.len()); },
    }
}

/// A member path dispatches only a named operation and only a family-subject read opens a scan.
fn family_dispatch(page: bool, probe: bool, subjects: bool) {
    let member = family::member_exchange(page, probe);
    let read = family::read_exchange(subjects);
    assert(member is Refused <==> !page && !probe);
    assert(member is Page <==> page);
    assert(member is BindingProbe <==> !page && probe);
    assert(read is Stream <==> !subjects);
}

/// A typed failure of a live exchange survives even when the code alone would refuse a capability probe.
fn live_failure_preserves_details(denied: bool, unimplemented: bool, details: usize) {
    let live = crate::ingress_step::relay_absent(false, denied, unimplemented, details);
    let probing = crate::ingress_step::relay_absent(true, denied, unimplemented, details);
    let exchange = family::failure(live);
    let capability = family::failure(probing);
    assert(details > 0 ==> exchange is Told);
    assert(exchange is Unsupported ==> capability is Unsupported);
    assert(capability is Unsupported <==> denied || unimplemented);
}

/// Delivery of a command error preserves the attempted pin and the exact failure.
fn feed_failure_keeps_the_claim(asked: bool, error: u64) {
    let claimed = feed::feed_claim(asked, true, false);
    let ending = feed::feed_end::<u64, ()>(Ok(error));
    assert(claimed == asked && ending == Err::<(), u64>(error));
}

/// A full cache shares the in-flight dial and its live connection, then demands eviction on closure.
fn closed_slots_cannot_reuse_a_handshake(key: u64, limit: usize) {
    let pending = slot_action(Some((key, None)), limit, limit);
    let live = slot_action(Some((key, Some(false))), limit, limit);
    let closed = slot_action(Some((key, Some(true))), limit, limit);
    assert(pending == Slot::Reuse(key) && live == pending);
    assert(closed is EvictOldest);
}

/// An admitted end is a single witnessed response with the very witness that the origin returned.
fn family_end_is_witnessed(reply: Option<u64>, witness: Option<u64>) {
    let finished = crate::ingress_step::finished_scan(reply, witness);
    if let Some((page, proof_value)) = finished {
        let verdict = crate::ingress_step::answer(Some(proof_value), false, true, false);
        assert(reply == Some(page));
        assert(verdict == crate::ingress_step::Answer::Check(proof_value));
        assert(witness == Some(proof_value));
    } else {
        assert(reply is None || witness is None);
    }
}

/// Every remote scan step would also pass the client member check on the receiving exchange.
pub(crate) fn remote_steps_are_client_exchanges(same_pool: bool, delegated: bool, route: Option<bool>) {
    let remote = crate::ingress_step::remote_member(same_pool, delegated, route);
    let client = crate::ingress_step::client_member(delegated, route.is_some());
    assert(remote ==> client && !same_pool && route == Some(true));
    assert(delegated ==> !client && !remote);
}

/// A bounded writer reply can keep its body only after checking a unique witness.
pub(crate) fn a_writer_body_requires_a_unique_witness(read: WriterRead, first: Option<u64>, extra: bool, terminal: bool) {
    let bounded = needs_witness(writer_read_verb(read));
    let out = crate::ingress_step::answer(first, extra, bounded, terminal);
    assert(!(out is Plain));
    assert(out is StatusOnly ==> terminal && first is None);
    assert(extra ==> out is Refuse);
    assert(out is Check ==> first is Some && !extra);
}

/// The ingress never settles a lost call that can change state.
pub(crate) fn a_lost_change_is_never_settled(verb: Verb)
    requires !(work(verb) is Reads),
{
    let out = handed_on(Some(is_mutating(verb))).effect();
    assert(out is MayHaveApplied);
}

/// The ingress does not know what a path without a verb does.
pub(crate) fn an_unknown_path_is_never_settled() {
    let out = handed_on(None).effect();
    assert(out is MayHaveApplied);
}

/// A keyed write and an order stay unsettled, and once one is sent the ingress does not claim that nothing was appended.
pub(crate) fn a_keyed_write_is_never_settled(verb: Verb, sent: bool)
    requires work(verb) is ChangesUnderKey || work(verb) is ChangesByOrder,
{
    let out = key_claim(is_repeatable(verb), sent);
    assert(!(out is Unkeyed));
    assert(sent ==> out is Unsettled);
}

/// The client may use another pool only through its home, and only where the pools carry the path for one another.
pub(crate) fn only_a_crossing_path_trusts_the_home(private: bool, target: u64, home: u64) {
    let out = authorizing_pool(private, false, &target, Some(&home));
    assert(out is Err);
}

/// An admitted call across pools never drops the feature that made that route legal.
fn a_crossing_carries_its_feature(target: u64, home: u64, feature: Option<u64>) {
    let route = authorizing_pool(false, feature.is_some(), &target, Some(&home));
    if let Ok(pool) = route {
        let header = crate::ingress_step::relay_requirement(*pool != target, feature);
        assert(home != target ==> header is Some && header == feature);
        assert(home == target ==> header is None);
    }
}

/// A call that names no home is authorized on the pool that serves it.
pub(crate) fn a_plain_call_is_authorized_on_its_target(crosses: bool, target: u64) {
    let out = authorizing_pool(false, crosses, &target, None);
    assert(out matches Ok(pool) && *pool == target);
}

/// Every read of a writer port leaves only under a keeper witness.
pub(crate) fn a_writer_read_needs_a_witness(read: WriterRead) {
    let out = needs_witness(writer_read_verb(read));
    assert(out);
}

/// No answer of a call that changes state waits for a witness.
pub(crate) fn only_a_read_needs_a_witness(verb: Verb) {
    let out = needs_witness(verb);
    assert(out ==> work(verb) is Reads);
}

/// The executor of a writer read hands its handler a call that cannot append, so its verb is a read.
pub(crate) fn a_writer_read_changes_nothing(read: WriterRead) {
    let out = is_mutating(writer_read_verb(read));
    assert(!out);
}

}
