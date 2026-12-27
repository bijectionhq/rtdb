use vstd::prelude::*;

use crate::ingress_call_step as feed;
use crate::ingress_step::{authorizing_pool, key_claim, handed_on, needs_witness, writer_read_verb, KeyClaim, WriterRead};
use crate::pool_connections_step::{slot_action, Slot};
use crate::table::{is_mutating, is_repeatable, work, Verb};
use crate::route_step::{PoolRpc, member_probe, owner_feed, pool_feature};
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

/// The check that is used on the constant path table makes client authority exact on raw bytes.
fn path_bytes_authorize_home(path: &[u8], feed_path: &[u8], probe_path: &[u8], target: u64, home: u64) {
    if !relay::same_path(feed_path, probe_path) {
        let rpc = crate::route_step::classify(path, feed_path, probe_path);
        let internal = member_probe(rpc);
        let feature = pool_feature(rpc, true);
        let route = authorizing_pool(feature.is_some(), &target, Some(&home));
        assert(internal <==> path@ == probe_path@);
        assert(feature == Some(true) <==> path@ == feed_path@);
        assert(route is Some <==> path@ == feed_path@);
        assert(route is Some ==> !internal);
    }
}

/// M59 at the decoded field boundary.
/// An explicit home remains a claim even if it equals the destination.
/// The certificate must authorize the original claim, and only a crossing needs the relay feature.
fn selector_authority(
    path: &[u8], owner: &[u8], probe: &[u8],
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
            let rpc = crate::route_step::classify(path, owner, probe);
            let feature = pool_feature(rpc, true);
            let trust = authorizing_pool(feature.is_some(), &destination, authorized.as_ref());
            assert(trust is Some <==> (home is None || path@ == owner@));
            if let Some(pool) = trust {
                let required = crate::ingress_step::relay_requirement(*pool != destination, feature);
                match home {
                    None => assert(*pool == target && required is None),
                    Some(origin) => {
                        assert(*pool == origin);
                        assert(required is None <==> origin == target);
                        assert(origin != target ==> required == Some(true));
                    },
                }
            }
        }
    }
}

/// A client may name a home only for an owner feed. A probe of a member crosses no pools.
fn pool_path_authority(rpc: PoolRpc, target: u64, home: u64) {
    let probe = member_probe(rpc);
    let owner = owner_feed(rpc);
    let feature = pool_feature(rpc, true);
    let route = authorizing_pool(feature.is_some(), &target, Some(&home));
    assert(route is Some <==> owner);
    assert(probe ==> route is None);
    if let Some(pool) = route {
        let required = crate::ingress_step::relay_requirement(*pool != target, feature);
        assert(*pool == home);
        assert(home == target ==> required is None);
        assert(home != target ==> required == Some(true));
    }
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
pub(crate) fn only_a_crossing_path_trusts_the_home(target: u64, home: u64) {
    let out = authorizing_pool(false, &target, Some(&home));
    assert(out is None);
}

/// An admitted call across pools never drops the feature that made that route legal.
fn a_crossing_carries_its_feature(target: u64, home: u64, feature: Option<u64>) {
    let route = authorizing_pool(feature.is_some(), &target, Some(&home));
    if let Some(pool) = route {
        let header = crate::ingress_step::relay_requirement(*pool != target, feature);
        assert(home != target ==> header is Some && header == feature);
        assert(home == target ==> header is None);
    }
}

/// A call that names no home is authorized on the pool that serves it.
pub(crate) fn a_plain_call_is_authorized_on_its_target(crosses: bool, target: u64) {
    let out = authorizing_pool(crosses, &target, None);
    assert(out matches Some(pool) && *pool == target);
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
