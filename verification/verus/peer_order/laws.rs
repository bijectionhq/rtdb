// What the two tables of a peer request say together.

use vstd::prelude::*;

use crate::ask_step::{may_ask, Asks, PoolOf};
use crate::order_step::{admitted, needs, permits_cache, within_lifetime, Looked, Needs, Seen};

verus! {

/// PEER-ORDER-1: a sender that the records do not hold, no longer hold, or that could not be read gets nothing. The one
/// exception is a starting reader, which only opens the receiver's own served log.
fn only_a_standing_sender_is_served(asks: Asks, starting: bool, from_control: bool, looked: Looked)
    requires !(looked is Stands),
{
    let needed = needs(asks, starting, from_control);
    let served = admitted(needed, looked);
    assert(served ==> asks is KeepClaims && starting);
}

/// PEER-ORDER-2: an entry of the Control roster that was read before admits no order.
fn a_kept_entry_admits_no_order(asks: Asks, starting: bool) {
    let needed = needs(asks, starting, true);
    assert(needed == Needs::Control(Seen::Kept) ==> asks is Read || asks is Roots);
}

fn cached_standing_only_serves_unexpired_reads(asks: Asks, starting: bool, elapsed: u128, left: u128) {
    if let Needs::Control(seen) = needs(asks, starting, true) {
        let reusable = permits_cache(seen) && within_lifetime(elapsed, left);
        assert(reusable ==> elapsed < left && (asks is Read || asks is Roots));
    }
}

/// PEER-ORDER-3: what the certificates let through to a node has a standing that serves it, so the two tables agree.
fn what_the_certificates_admit_can_be_served(own: PoolOf, from: PoolOf, same_pool: bool, writes: bool, asks: Asks, starting: bool)
    requires !(own is Control),
{
    let asked = may_ask(own, from, same_pool, writes, asks);
    let from_control = match from { PoolOf::Control => true, _ => false };
    let needed = needs(asks, starting, from_control);
    let served = admitted(needed, Looked::Stands);
    assert(asked ==> served);
}

/// PEER-ORDER-4: no node, however live, orders a recovery, asks for the key of a pool or tells of new roots.
fn no_node_orders_for_control(starting: bool, version: u64, looked: Looked) {
    let recovery = needs(Asks::Recovery, starting, false);
    let recovers = admitted(recovery, looked);
    assert(!recovers);
    let key = needs(Asks::PoolKey, starting, false);
    let hands_out = admitted(key, looked);
    assert(!hands_out);
    let roots = needs(Asks::Roots { version }, starting, false);
    let rotates = admitted(roots, looked);
    assert(!rotates);
}

/// A recovery image needs both designation and a positive record, including when a lookup fails.
fn image_needs_designation_and_membership(designated: Option<bool>, shipping: bool, published: Option<bool>) {
    let check = crate::order_step::coordinator(designated, shipping);
    let needed = needs(Asks::Image, false, false);
    let answer = match check {
        crate::order_step::Coordinator::CheckMembership => published,
        crate::order_step::Coordinator::Deny => Some(false),
        crate::order_step::Coordinator::NoShipper => None,
    };
    let looked = crate::order_step::standing_of(answer);
    let served = admitted(needed, looked);
    assert(served <==> (designated == Some(true) && published == Some(true)));
}

}
