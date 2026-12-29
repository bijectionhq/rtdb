// What a later witness can change of the admission of a pin.
use crate::production::{charged_spec, stands_until_spec};
use vstd::prelude::*;

verus! {

/// A held pin as an admission counts it. `selected` says that it belongs to the class or the account asked for, `releases`
/// that the request of the new pin frees it on its commit, and `fence` when that arming settles without a receipt.
pub struct Member { pub expires: int, pub selected: bool, pub releases: bool, pub fence: int }

/// A fence that the witness reaches disarms the pin, so it charges beside its replacement again.
pub open spec fn takes(member: Member, placement: bool, now: int) -> bool {
    charged_spec(now < member.expires, placement, member.releases && now < member.fence)
}

#[verifier::opaque]
pub open spec fn count(members: Seq<Member>, placement: bool, now: int) -> int
    decreases members.len(),
{
    if members.len() == 0 { 0 } else {
        let last = members.last();
        count(members.drop_last(), placement, now) + if last.selected && takes(last, placement, now) { 1int } else { 0int }
    }
}

pub proof fn a_later_witness_below_every_fence_never_raises_the_count(
    members: Seq<Member>, placement: bool, judged: int, carried: int,
)
    requires
        judged <= carried,
        forall|i: int| 0 <= i < members.len() && (#[trigger] members[i]).releases ==> carried < members[i].fence,
    ensures count(members, placement, carried) <= count(members, placement, judged),
    decreases members.len(),
{
    reveal(count);
    if members.len() > 0 {
        let rest = members.drop_last();
        assert forall|i: int| 0 <= i < rest.len() && (#[trigger] rest[i]).releases implies carried < rest[i].fence by {
            assert(rest[i] == members[i]);
        }
        a_later_witness_below_every_fence_never_raises_the_count(rest, placement, judged, carried);
        assert(members.last() == members[members.len() - 1]);
    }
}

/// What the writer orders, the fold accepts: a pin that has a free slot under the witness `judged` holds and has one under
/// every later witness `carried` that its record is sealed with, since that lies below `stands_until`.
pub proof fn what_the_writer_orders_the_fold_accepts(
    members: Seq<Member>, placement: bool, limit: int, judged: int, carried: int,
    expires: i64, held: Option<i64>, fence: Option<i64>,
)
    requires
        judged <= carried < stands_until_spec(expires, held, fence),
        count(members, placement, judged) < limit,
        forall|i: int| 0 <= i < members.len() && (#[trigger] members[i]).releases ==>
            (fence matches Some(first) && first <= members[i].fence),
    ensures
        carried < expires,
        held matches Some(until) ==> carried < until,
        count(members, placement, carried) < limit,
{
    a_later_witness_below_every_fence_never_raises_the_count(members, placement, judged, carried);
}

}
