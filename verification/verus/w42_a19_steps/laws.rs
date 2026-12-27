//! How the sender's authority and the two reader roles constrain a peer request.

use crate::ask_step::{Asks, PoolOf, actor_may_ask};
use crate::node_w42_step::{AnalyticalRefusal, FollowerAction, analytical, follower};
use vstd::prelude::*;

verus! {

proof fn readers_agree_on_control_requests(asks: Asks)
    ensures
        (analytical(follower(asks)) is Control) == (asks is Records || asks is Routes),
        (analytical(follower(asks)) is Control) == (follower(asks) is Control),
{
}

proof fn only_control_can_request_a_root_check(asks: Asks, from: PoolOf, same_pool: bool, version: u64)
    requires
        actor_may_ask(PoolOf::Data, from, same_pool, asks),
        follower(asks) == FollowerAction::CheckRoots(version),
    ensures
        from is Control,
        version > 0,
        asks == (Asks::Roots { version }),
        analytical(follower(asks)) == AnalyticalRefusal::ReadsOnly,
{
}

}
