// What `join` relies on.
use crate::condition_kind::*;
use vstd::prelude::*;

verus! {

/// Two parts whose shares join give the same list, and neither gives a whole condition.
pub(crate) fn two_shares_join_only_in_one_list(shares: &[Option<Share>]) -> (joins: bool)
    requires shares@.len() == 2, shares@[0] is Some, shares@[1] is Some,
    ensures joins ==> shares@[0] == shares@[1] && shares@[0] != Some(Share::Whole),
{
    match joint(shares) {
        Joint::Mixed { .. } => false,
        _ => true,
    }
}

/// No share is dropped: where a publication selects by the guards, the part `at` gives guards or nothing.
pub(crate) fn no_share_is_left_out(shares: &[Option<Share>], at: usize) -> (selects: bool)
    requires at < shares@.len(),
    ensures selects ==> shares@[at as int] is None || shares@[at as int] == Some(Share::Guards),
{
    match joint(shares) {
        Joint::Guards => true,
        _ => false,
    }
}

}
