// What the callers of `basis_held` rely on.
use crate::basis_held::*;
use vstd::prelude::*;

verus! {

/// A guard and a witness since one basis of the judged history find it held together or not at all.
pub(crate) fn a_guard_and_a_witness_agree(since: u64, raised: Option<u64>, retired: Option<u64>, head: u64) -> (out: (Option<u64>, bool))
    requires since <= head,
    ensures out.0 is None <==> out.1,
{
    (retired_floor(since, raised, retired, head), is_held(since, head, raised, retired))
}

/// A guard that starts again at the floor it was told is not refused again, while no frontier passes the head.
pub(crate) fn a_guard_that_starts_again_at_the_head_is_held(raised: Option<u64>, retired: Option<u64>, head: u64) -> (out: Option<u64>)
    requires raised matches Some(at) ==> at <= head, retired matches Some(at) ==> at <= head,
    ensures out is None,
{
    retired_floor(head, raised, retired, head)
}

}
