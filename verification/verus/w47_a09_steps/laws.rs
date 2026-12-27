//! Fork cuts identify a birth independently of the time a keeper witnessed it.

use crate::lib_w47_step::{Birth, fork_birth, position, retry, system_cut, valid_cut};
use vstd::prelude::*;

verus! {

proof fn fork_preserves_both_cuts(at: u64, as_of: Option<i64>, valid_time: Option<i64>)
    ensures
        position(fork_birth(at, as_of, valid_time)) == Some(at),
        system_cut(fork_birth(at, as_of, valid_time)) == as_of,
        valid_cut(fork_birth(at, as_of, valid_time)) == valid_time,
{
}

proof fn rebuild_fork(birth: Birth, at: u64)
    requires position(birth) == Some(at),
    ensures fork_birth(at, system_cut(birth), valid_cut(birth)) == birth,
{
}

proof fn retry_preserves_fork_evidence(
    first: Birth, next: Birth, through: u64, next_through: u64, database_matches: bool, roots_match: bool,
)
    ensures
        retry(database_matches, first == next, through, next_through, roots_match) <==>
            (database_matches && roots_match && through == next_through
                && position(first) == position(next)
                && system_cut(first) == system_cut(next)
                && valid_cut(first) == valid_cut(next)),
{
    if let Some(at) = position(first) {
        if position(next) == Some(at) {
            rebuild_fork(first, at);
            rebuild_fork(next, at);
        }
    }
}

}
