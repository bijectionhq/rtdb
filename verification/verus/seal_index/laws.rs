//! The archive of seals names each pack once and loses none.

use super::archive_prefix::archive_range;
use super::index_step::{Place, let_go, ordered, place, seek};
use super::kept::{Entry, accounted, first_missing};
use crate::coord::Lsn;
use vstd::prelude::*;

verus! {

/// A writer can skip only positions accounted for by a stored pack or the retired prefix.
fn writer_prefix_skips_no_gap(packs: &[Entry], retired: Lsn, base: Lsn, through: Lsn) -> (out: Option<Lsn>)
    ensures
        out is None ==> forall|at: u64| base.0 <= at <= through.0 ==>
            #[trigger] accounted(packs@, retired.0, at),
        out matches Some(next) ==> base.0 <= next.0 <= through.0
            && forall|at: u64| base.0 <= at < next.0 ==> #[trigger] accounted(packs@, retired.0, at),
{
    first_missing(packs, retired, archive_range(base, through))
}

/// SEAL-INDEX-1: the pack that the search names is the only one that can hold the position.
fn no_other_pack_holds_it(packs: &[Entry], retired: Lsn, position: Lsn) -> (at: usize)
    requires ordered(packs@, retired.0),
    ensures forall|i: int| 0 <= i < packs@.len() && (#[trigger] packs@[i]).range.first.0 <= position.0 <= packs@[i].range.last.0 ==> i == at,
{
    let at = seek(packs, retired, position);
    proof {
        assert forall|i: int| 0 <= i < packs@.len() && (#[trigger] packs@[i]).range.first.0 <= position.0 <= packs@[i].range.last.0
            implies i == at by {
            if i > at { assert(packs@[at as int].range.last.0 < packs@[i].range.first.0); }
        }
    }
    at
}

/// SEAL-INDEX-2: a pack that overlaps one of the index is never taken in beside it.
fn no_position_is_held_twice(packs: &[Entry], retired: Lsn, pack: Entry, Ghost(held): Ghost<int>) -> (out: Place)
    requires
        ordered(packs@, retired.0), 0 <= held < packs@.len(), packs@[held] != pack,
        pack.range.first.0 <= packs@[held].range.last.0, packs@[held].range.first.0 <= pack.range.last.0,
    ensures !(out is At),
{
    let out = place(packs, retired, pack);
    proof {
        if let Place::At(at_idx) = out {
            let at = at_idx as int;
            let now = packs@.insert(at, pack);
            assert(now[at] == pack);
            if held < at { assert(now[held] == packs@[held]); assert(now[held].range.last.0 < now[at].range.first.0); }
            else { assert(now[held + 1] == packs@[held]); assert(now[at].range.last.0 < now[held + 1].range.first.0); }
        }
    }
    out
}

/// SEAL-INDEX-3: the mark of what was let go never falls, and it never passes a pack that stays.
fn the_mark_passes_no_pack_that_stays(packs: &[Entry], retired: Lsn, count: usize) -> (mark: Lsn)
    requires ordered(packs@, retired.0), count <= packs@.len(),
    ensures retired.0 <= mark.0, forall|i: int| count <= i < packs@.len() ==> mark.0 < (#[trigger] packs@[i]).range.first.0,
{
    match let_go(packs, retired, count) {
        Some(mark) => mark,
        None => {
            proof {
                assert forall|i: int| count <= i < packs@.len() implies retired.0 < (#[trigger] packs@[i]).range.first.0 by {
                    assert(super::index_step::lies(packs@[i], i, retired.0));
                }
            }
            retired
        }
    }
}

}
