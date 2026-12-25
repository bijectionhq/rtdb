use crate::{collection::SegmentRetirement, drops, frontier, WitnessedDeadline};
use crate::drops::Held;
use crate::frontier::{
    after_chain, blocks, copies, first_in, follows, last_end, observed_frontier, projects, row_holds, row_links, tight, walked, Link,
    Projection, SegmentCopy,
};
use vstd::prelude::*;

verus! {

/// The drops of the journal account for every position from the first of the log through `through`: linked segments without a gap
/// lead past it, and no copy of a segment that is not settled, or whose key is still leased, starts at it or before.
spec fn cleared(links: Seq<Link>, held: Seq<bool>, through: u64) -> bool {
    exists|start: u64, order: Seq<usize>| {
        &&& first_in(links, links.len() as int, Some(start))
        &&& #[trigger] follows(links, Some(start), order)
        &&& through < after_chain(start, last_end(links, order))
        &&& forall|i: int| 0 <= i < links.len() && #[trigger] held[i] && start <= links[i].end ==> through < links[i].base
    }
}

/// Production judges the frontier of the same journal. A frame that an erase covers never counts as destroyed unless linked drops
/// lead past it, each of them settled and past its leases.
fn a_covered_frame_is_never_destroyed_early<I: Copy, K: Fn(I) -> u128 + Copy, P: Fn(WitnessedDeadline) -> bool + Copy>(
    through: u64, rows: &[(I, SegmentRetirement)], key: K, expired: P,
    Ghost(identity): Ghost<Projection<I, u128>>, Ghost(past): Ghost<Projection<WitnessedDeadline, bool>>,
) -> (out: Result<(), Held>)
    requires projects(key, identity), projects(expired, past),
    ensures out is Ok && 1 <= through ==> cleared(row_links(rows@, identity), row_holds(rows@, past), through),
{
    let cut = frontier::collection(rows, key, expired, Ghost(identity), Ghost(past));
    let out = drops::judge(through, cut, rows, expired);
    proof {
        assert(drops::judges_expiry(expired, past));
        let links = row_links(rows@, identity);
        let held = row_holds(rows@, past);
        let marked = copies(links, held);
        if out is Ok && 1 <= through {
            assert(through < cut);
            assert(observed_frontier(links, marked, cut));
            let (start, order) = choose|start: u64, order: Seq<usize>| {
                &&& first_in(links, links.len() as int, Some(start))
                &&& #[trigger] follows(links, Some(start), order)
                &&& walked(links, start, order)
                &&& tight(marked, marked.len() as int, start, after_chain(start, last_end(links, order)), cut)
            };
            assert forall|i: int| 0 <= i < links.len() && #[trigger] held[i] && start <= links[i].end
                implies through < links[i].base by {
                assert(marked[i] == SegmentCopy { base: links[i].base, end: links[i].end, unsettled: held[i] });
                assert(blocks(marked[i], start));
            }
            assert(follows(links, Some(start), order));
        }
    }
    out
}

/// A journal that shows no beginning of the log destroys nothing, whatever drops it holds.
fn drops_without_a_beginning_destroy_nothing<I: Copy, K: Fn(I) -> u128 + Copy, P: Fn(WitnessedDeadline) -> bool + Copy>(
    through: u64, rows: &[(I, SegmentRetirement)], key: K, expired: P,
    Ghost(identity): Ghost<Projection<I, u128>>, Ghost(past): Ghost<Projection<WitnessedDeadline, bool>>,
)
    requires
        projects(key, identity), projects(expired, past),
        1 <= through,
        forall|i: int| 0 <= i < rows@.len() ==> !(#[trigger] rows@[i]).1.extent.begins_log,
{
    let out = a_covered_frame_is_never_destroyed_early(through, rows, key, expired, Ghost(identity), Ghost(past));
    proof {
        let links = row_links(rows@, identity);
        assert forall|i: int| 0 <= i < links.len() implies !(#[trigger] links[i]).begins_log by {
            assert(!rows@[i].1.extent.begins_log);
        }
        assert(out is Err);
    }
}

}
