//! A walk down a chain of signed segments.

use crate::walk_step::*;
use vstd::prelude::*;

verus! {

/// A segment as a walk holds it: its base, and its end where a successor or a sealed head signed one.
#[derive(Clone, Copy)]
pub struct Stand {
    pub base: u64,
    pub end: Option<u64>,
}

/// A segment that Logkeeper described for the one that a genesis names, with the end that this genesis states.
#[derive(Clone, Copy)]
pub struct Described {
    pub base: u64,
    pub end: u64,
}

/// PREMISE LK-WALK: `below` is the segment that the genesis at `base` names, and its stated end lies right below that base.
/// Logkeeper states it as `next_below` (contract/src/genesis_shape.rs), with the law `one_down` in its area `basis_codec`.
/// That law needs a start of sound shape and segment ids that don't collide. `SegmentReads::genesis` checks the shape. The
/// read of a hot head, or of an End with a last segment, doesn't, so there the sound shape is a premise of this area.
/// Logkeeper checks it in `read_slot` since acd8563cf, so the next pin of Logkeeper makes it a fact of the read.
pub open spec fn descends(base: u64, below: Described) -> bool { below.end + 1 == base }

/// The base of the segment right above the `i`th one that was described.
pub open spec fn above(start: Stand, chain: Seq<Described>, i: int) -> u64 {
    if i == 0 { start.base } else { chain[i - 1].base }
}

pub open spec fn chained(start: Stand, chain: Seq<Described>) -> bool {
    forall|i: int| 0 <= i < chain.len() ==> #[trigger] descends(above(start, chain, i), chain[i])
}

pub open spec fn holds(stand: Stand, at: u64) -> bool {
    stand.base <= at && (stand.end matches Some(end) ==> at <= end)
}

/// The walk over the segments below `start`, in the order in which Logkeeper described them.
pub fn a_walk_stops_where_the_position_lies(at: u64, start: Stand, chain: &[Described]) -> (found: Option<Stand>)
    requires
        chained(start, chain@),
        start.end matches Some(end) ==> at <= end,
    ensures found matches Some(stand) ==> holds(stand, at),
{
    let mut stand = start;
    let mut i = 0;
    loop
        invariant
            i <= chain@.len(),
            chained(start, chain@),
            stand.base == above(start, chain@, i as int),
            stand.end matches Some(end) ==> at <= end,
        decreases chain@.len() - i,
    {
        match turn(at, stand.base, i < chain.len()) {
            Turn::Here => return Some(stand),
            Turn::BeforeChain => return None,
            Turn::Below => {
                let below = chain[i];
                assert(descends(above(start, chain@, i as int), chain@[i as int]));
                stand = Stand { base: below.base, end: Some(below.end) };
                i += 1;
            }
        }
    }
}

}
