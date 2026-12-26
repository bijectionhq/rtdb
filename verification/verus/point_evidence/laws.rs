//! A file that a read leaves out for stored evidence has no row of the id.

use crate::point_evidence::{Complete, Gathered};
use vstd::prelude::*;

verus! {

/// A route from a different pool or branch cannot exclude a file, even for an absent print.
/// A fingerprint collision always keeps the file.
fn exclusions_are_local(
    all: &Complete, lower: u128, upper: u128, asked: u128, same_pool: bool, print: u32,
)
    requires all.well(),
{
    let skipped = all.excludes(lower, upper, asked, same_pool, print);
    let missing = all.lacks(print);
    assert(skipped ==> same_pool && lower <= asked <= upper);
    assert(all.has(print) ==> !skipped);
    assert(same_pool && lower <= asked <= upper ==> skipped == missing);
}

/// The rows of the pages, by the fingerprint of each id.
pub open spec fn prints_of(rows: Seq<u128>, print: spec_fn(u128) -> u32) -> Seq<u32> {
    Seq::new(rows.len(), |k: int| print(rows[k]))
}

/// POINT-EVIDENCE-1. The pages say that they hold `count` rows, and `met` are the rows that a read met on them. If the read
/// keeps evidence, it met `count` rows, and an id whose fingerprint is lacking is none of them.
fn an_id_without_its_fingerprint_has_no_row(count: usize, met: &Vec<u32>, asked: u32,
    rows: Ghost<Seq<u128>>, print: Ghost<spec_fn(u128) -> u32>, id: Ghost<u128>,
) -> (out: bool)
    requires met@ == prints_of(rows@, print@), asked == (print@)(id@),
    ensures out ==> rows@.len() == count && !rows@.contains(id@),
{
    let mut gathered = Gathered::of(count);
    let mut next = 0;
    assert(met@.take(0) =~= Seq::<u32>::empty());
    while next < met.len()
        invariant next <= met@.len(), gathered.gathers(count as nat, met@.take(next as int)),
        decreases met@.len() - next,
    {
        gathered.add(met[next]);
        assert(met@.take(next as int).push(met@[next as int]) =~= met@.take(next + 1));
        next += 1;
    }
    assert(met@.take(next as int) =~= met@);
    match gathered.complete() {
        None => false,
        Some(all) => {
            let lacking = all.lacks(asked);
            proof {
                if lacking && rows@.contains(id@) {
                    let k = choose|k: int| 0 <= k < rows@.len() && rows@[k] == id@;
                    assert(met@[k] == asked);
                    assert(all.has(met@[k]));
                }
            }
            lacking
        }
    }
}

}
