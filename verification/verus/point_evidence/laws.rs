//! A file that a read leaves out for stored evidence has no row of the id.

use crate::point_evidence::{Complete, Gathered, Publication, after_insertion, learning_charge, publication, released};
use vstd::prelude::*;

verus! {

/// A duplicate cannot consume another route's reservation.
/// Once enough bytes are evicted, the incoming charge restores exactly the retained total plus its own size.
fn publication_after_eviction(pool: usize, rows: usize, held: usize, removed: usize)
    requires removed <= held,
{
    if let Some(charge) = learning_charge(pool, rows) {
        let duplicate = publication(true, pool, held, charge);
        assert(duplicate is AlreadyPresent);
        let remaining = released(held, removed);
        let next = publication(false, pool, remaining, charge);
        if removed >= charge && held <= pool / 64 && held <= 4_194_304 {
            assert(next is Insert);
        }
        if let Publication::Insert(total) = next {
            assert(total + removed == held + charge);
            assert(total <= pool / 64 && total <= 4_194_304);
        } else {
            assert(removed < held);
        }
    }
}

/// Evicting all older routes always makes room for an admitted reservation.
/// Every route kept alongside it remains within both caps.
fn an_admitted_route_fits_after_eviction(pool: usize, rows: usize, held: usize) {
    if let Some(charge) = learning_charge(pool, rows) {
        let alone = after_insertion(pool, 0, charge);
        assert(alone == Some(charge));
        if let Some(total) = after_insertion(pool, held, charge) {
            assert(total == held + 4 * rows + 1024);
            assert(total <= pool / 64 && total <= 4_194_304);
        }
    }
}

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
