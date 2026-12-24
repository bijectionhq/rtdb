//! What a reader holds who followed a walk to its end.

use crate::{first_open::first_open, listing::ListContinuation, listing_walk::*, span_walk::*};
use vstd::prelude::*;

verus! {

pub struct Answer {
    pub entries: Vec<u64>,
    pub next: Option<ListContinuation>,
}

/// A provider of one listing. How long its pages are is its own choice, and an empty one may name a next place.
pub trait Provider {
    /// The whole listing.
    spec fn run(&self) -> Seq<u64>;

    /// How many entries lie before a place.
    spec fn place(&self, token: Seq<char>) -> int;

    /// Every place that it can name.
    spec fn places(&self) -> Set<Seq<char>>;

    fn page(&self, after: Option<&ListContinuation>) -> (out: Answer)
        requires after matches Some(token) ==> self.places().contains(token.text()),
        ensures
            out.next matches Some(token) ==> self.places().contains(token.text()),
            ({
                let start = match after { Some(token) => self.place(token.text()), None => 0 };
                let stop = match out.next { Some(token) => self.place(token.text()), None => self.run().len() as int };
                0 <= start <= stop <= self.run().len() && out.entries@ == self.run().subrange(start, stop)
            }),
    ;
}

/// Where a page begins, and where it stops.
pub open spec fn from<P: Provider>(port: &P, after: Option<Seq<char>>) -> int {
    match after { Some(token) => port.place(token), None => 0 }
}

pub open spec fn to<P: Provider>(port: &P, next: Option<Seq<char>>) -> int {
    match next { Some(token) => port.place(token), None => port.run().len() as int }
}

/// Every entry once and in its order, whatever the pages are. The reader ends, also where the provider goes round.
fn a_walk_to_its_end_tells_the_whole_listing<P: Provider>(port: &P) -> (out: Option<Vec<u64>>)
    ensures out matches Some(told) ==> told@ == port.run(),
{
    let mut walk = ListingWalk::begin();
    let mut told: Vec<u64> = Vec::new();
    proof { assert(port.run().take(0) =~= Seq::<u64>::empty()); }
    loop
        invariant
            walk.valid(),
            walk.used().subset_of(port.places()),
            walk.after() matches Some(token) ==> port.places().contains(token),
            walk.ended() ==> told@ == port.run(),
            !walk.ended() ==> 0 <= from(port, walk.after()) <= port.run().len()
                && told@ == port.run().take(from(port, walk.after())),
        decreases if walk.ended() { 0int } else { 1 + port.places().len() - walk.used().len() },
    {
        let ghost before = walk;
        let Some(after) = walk.asks() else { return Some(told) };
        let Answer { entries, next } = port.page(after);
        let mut entries = entries;
        let ghost named = text_of(next);
        if walk.take(next).is_err() { return None; }
        told.append(&mut entries);
        proof {
            let (start, stop) = (from(port, before.after()), to(port, named));
            assert(port.run().take(start) + port.run().subrange(start, stop) =~= port.run().take(stop));
            assert(port.run().take(port.run().len() as int) =~= port.run());
            vstd::set_lib::lemma_len_subset(before.used(), port.places());
            vstd::set_lib::lemma_len_subset(walk.used(), port.places());
        }
    }
}

/// The positions that a log holds between two of them.
pub open spec fn positions(first: int, end: int) -> Seq<u64> {
    Seq::new((end - first) as nat, |i: int| (first + i) as u64)
}

/// A reader that acts on each position which the walk takes acted on all of them, once and in order, when the walk is over.
/// `found` is what a port gave, in pages of any length and with whatever faults.
fn a_walk_over_a_span_leaves_no_position_out(first: u64, last: u64, found: &Vec<u64>) -> (out: Option<Vec<u64>>)
    requires first <= last,
    ensures out matches Some(done) ==> done@ == positions(first as int, last + 1),
{
    let mut walk = SpanWalk::over(first, last);
    let mut done: Vec<u64> = Vec::new();
    proof { assert(done@ =~= positions(first as int, first as int)); }
    let mut i: usize = 0;
    while i < found.len()
        invariant
            first <= last, walk.end() == last, i <= found.len(),
            walk.next_at() matches Some(at) ==> first <= at <= last && done@ == positions(first as int, at as int),
            walk.next_at() is None ==> done@ == positions(first as int, last + 1),
        decreases found.len() - i,
    {
        let at = found[i];
        if walk.take(at, at).is_err() { return None; }
        done.push(at);
        proof { assert(done@ =~= positions(first as int, at + 1)); }
        i += 1;
    }
    if walk.asks().is_some() { None } else { Some(done) }
}

/// The loop of a feed page stops for its end only where every live range ended, the last one too.
fn a_page_is_at_its_end_only_when_every_range_is(ended: &Vec<bool>) -> (out: bool)
    ensures out <==> forall|at: int| 0 <= at < ended@.len() ==> #[trigger] ended@[at],
{
    let reported = |at: usize| -> (is: bool)
        requires at < ended@.len(),
        ensures is == ended@[at as int],
    { ended[at] };
    let ghost told = reported;
    match first_open(ended.len(), reported) {
        Some(open) => {
            proof { assert(!ended@[open as int]); }
            false
        }
        None => {
            proof {
                assert forall|at: int| 0 <= at < ended@.len() implies #[trigger] ended@[at] by {
                    let slot = at as usize;
                    assert(told.ensures((slot,), true));
                }
            }
            true
        }
    }
}

}
