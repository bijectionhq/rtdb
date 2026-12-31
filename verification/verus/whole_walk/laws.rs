//! What a reader holds who followed a walk to its end.

use crate::{listing::ListContinuation, listing_walk::*, span_walk::*};
use crate::{key_page::{Disorder, KeyPage, text}, page::Page};
use vstd::prelude::*;

verus! {

fn a_page_after_the_end_is_refused(next: Option<ListContinuation>) -> (out: Option<Astray>)
    ensures out is Some,
{
    let mut walk = ListingWalk::begin();
    let end = walk.take(None);
    assert(end is Ok);
    let result = walk.take(next);
    assert(walk.ended());
    match &result {
        Err(reason) => Some(*reason),
        Ok(_) => None,
    }
}

fn disorder_identifies_a_nonadvancing_key(walk: &KeyPage) -> (out: Option<Disorder>)
    requires walk.valid(),
    ensures out is Some <==> (walk.taken() < walk.keys().len() && !walk.follows(walk.keys()[walk.taken()]@)),
{
    let next = walk.asks();
    match &next {
        Some(Err(reason)) => Some(*reason),
        Some(Ok(_)) => None,
        None => None,
    }
}

/// Every pair of positions accepted in a custody row agrees with the byte order linked by lex_order.
fn custody_names_each_unit_once(units: &[[u8; 32]], a: usize, b: usize) -> (out: bool)
    ensures
        out ==> units@.len() > 0,
        out && a < b < units@.len() ==> units@[a as int] != units@[b as int]
            && crate::lex::precedes(units@[a as int]@, units@[b as int]@),
{
    let accepted = crate::unit_order::canonical(units);
    proof {
        if accepted && a < b < units@.len() {
            let x = units@[a as int]@;
            let y = units@[b as int]@;
            assert(crate::lex::before(x, y));
            crate::lex::order(x, y);
            crate::lex::before_is_precedes(x, y);
        }
    }
    accepted
}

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

/// A store that gives the keys of one listing in order. It gives fewer than it was asked for where it likes, also none, and says
/// whether more follow.
pub trait Ordered {
    spec fn listing(&self) -> Seq<Seq<char>>;

    /// How many keys do not come after `key`.
    spec fn before(&self, key: Option<Seq<char>>) -> int;

    proof fn places(&self)
        ensures
            self.before(None) == 0,
            forall|i: int| 0 <= i < self.listing().len() ==> #[trigger] self.before(Some(self.listing()[i])) == i + 1,
    ;

    fn page(&self, after: Option<&str>, limit: usize) -> (out: Page<String>)
        requires
            0 <= self.before(match after { Some(after) => Some(after@), None => None::<Seq<char>> }) <= self.listing().len(),
        ensures
            ({
                let start = self.before(match after { Some(after) => Some(after@), None => None::<Seq<char>> });
                &&& start + out.items().len() <= self.listing().len()
                &&& out.more() == (start + out.items().len() < self.listing().len())
                &&& forall|i: int| 0 <= i < out.items().len() ==> (#[trigger] out.items()[i])@ == self.listing()[start + i]
            }),
    ;
}

/// **A sweep skips nothing.** It takes as many keys of each page as it likes, saves the last one that it took, and may stop
/// there and come back. Once it hears that its listing is over, it took every key once and in order. `stops` says how many
/// keys it takes at each coming.
fn a_sweep_that_saves_its_place_leaves_no_key_out<S: Ordered>(store: &S, limit: usize, stops: &Vec<usize>) -> (out: Option<Vec<String>>)
    ensures out matches Some(done) ==> done@.len() == store.listing().len()
        && forall|i: int| 0 <= i < done@.len() ==> (#[trigger] done@[i])@ == store.listing()[i],
{
    let mut saved: Option<String> = None;
    let mut done: Vec<String> = Vec::new();
    proof { store.places(); }
    let mut round: usize = 0;
    while round < stops.len()
        invariant
            round <= stops.len(),
            done@.len() <= store.listing().len(),
            store.before(text(saved)) == done@.len(),
            forall|i: int| 0 <= i < done@.len() ==> (#[trigger] done@[i])@ == store.listing()[i],
        decreases stops.len() - round,
    {
        let after: Option<&str> = match &saved { Some(key) => Some(key.as_str()), None => None };
        let page = store.page(after, limit);
        let ghost keys = page.items();
        let ghost start = done@.len() as int;
        let mut walk = KeyPage::begin(after, &page);
        let mut left = stops[round];
        while left > 0
            invariant
                walk.valid(), walk.keys() == keys, walk.more() == page.more(),
                page.more() == (start + keys.len() < store.listing().len()),
                0 <= start, 0 <= walk.taken() <= keys.len(),
                done@.len() == start + walk.taken(),
                start + keys.len() <= store.listing().len(),
                store.before(walk.last()) == done@.len(),
                forall|i: int| 0 <= i < keys.len() ==> (#[trigger] keys[i])@ == store.listing()[start + i],
                forall|i: int| 0 <= i < done@.len() ==> (#[trigger] done@[i])@ == store.listing()[i],
            decreases left,
        {
            let Some(next) = walk.asks() else { break; };
            let Ok(key) = next else { return None; };
            proof {
                store.places();
                assert(key@ == keys[walk.taken()]@);
                assert(key@ == store.listing()[start + walk.taken()]);
            }
            done.push(key.to_owned());
            walk.take();
            left -= 1;
        }
        if walk.is_last() { return Some(done); }
        saved = walk.into_place();
        round += 1;
    }
    None
}

}
