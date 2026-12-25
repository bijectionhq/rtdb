//! Which page a read sends for next, and which page that arrives it takes.
//!
//! A seek walks its pages in one order and sends for some of them before it needs them. It passes over a page of one row that
//! is named already. A page that it lost between sending and reading would hide the keys on it, and a page read in the place
//! of another one would hide both. [`SentPages`] is the only place where the two orders meet. The histories of a seek leave a
//! page out only where no row on it still takes one of its versions ([`any_takes`]). The Verus area `page_fetch` mounts this
//! file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a walk does with the first page that it has not sent for.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub(crate) enum Sending {
    /// It names nothing new, so nothing is sent for.
    Pass,
    /// The page on the way will name its row, unless it holds no version for this read.
    Wait,
    Send,
}

/// What a walk does with a page that arrived.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub(crate) enum Arrival {
    /// The walk passed it since it was sent for.
    Passed,
    /// It is the first unread page of the walk.
    Read,
    /// The walk has an unread page before it.
    Astray,
}

/// How far a walk sent for its pages.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) struct SentPages {
    next: usize,
}

#[cfg(verus_keep_ghost)]
verus! {

impl SentPages {
    /// The first page that was neither sent for nor passed over.
    pub(crate) closed spec fn place(self) -> int { self.next as int }

    /// The pages of `flight` are on the way, in the order of the walk, whose first unread page is `unread`. Each page from
    /// there up to the place is on the way or names nothing new.
    pub(crate) open spec fn covers(self, unread: int, flight: Seq<int>, named: spec_fn(int) -> bool) -> bool {
        &&& unread <= self.place()
        &&& forall|i: int, j: int| 0 <= i < j < flight.len() ==> #[trigger] flight[i] < #[trigger] flight[j]
        &&& forall|i: int| 0 <= i < flight.len() ==> #[trigger] flight[i] < self.place()
        &&& forall|page: int| unread <= page < self.place() ==> #[trigger] named(page) || flight.contains(page)
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SentPages {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.place() == 0,
        forall|named: spec_fn(int) -> bool| #[trigger] out.covers(0, Seq::empty(), named),
    ))]
    pub(crate) fn new() -> Self { Self { next: 0 } }

    /// The page to send for next.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.place()))]
    pub(crate) fn next(&self) -> usize { self.next }

    /// The first unread page of the walk is `unread` now.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        forall|from: int, flight: Seq<int>, named: spec_fn(int) -> bool|
            #[trigger] old(self).covers(from, flight, named) && from <= unread ==> final(self).covers(unread as int, flight, named),
    ))]
    pub(crate) fn follow(&mut self, unread: usize) { if self.next < unread { self.next = unread; } }

    /// What becomes of the next page. `named` says that it names nothing new, and `repeats` that it is of the same one row as
    /// the page sent for last.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).place() < usize::MAX,
        ensures
            out is Pass ==> named,
            out is Wait ==> repeats && in_flight,
            final(self).place() == old(self).place() + if out is Pass { 1int } else { 0int },
            forall|unread: int, flight: Seq<int>, known: spec_fn(int) -> bool|
                #[trigger] old(self).covers(unread, flight, known) && (named ==> known(old(self).place()))
                    ==> final(self).covers(unread, flight, known),
    ))]
    pub(crate) fn step(&mut self, named: bool, repeats: bool, in_flight: bool) -> Sending {
        if named {
            self.next += 1;
            return Sending::Pass;
        }
        if repeats && in_flight { return Sending::Wait; }
        Sending::Send
    }

    /// The next page was sent for. Gives its place in the walk.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).place() < usize::MAX,
        ensures
            out == old(self).place(), final(self).place() == out + 1,
            forall|unread: int, flight: Seq<int>, named: spec_fn(int) -> bool|
                #[trigger] old(self).covers(unread, flight, named) ==> final(self).covers(unread, flight.push(out as int), named),
    ))]
    pub(crate) fn sent(&mut self) -> usize {
        let at = self.next;
        self.next += 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|unread: int, flight: Seq<int>, named: spec_fn(int) -> bool| #[trigger] old(self).covers(unread, flight, named)
                implies self.covers(unread, flight.push(at as int), named) by {
                let more = flight.push(at as int);
                assert(more[flight.len() as int] == at);
                assert forall|page: int| unread <= page < self.place() implies #[trigger] named(page) || more.contains(page) by {
                    if page < at && !named(page) {
                        let k = choose|k: int| 0 <= k < flight.len() && flight[k] == page;
                        assert(more[k] == page);
                    }
                }
            }
        }
        at
    }

    /// What becomes of page `at`, the oldest one on the way, where the first unread page is `unread`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Read ==> at == unread,
        out is Passed ==> at < unread,
        forall|flight: Seq<int>, named: spec_fn(int) -> bool|
            #[trigger] self.covers(unread as int, flight, named) && flight.len() > 0 && flight[0] == at && !named(unread as int)
                ==> !(out is Astray),
    ))]
    pub(crate) fn arrived(&self, at: usize, unread: usize) -> Arrival {
        if at < unread { return Arrival::Passed; }
        if at == unread { return Arrival::Read; }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|flight: Seq<int>, named: spec_fn(int) -> bool| #[trigger] self.covers(unread as int, flight, named)
                && flight.len() > 0 && flight[0] == at implies named(unread as int) by {
                if !named(unread as int) {
                    assert(flight.contains(unread as int));
                    let k = choose|k: int| 0 <= k < flight.len() && flight[k] == unread;
                    assert(flight[0] <= flight[k]);
                }
            }
        }
        Arrival::Astray
    }
}

/// Whether one of the rows of `span`, which a page may hold, still takes a version of the page. A span that is none of
/// `rows` rules nothing out.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|row: &T| #[trigger] takes.requires((row,)),
    ensures !out ==> span.0 <= span.1 <= rows@.len()
        && forall|i: int| span.0 <= i < span.1 ==> takes.ensures((&#[trigger] rows@[i],), false),
))]
pub(crate) fn any_takes<T, F: Fn(&T) -> bool>(rows: &[T], span: (usize, usize), takes: F) -> bool {
    if span.0 > span.1 || span.1 > rows.len() { return true; }
    let mut at = span.0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            span.0 <= at <= span.1, span.1 <= rows@.len(),
            forall|row: &T| #[trigger] takes.requires((row,)),
            forall|i: int| span.0 <= i < at ==> takes.ensures((&#[trigger] rows@[i],), false),
        decreases span.1 - at,
    ))]
    while at < span.1 {
        if takes(&rows[at]) { return true; }
        at += 1;
    }
    false
}

/// A version on a page: its row, its place in the order of the versions, and the instants for which it holds.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy)]
pub(crate) struct OnPage {
    pub(crate) row: u128,
    /// `EventHeader::precedence`.
    pub(crate) order: (i64, (u128, u64)),
    pub(crate) from: i64,
    pub(crate) to: i64,
}

#[cfg(verus_keep_ghost)]
verus! {

impl OnPage {
    pub(crate) open spec fn holds(self, at: int) -> bool { self.from <= at < self.to }

    /// The version was written after `other`.
    pub(crate) open spec fn newer(self, other: OnPage) -> bool {
        let (a, b) = (self.order, other.order);
        a.0 > b.0 || (a.0 == b.0 && (a.1.0 > b.1.0 || (a.1.0 == b.1.0 && a.1.1 > b.1.1)))
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl OnPage {
    /// Whether this delete hides `put` at every instant, so that the put shows nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out ==> self.row == put.row && self.newer(*put) && forall|at: int| #[trigger] put.holds(at) ==> self.holds(at),
    ))]
    pub(crate) fn hides(&self, put: &OnPage) -> bool {
        let (a, b) = (self.order, put.order);
        let newer = a.0 > b.0 || (a.0 == b.0 && (a.1.0 > b.1.0 || (a.1.0 == b.1.0 && a.1.1 > b.1.1)));
        newer && self.row == put.row && self.from <= put.from && put.to <= self.to
    }
}

/// The two halves of the ids from `lower` up to `upper`. A read whose rows do not fit its memory asks for each half alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires lower < upper,
    ensures
        forall|id: u128| #[trigger] within((lower, upper), id) <==> within(out.0, id) || within(out.1, id),
        forall|id: u128| !(#[trigger] within(out.0, id) && within(out.1, id)),
        out.0.0 <= out.0.1, out.0.1 < upper, lower < out.1.0, out.1.0 <= out.1.1,
))]
pub(crate) fn halves(lower: u128, upper: u128) -> ((u128, u128), (u128, u128)) {
    let middle = lower + (upper - lower) / 2;
    ((lower, middle), (middle + 1, upper))
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn within(span: (u128, u128), id: u128) -> bool { span.0 <= id <= span.1 }

}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_walk_reads_each_page_that_names_something_new_in_order() {
        // Pages 1 and 4 are named from the start, and page 2 becomes named while it is on the way.
        let mut named = [false, true, false, false, true, false];
        let (mut sent, mut flight, mut unread, mut read) = (SentPages::new(), std::collections::VecDeque::new(), 0, Vec::new());
        loop {
            while named.get(unread) == Some(&true) { unread += 1; }
            if unread == named.len() { break; }
            sent.follow(unread);
            while sent.next() < named.len() && flight.len() < 3 {
                match sent.step(named[sent.next()], false, !flight.is_empty()) {
                    Sending::Pass => {}
                    Sending::Wait => break,
                    Sending::Send => flight.push_back(sent.sent()),
                }
            }
            let at = flight.pop_front().unwrap();
            match sent.arrived(at, unread) {
                Arrival::Passed => continue,
                Arrival::Read => { read.push(at); unread += 1; }
                Arrival::Astray => panic!("page {at} came before page {unread}"),
            }
            if at == 0 { named[2] = true; }
        }
        assert_eq!(read, [0, 3, 5]);
        assert_eq!(sent.arrived(4, 2), Arrival::Astray);
    }

    #[test]
    fn a_page_of_the_same_row_waits_only_for_a_page_on_the_way() {
        let mut sent = SentPages::new();
        assert_eq!(sent.step(false, true, true), Sending::Wait);
        assert_eq!(sent.step(false, true, false), Sending::Send);
        assert_eq!(sent.next(), 0);
    }

    #[test]
    fn a_page_is_left_out_only_where_no_row_of_it_takes_a_version() {
        let rows = [true, false, false, true];
        assert!(!any_takes(&rows, (1, 3), |takes| *takes));
        assert!(any_takes(&rows, (1, 4), |takes| *takes));
        assert!(any_takes(&rows, (3, 1), |_| false) && any_takes(&rows, (0, 5), |_| false), "a span of no rows rules nothing out");
    }

    #[test]
    fn a_delete_hides_a_put_only_whole_and_only_an_older_one_of_its_row() {
        let version = |row, order, from, to| OnPage { row, order: (order, (0, 0)), from, to };
        let delete = version(1, 5, 0, 10);
        assert!(delete.hides(&version(1, 4, 0, 10)) && delete.hides(&version(1, 4, 3, 7)));
        for put in [version(2, 4, 3, 7), version(1, 5, 3, 7), version(1, 6, 3, 7), version(1, 4, -1, 7), version(1, 4, 3, 11)] {
            assert!(!delete.hides(&put));
        }
    }

    #[test]
    fn the_halves_of_a_span_have_each_id_once() {
        for upper in 1..9 {
            let (low, high) = halves(0, upper);
            assert!(low.0 == 0 && low.1 + 1 == high.0 && high.1 == upper && low.1 < upper);
        }
        assert_eq!(halves(0, u128::MAX), ((0, u128::MAX / 2), (u128::MAX / 2 + 1, u128::MAX)));
    }
}
