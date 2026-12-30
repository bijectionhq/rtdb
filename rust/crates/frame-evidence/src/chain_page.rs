//! Check one restore chain read newest first over any number of pages.
//!
//! A page break carries the database, the next named marker and every
//! obligation the newer entries still impose. The verdict on the pages
//! together is the verdict on the same entries in a single page.

#![allow(unexpected_cfgs)]

use rtdb_history::basis::{RestoreBoundary, RestoreStep};
use crate::frame_header::RestoredControlFields;
#[cfg(verus_keep_ghost)]
use crate::frame_header::restored::{caps, decided, edge, extend, linked, linked_prefix, remains};
use rtdb_storage_encoding::coord::DatabaseId;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Local state issued by a nonempty verified page. Send only the marker
/// in the next request. Keep the continuation to verify its reply.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Debug)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone)))]
pub struct RestoreContinuation {
    database: DatabaseId,
    boundary: RestoreBoundary,
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Debug)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone)))]
pub enum VerifiedChainEnd {
    More(RestoreContinuation),
    Birth,
    Floor(u64),
}

/// How a client anchors the first entry of a `RestoreChainPage`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Debug)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone)))]
pub enum RestoreChainStart<'a> {
    /// Page requested with `from_marker: None`, bound to the `HeadEvidence.last_restore`
    /// the client verified (`None` when the verified head carried no restore).
    FromHead(Option<&'a RestoredControlFields>),
    /// A fresh lookup from a known marker. This has no newer page to check.
    FromMarker(u64),
    /// Continue the same chain across a page break. Clone before checking
    /// if a rejected reply must leave a copy available for another attempt.
    Continue(RestoreContinuation),
}

enum ExpectedLink<'a> {
    /// Outbound server reply validation for `from_marker: None`, where no `HeadEvidence` is in scope.
    UnanchoredFirst,
    /// First entry must equal the verified `HeadEvidence.last_restore` (or empty `Floor` above it).
    Head(&'a RestoredControlFields),
    /// First entry of a fresh lookup at a nonzero marker version.
    Marker(u64),
    /// Exact obligations from all newer entries in the same walk.
    Earlier(RestoreBoundary),
    /// Chain reached birth (either verified `last_restore` was `None`, or a verified entry had
    /// `previous_marker == None`). Any further entry is refused and the end must be `Birth`.
    Birth,
}

/// The end a page claims. A floor's evidence is checked before its position is claimed here.
#[derive(Clone, Copy)]
pub enum ClaimedEnd {
    More(u64),
    Birth,
    Floor(u64),
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ClaimedEnd {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match floor { Some(at) => Self::Floor(at), None => Self::Birth },
    ))]
    pub(crate) fn terminal(floor: Option<u64>) -> Self {
        match floor {
            Some(at) => Self::Floor(at),
            None => Self::Birth,
        }
    }

    /// Full replay must open the head even when the floor would admit an empty page.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if count == 0 { None } else {
            Some(match floor { Some(at) => Self::Floor(at), None => Self::Birth })
        },
    ))]
    pub(crate) fn replay_end(count: usize, floor: Option<u64>) -> Option<Self> {
        if count == 0 { return None; }
        Some(Self::terminal(floor))
    }

    /// A walk with no predecessor must carry birth evidence.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (floor is None)))]
    pub(crate) fn ends_at_birth(floor: Option<u64>) -> bool {
        matches!(Self::terminal(floor), Self::Birth)
    }

    /// The authenticated head names the first page to fetch, or ends at birth.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match tip.named() { Some(marker) => Self::More(marker), None => Self::Birth },
    ))]
    pub(crate) fn after_head(tip: &RestoredControlFields) -> Self {
        match tip.previous_marker {
            Some(marker) => Self::More(marker.0),
            None => Self::Birth,
        }
    }
}

/// Why a page's entries are refused.
pub enum Refused<E> {
    /// The entry's own evidence does not open.
    Entry(E),
    /// The opened entry is not the next one of this chain.
    Chain,
}

/// The entries of one page read so far, and what the next must satisfy.
pub struct ChainPage<'a> {
    database: DatabaseId,
    expected: ExpectedLink<'a>,
    entries: Vec<RestoredControlFields>,
}

#[cfg(verus_keep_ghost)]
verus! {

type Fields = RestoredControlFields;

/// Where the whole walk began, before any page break.
pub enum Origin {
    Unbound,
    Head(Option<Fields>),
    Marker(u64),
}

pub open spec fn starts(origin: Origin, rows: Seq<Fields>) -> bool {
    match origin {
        Origin::Unbound => true,
        Origin::Head(None) => rows.len() == 0,
        Origin::Head(Some(head)) => head.admitted() && (rows.len() > 0 ==> rows[0] == head),
        Origin::Marker(at) => at != 0 && (rows.len() > 0 ==> rows[0].marker_version.0 == at),
    }
}

/// The complete judgment on newest-first entries, however they were paged.
pub open spec fn chain(origin: Origin, rows: Seq<Fields>) -> bool {
    starts(origin, rows) && linked(rows)
}

pub open spec fn ends(origin: Origin, rows: Seq<Fields>, end: ClaimedEnd) -> bool {
    match end {
        ClaimedEnd::More(next) => rows.len() > 0 && rows.last().named() == Some(next),
        ClaimedEnd::Birth => if rows.len() > 0 { rows.last().named() is None } else {
            origin is Unbound || origin == Origin::Head(None)
        },
        ClaimedEnd::Floor(at) => if rows.len() > 0 {
            rows.last().named() matches Some(next) && next < at
        } else {
            match origin {
                Origin::Unbound => 1 < at,
                Origin::Head(None) => false,
                Origin::Head(Some(head)) => head.marker_version.0 < at,
                Origin::Marker(marker) => marker < at,
            }
        },
    }
}

pub open spec fn opened(rows: Seq<Option<Fields>>) -> Seq<Fields> {
    Seq::new(rows.len(), |i: int| rows[i].unwrap())
}

pub open spec fn whole(rows: Seq<Option<Fields>>) -> bool {
    forall|i: int| 0 <= i < rows.len() ==> (#[trigger] rows[i]) is Some
}

/// Each record's evidence has one opening. The proof does not assume it is authentic.
pub open spec fn opens<R, E, Open: Fn(&R) -> Result<Fields, E>>(
    records: Seq<R>, open: Open, rows: Seq<Option<Fields>>,
) -> bool {
    &&& records.len() == rows.len()
    &&& forall|i: int| 0 <= i < records.len() ==> #[trigger] call_requires(open, (&records[i],))
    &&& forall|i: int, reply: Result<Fields, E>| 0 <= i < records.len()
        && #[trigger] call_ensures(open, (&records[i],), reply)
        ==> rows[i] == (match reply { Ok(f) => Some(f), Err(_) => None })
}

impl RestoreContinuation {
    pub closed spec fn owner(self) -> DatabaseId { self.database }

    pub closed spec fn next(self) -> u64 { self.boundary.bounds().0 }

    pub closed spec fn issued(self, origin: Origin, rows: Seq<Fields>) -> bool {
        chain(origin, rows) && remains(self.boundary, rows)
    }

    /// The issued marker is exactly the one the last entry names.
    pub proof fn names(self, origin: Origin, rows: Seq<Fields>)
        requires self.issued(origin, rows),
        ensures chain(origin, rows), rows.len() > 0, rows.last().named() == Some(self.next()),
    {
    }
}

impl<'a> RestoreChainStart<'a> {
    pub open spec fn after(self, origin: Origin, before: Seq<Fields>) -> bool {
        match self {
            RestoreChainStart::FromHead(head) => before.len() == 0
                && origin == Origin::Head(match head { Some(h) => Some(*h), None => None }),
            RestoreChainStart::FromMarker(at) => before.len() == 0 && origin == Origin::Marker(at),
            RestoreChainStart::Continue(next) => next.issued(origin, before),
        }
    }

    pub open spec fn for_database(self, database: DatabaseId) -> bool {
        self matches RestoreChainStart::Continue(next) ==> next.owner() == database
    }
}

impl<'a> ChainPage<'a> {
    pub closed spec fn owner(self) -> DatabaseId { self.database }

    pub closed spec fn read_so_far(self) -> Seq<Fields> { self.entries@ }

    pub closed spec fn holds(self, origin: Origin, before: Seq<Fields>) -> bool {
        let rows = before + self.entries@;
        &&& chain(origin, rows)
        &&& if rows.len() == 0 {
            match self.expected {
                ExpectedLink::UnanchoredFirst => origin is Unbound,
                ExpectedLink::Head(head) => origin == Origin::Head(Some(*head)),
                ExpectedLink::Marker(at) => origin == Origin::Marker(at),
                ExpectedLink::Birth => origin == Origin::Head(None),
                ExpectedLink::Earlier(_) => false,
            }
        } else {
            match self.expected {
                ExpectedLink::Earlier(next) => remains(next, rows),
                ExpectedLink::Birth => rows.last().named() is None,
                _ => false,
            }
        }
    }
}

proof fn extend_chain(origin: Origin, rows: Seq<Fields>, next: Fields)
    requires chain(origin, rows),
    ensures
        caps(rows.push(next)) == caps(rows).push(next.cap_position.0),
        chain(origin, rows.push(next)) == (starts(origin, rows.push(next)) && edge(rows.push(next), rows.len() as int)),
{
    extend(rows, next);
}

/// A refusal at any entry refuses every longer read of this chain.
pub proof fn prefix(origin: Origin, rows: Seq<Fields>, count: int)
    requires chain(origin, rows), 0 <= count <= rows.len(),
    ensures chain(origin, rows.take(count)),
{
    linked_prefix(rows, count);
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RestoreContinuation {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.next()))]
    pub fn marker(&self) -> u64 { self.boundary.marker() }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a> ChainPage<'a> {
    /// Bind a page to its database and to the walk it starts or resumes.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            forall|origin: Origin, before: Seq<Fields>| #[trigger] start.after(origin, before) ==> {
                &&& (out is Some <==> starts(origin, before) && start.for_database(database))
                &&& out matches Some(page) ==> {
                    &&& page.holds(origin, before)
                    &&& page.owner() == database
                    &&& page.read_so_far().len() == 0
                }
            },
    ))]
    pub fn open(
        database: DatabaseId, start: RestoreChainStart<'a>,
    ) -> Option<Self> {
        let expected = match start {
            RestoreChainStart::FromHead(Some(head)) => {
                if !head.valid() { return None; }
                ExpectedLink::Head(head)
            }
            RestoreChainStart::FromHead(None) => ExpectedLink::Birth,
            RestoreChainStart::FromMarker(marker) => {
                if marker == 0 { return None; }
                ExpectedLink::Marker(marker)
            }
            RestoreChainStart::Continue(next) => {
                let same = next.database.0 == database.0;
                #[cfg(verus_keep_ghost)]
                proof! { if same { assert(next.database.0 =~= database.0); } }
                if !same { return None; }
                ExpectedLink::Earlier(next.boundary)
            }
        };
        let page = Self { database, expected, entries: Vec::new() };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|before: Seq<Fields>| #[trigger] (before + page.entries@) =~= before by {}
        }
        Some(page)
    }

    /// A server's own reply to a request without a marker, where no verified head is in scope.
    #[cfg_attr(verus_keep_ghost, verus_spec(page =>
        ensures
            page.holds(Origin::Unbound, Seq::empty()),
            page.owner() == database,
            page.read_so_far().len() == 0,
    ))]
    pub fn unanchored(database: DatabaseId) -> Self {
        Self { database, expected: ExpectedLink::UnanchoredFirst, entries: Vec::new() }
    }

    /// Accept the next older entry against everything newer in the walk.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires exists|origin: Origin, before: Seq<Fields>| self.holds(origin, before),
        ensures
            forall|origin: Origin, before: Seq<Fields>| #[trigger] self.holds(origin, before) ==> {
                &&& (out is Some <==> chain(origin, (before + self.read_so_far()).push(fields)))
                &&& out matches Some(page) ==> {
                    &&& page.holds(origin, before)
                    &&& page.owner() == self.owner()
                    &&& page.read_so_far() == self.read_so_far().push(fields)
                }
            },
    ))]
    fn take(
        self, fields: RestoredControlFields,
    ) -> Option<Self> {
        let Self { database, expected, mut entries } = self;
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost (w_origin, w_before) = choose|origin: Origin, before: Seq<Fields>| self.holds(origin, before);
            let ghost w_rows = w_before + entries@;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            extend_chain(w_origin, w_rows, fields);
            assert(w_before + entries@.push(fields) =~= w_rows.push(fields));
            assert(w_rows.len() == 0 ==> caps(w_rows) =~= Seq::empty());
            if expected is Birth {
                assert forall|origin: Origin, before: Seq<Fields>| #[trigger] self.holds(origin, before) implies
                    !chain(origin, (before + entries@).push(fields)) by {
                    extend_chain(origin, before + entries@, fields);
                }
            }
        }
        let newer = match expected {
            ExpectedLink::UnanchoredFirst => None,
            ExpectedLink::Head(head) => {
                if !fields.same(head) { return None; }
                None
            }
            ExpectedLink::Marker(marker) => {
                if fields.marker_version.0 != marker { return None; }
                None
            }
            ExpectedLink::Earlier(boundary) => Some(boundary),
            ExpectedLink::Birth => return None,
        };
        #[cfg(verus_keep_ghost)]
        proof! { decided(newer, w_rows, fields); }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost all = caps(w_rows); }
        let step = fields.backlink(newer, #[cfg(verus_keep_ghost)] verus_exec_expr!(Ghost(all)));
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|origin: Origin, before: Seq<Fields>| #[trigger] self.holds(origin, before) implies {
                let rows = before + entries@;
                let other_all = caps(rows);
                &&& before + entries@.push(fields) =~= rows.push(fields)
                &&& (rows.len() == 0 ==> other_all =~= Seq::empty())
                &&& (!(step is Discontinuous) <==> edge(rows.push(fields), rows.len() as int))
                &&& (step is Birth <==> (fields.previous_marker is None && edge(rows.push(fields), rows.len() as int)))
                &&& (step matches RestoreStep::Earlier(next) ==> remains(next, rows.push(fields)))
                &&& (chain(origin, rows.push(fields)) == (starts(origin, rows.push(fields)) && edge(rows.push(fields), rows.len() as int)))
            } by {
                let rows = before + entries@;
                let other_all = caps(rows);
                extend_chain(origin, rows, fields);
                assert(before + entries@.push(fields) =~= rows.push(fields));
                assert(rows.len() == 0 ==> other_all =~= Seq::empty());
                decided(newer, rows, fields);
                if let Some(b) = newer {
                    assert forall|q: u64| 0 < q < b.bounds().0 implies
                        (#[trigger] other_all.contains(q) <==> all.contains(q)) by {
                        assert(b.unresolved().contains(q) <==> (0 < q < b.bounds().0 && all.contains(q)));
                        assert(b.unresolved().contains(q) <==> (0 < q < b.bounds().0 && other_all.contains(q)));
                    }
                    if fields.marker_version.0 == b.bounds().0 {
                        assert forall|q: u64| #[trigger] other_all.contains(q) && fields.cap_position.0 < q < fields.marker_version.0
                            implies all.contains(q) by {
                            assert(0 < q < b.bounds().0);
                        }
                        assert forall|q: u64| #[trigger] all.contains(q) && fields.cap_position.0 < q < fields.marker_version.0
                            implies other_all.contains(q) by {
                            assert(0 < q < b.bounds().0);
                        }
                    }
                    if let RestoreStep::Earlier(next) = step {
                        assert(next.bounds().0 < b.bounds().0);
                        assert forall|q: u64| #[trigger] next.unresolved().contains(q)
                            <==> (0 < q < next.bounds().0 && other_all.push(fields.cap_position.0).contains(q)) by {
                            let x = fields.cap_position.0;
                            assert(next.unresolved().contains(q)
                                <==> (0 < q < next.bounds().0 && all.push(x).contains(q)));
                            assert(all.push(x).contains(q) <==> (all.contains(q) || q == x)) by {
                                if all.push(x).contains(q) && q != x {
                                    let k = choose|k: int| 0 <= k < all.push(x).len() && all.push(x)[k] == q;
                                    assert(k < all.len() && all[k] == q);
                                }
                                if all.contains(q) {
                                    let k = choose|k: int| 0 <= k < all.len() && all[k] == q;
                                    assert(all.push(x)[k] == q);
                                }
                                if q == x { assert(all.push(x)[all.len() as int] == q); }
                            }
                            assert(other_all.push(x).contains(q) <==> (other_all.contains(q) || q == x)) by {
                                if other_all.push(x).contains(q) && q != x {
                                    let k = choose|k: int| 0 <= k < other_all.push(x).len() && other_all.push(x)[k] == q;
                                    assert(k < other_all.len() && other_all[k] == q);
                                }
                                if other_all.contains(q) {
                                    let k = choose|k: int| 0 <= k < other_all.len() && other_all[k] == q;
                                    assert(other_all.push(x)[k] == q);
                                }
                                if q == x { assert(other_all.push(x)[other_all.len() as int] == q); }
                            }
                            if 0 < q < next.bounds().0 && q != x {
                                assert(other_all.contains(q) <==> all.contains(q));
                            }
                        }
                    }
                } else if !(expected is Earlier) {
                    assert(other_all =~= all);
                }
            }
        }
        let expected = match step {
            RestoreStep::Discontinuous => return None,
            RestoreStep::Earlier(boundary) => ExpectedLink::Earlier(boundary),
            RestoreStep::Birth => ExpectedLink::Birth,
        };
        entries.push(fields);
        Some(Self { database, expected, entries })
    }

    /// Open and check every record in page order. None is skipped.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            exists|origin: Origin, before: Seq<Fields>| self.holds(origin, before),
            forall|i: int| 0 <= i < records@.len() ==> #[trigger] call_requires(open, (&records@[i],)),
        ensures
            forall|origin: Origin, before: Seq<Fields>, rows: Seq<Option<Fields>>|
                #[trigger] self.holds(origin, before) && #[trigger] opens(records@, open, rows) ==> {
                    &&& (out is Ok <==> whole(rows) && chain(origin, before + self.read_so_far() + opened(rows)))
                    &&& out matches Ok(page) ==> {
                        &&& page.holds(origin, before)
                        &&& page.owner() == self.owner()
                        &&& page.read_so_far() == self.read_so_far() + opened(rows)
                    }
                },
    ))]
    pub fn read<R, E, Open: Fn(&R) -> Result<RestoredControlFields, E>>(
        self, records: &[R], open: Open,
    ) -> Result<Self, Refused<E>> {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost first = self.read_so_far();
            let ghost mut taken: Seq<Fields> = Seq::empty();
        }
        let mut page = self;
        let mut i = 0;
        #[cfg(verus_keep_ghost)]
        proof! { assert(first + taken =~= first); }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= records@.len(),
                forall|j: int| 0 <= j < records@.len() ==> #[trigger] call_requires(open, (&records@[j],)),
                first == self.read_so_far(),
                taken.len() == i,
                exists|origin: Origin, before: Seq<Fields>| self.holds(origin, before),
                exists|origin: Origin, before: Seq<Fields>| page.holds(origin, before),
                page.owner() == self.owner(),
                page.read_so_far() == first + taken,
                forall|j: int| 0 <= j < i ==> #[trigger] call_ensures(open, (&records@[j],), Ok::<Fields, E>(taken[j])),
                forall|origin: Origin, before: Seq<Fields>| #[trigger] self.holds(origin, before)
                    ==> page.holds(origin, before),
            decreases records@.len() - i,
        ))]
        while i < records.len() {
            let fields = match open(&records[i]) {
                Ok(fields) => fields,
                Err(error) => {
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        assert forall|origin: Origin, before: Seq<Fields>, rows: Seq<Option<Fields>>|
                            #[trigger] self.holds(origin, before) && #[trigger] opens(records@, open, rows)
                            implies !(whole(rows) && chain(origin, before + first + opened(rows))) by {
                            assert(rows[i as int] is None);
                        }
                    }
                    return Err(Refused::Entry(error));
                }
            };
            page = match page.take(fields) {
                Some(page) => page,
                None => {
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        assert forall|origin: Origin, before: Seq<Fields>, rows: Seq<Option<Fields>>|
                            #[trigger] self.holds(origin, before) && #[trigger] opens(records@, open, rows)
                            implies !(whole(rows) && chain(origin, before + first + opened(rows))) by {
                            if whole(rows) && chain(origin, before + first + opened(rows)) {
                                let all = before + first + opened(rows);
                                let count = before.len() + first.len() + i + 1;
                                assert forall|j: int| 0 <= j < i implies opened(rows)[j] == taken[j] by {
                                    assert(call_ensures(open, (&records@[j],), Ok::<Fields, E>(taken[j])));
                                    assert(rows[j] == Some(taken[j]));
                                }
                                assert(rows[i as int] == Some(fields));
                                assert(all.take(count as int) =~= (before + page.read_so_far()).push(fields));
                                prefix(origin, all, count as int);
                                assert(page.holds(origin, before));
                            }
                        }
                    }
                    return Err(Refused::Chain);
                }
            };
            #[cfg(verus_keep_ghost)]
            proof! {
                taken = taken.push(fields);
                assert(first + taken =~= (first + taken.drop_last()).push(fields));
                let (o, b) = choose|origin: Origin, before: Seq<Fields>| self.holds(origin, before);
                assert(page.holds(o, b));
            }
            i += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|origin: Origin, before: Seq<Fields>, rows: Seq<Option<Fields>>|
                #[trigger] self.holds(origin, before) && #[trigger] opens(records@, open, rows) implies {
                &&& whole(rows) && chain(origin, before + first + opened(rows))
                &&& page.holds(origin, before)
                &&& page.owner() == self.owner()
                &&& page.read_so_far() == first + opened(rows)
            } by {
                assert forall|j: int| 0 <= j < rows.len() implies (#[trigger] rows[j]) == Some(taken[j]) by {
                    assert(call_ensures(open, (&records@[j],), Ok::<Fields, E>(taken[j])));
                }
                assert(whole(rows));
                assert(opened(rows) =~= taken);
                assert(page.holds(origin, before));
                assert((before + first) + opened(rows) =~= before + page.read_so_far());
            }
        }
        Ok(page)
    }

    /// Check the claimed end. A continuation needs progress on this page.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires exists|origin: Origin, before: Seq<Fields>| self.holds(origin, before),
        ensures
            forall|origin: Origin, before: Seq<Fields>| #[trigger] self.holds(origin, before) ==> {
                &&& out is Some <==> ends(origin, before + self.read_so_far(), claimed)
                    && (claimed is More ==> self.read_so_far().len() > 0)
                &&& out matches Some((entries, end)) ==> {
                    &&& entries@ == self.read_so_far()
                    &&& match claimed {
                        ClaimedEnd::More(marker) => {
                            &&& end matches VerifiedChainEnd::More(next)
                            &&& next.issued(origin, before + entries@)
                            &&& next.owner() == self.owner()
                            &&& next.next() == marker
                        },
                        ClaimedEnd::Birth => end is Birth,
                        ClaimedEnd::Floor(at) => end == VerifiedChainEnd::Floor(at),
                    }
                }
            },
    ))]
    pub fn finish(self, claimed: ClaimedEnd) -> Option<(Vec<RestoredControlFields>, VerifiedChainEnd)> {
        let Self { database, expected, entries } = self;
        let end = match claimed {
            ClaimedEnd::More(marker) => {
                let ExpectedLink::Earlier(boundary) = expected else { return None };
                if entries.is_empty() || marker != boundary.marker() { return None; }
                VerifiedChainEnd::More(RestoreContinuation { database, boundary })
            }
            ClaimedEnd::Birth => match expected {
                ExpectedLink::Birth | ExpectedLink::UnanchoredFirst => VerifiedChainEnd::Birth,
                _ => return None,
            },
            ClaimedEnd::Floor(at) => {
                let above = match expected {
                    ExpectedLink::Marker(stopped) => stopped < at,
                    ExpectedLink::Earlier(boundary) => boundary.marker() < at,
                    ExpectedLink::Head(head) => head.marker_version.0 < at,
                    ExpectedLink::UnanchoredFirst => 1 < at,
                    ExpectedLink::Birth => false,
                };
                if !above { return None; }
                VerifiedChainEnd::Floor(at)
            }
        };
        Some((entries, end))
    }
}
