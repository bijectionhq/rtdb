//! Check one restore chain read newest first over any number of pages.
//!
//! A page break carries the database, the next named marker and every
//! obligation the newer entries still impose. The verdict on the pages
//! together is the verdict on the same entries in a single page.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use rtdb_history::basis::reverse::represents;
use rtdb_history::basis::{RestoreBoundary, RestoreStep};
use rtdb_history::frame_header::RestoredControlFields;
use rtdb_value::coord::DatabaseId;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Local state issued by a nonempty verified page. Send only the marker
/// in the next request. Keep the continuation to verify its reply.
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Debug, PartialEq, Eq))]
pub struct RestoreContinuation {
    database: DatabaseId,
    boundary: RestoreBoundary,
}

#[cfg_attr(not(verus_keep_ghost), derive(Clone, Debug, PartialEq, Eq))]
pub enum VerifiedChainEnd {
    More(RestoreContinuation),
    Birth,
    Floor(u64),
}

/// How a client anchors the first entry of a `RestoreChainPage`.
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Debug, PartialEq, Eq))]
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

pub open spec fn caps(rows: Seq<Fields>) -> Seq<u64> {
    Seq::new(rows.len(), |i: int| rows[i].cap_position.0)
}

/// Entry i against every newer entry. Nothing here refers to a page.
pub open spec fn edge(rows: Seq<Fields>, i: int) -> bool {
    &&& rows[i].admitted()
    &&& i > 0 ==> {
        &&& rows[i - 1].named() == Some(rows[i].marker_version.0)
        &&& rows[i].marker_position.0 < rows[i - 1].marker_position.0
        &&& rows[i].restore_time_micros.unwrap() < rows[i - 1].restore_time_micros.unwrap()
    }
    &&& forall|j: int| 0 <= j < i ==>
        !(rows[i].cap_position.0 < (#[trigger] rows[j]).cap_position.0 < rows[i].marker_version.0)
}

pub open spec fn linked(rows: Seq<Fields>) -> bool {
    forall|i: int| 0 <= i < rows.len() ==> #[trigger] edge(rows, i)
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

/// The boundary after these entries keeps their exact remaining effect.
pub open spec fn remains(next: RestoreBoundary, rows: Seq<Fields>) -> bool {
    &&& rows.len() > 0
    &&& represents(Some(next), caps(rows))
    &&& rows.last().named() == Some(next.bounds().0)
    &&& rows.last().marker_position.0 == next.bounds().1
    &&& rows.last().restore_time_micros == Some(next.bounds().2)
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

proof fn extend(origin: Origin, rows: Seq<Fields>, next: Fields)
    requires chain(origin, rows),
    ensures
        caps(rows.push(next)) == caps(rows).push(next.cap_position.0),
        chain(origin, rows.push(next)) == (starts(origin, rows.push(next)) && edge(rows.push(next), rows.len() as int)),
{
    let more = rows.push(next);
    assert(caps(more) =~= caps(rows).push(next.cap_position.0));
    if edge(more, rows.len() as int) {
        assert forall|i: int| 0 <= i < more.len() implies #[trigger] edge(more, i) by {
            if i < rows.len() {
                assert(edge(rows, i));
                assert forall|j: int| 0 <= j < i implies
                    !(more[i].cap_position.0 < (#[trigger] more[j]).cap_position.0 < more[i].marker_version.0) by {
                    assert(more[j] == rows[j]);
                }
            }
        }
    }
}

/// The boundary's scalar decision is the last edge of the full history.
proof fn decided(newer: Option<RestoreBoundary>, rows: Seq<Fields>, next: Fields)
    requires match newer { Some(b) => remains(b, rows), None => rows.len() == 0 },
    ensures
        rtdb_history::basis::reverse::accepts(
            newer, next.projected(), next.named(), next.marker_position.0, caps(rows),
        ) == edge(rows.push(next), rows.len() as int),
{
    let more = rows.push(next);
    let n = rows.len() as int;
    let all = caps(rows);
    assert forall|j: int| 0 <= j < n implies all[j] == (#[trigger] more[j]).cap_position.0 by {}
    if edge(more, n) {
        assert forall|q: u64| #[trigger] all.contains(q)
            implies !(next.cap_position.0 < q < next.marker_version.0) by {
            let j = choose|j: int| 0 <= j < all.len() && all[j] == q;
            assert(more[j].cap_position.0 == q);
        }
    }
    if forall|q: u64| #[trigger] all.contains(q) ==> !(next.cap_position.0 < q < next.marker_version.0) {
        assert forall|j: int| 0 <= j < n implies
            !(more[n].cap_position.0 < (#[trigger] more[j]).cap_position.0 < more[n].marker_version.0) by {
            assert(all.contains(all[j]));
        }
    }
    if n > 0 { assert(more[n - 1] == rows.last()); }
}

/// A refusal at any entry refuses every longer read of this chain.
pub proof fn prefix(origin: Origin, rows: Seq<Fields>, count: int)
    requires chain(origin, rows), 0 <= count <= rows.len(),
    ensures chain(origin, rows.take(count)),
{
    let early = rows.take(count);
    assert forall|i: int| 0 <= i < count implies #[trigger] edge(early, i) by {
        assert(edge(rows, i));
        assert forall|j: int| 0 <= j < i implies
            !(early[i].cap_position.0 < (#[trigger] early[j]).cap_position.0 < early[i].marker_version.0) by {
            assert(early[j] == rows[j]);
        }
    }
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
        requires start.after(origin@, before@),
        ensures
            out is Some <==> starts(origin@, before@) && start.for_database(database),
            out matches Some(page) ==> {
                &&& page.holds(origin@, before@)
                &&& page.owner() == database
                &&& page.read_so_far().len() == 0
            },
    ))]
    pub(super) fn open(
        database: DatabaseId, start: RestoreChainStart<'a>,
        #[cfg(verus_keep_ghost)] origin: Ghost<Origin>,
        #[cfg(verus_keep_ghost)] before: Ghost<Seq<Fields>>,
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
        proof! { assert(before@ + page.entries@ =~= before@); }
        Some(page)
    }

    /// A server's own reply to a request without a marker, where no verified head is in scope.
    #[cfg_attr(verus_keep_ghost, verus_spec(page =>
        ensures
            page.holds(Origin::Unbound, Seq::empty()),
            page.owner() == database,
            page.read_so_far().len() == 0,
    ))]
    pub(super) fn unanchored(database: DatabaseId) -> Self {
        Self { database, expected: ExpectedLink::UnanchoredFirst, entries: Vec::new() }
    }

    /// Accept the next older entry against everything newer in the walk.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.holds(origin@, before@),
        ensures
            out is Some <==> chain(origin@, (before@ + self.read_so_far()).push(fields)),
            out matches Some(page) ==> {
                &&& page.holds(origin@, before@)
                &&& page.owner() == self.owner()
                &&& page.read_so_far() == self.read_so_far().push(fields)
            },
    ))]
    fn take(
        self, fields: RestoredControlFields,
        #[cfg(verus_keep_ghost)] origin: Ghost<Origin>,
        #[cfg(verus_keep_ghost)] before: Ghost<Seq<Fields>>,
    ) -> Option<Self> {
        let Self { database, expected, mut entries } = self;
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost rows = before@ + entries@; }
        #[cfg(verus_keep_ghost)]
        proof! {
            extend(origin@, rows, fields);
            assert(before@ + entries@.push(fields) =~= rows.push(fields));
            assert(rows.len() == 0 ==> caps(rows) =~= Seq::empty());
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
        proof! { decided(newer, rows, fields); }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost all = caps(rows); }
        let expected = match fields.backlink(newer, #[cfg(verus_keep_ghost)] verus_exec_expr!(Ghost(all))) {
            RestoreStep::Discontinuous => return None,
            RestoreStep::Earlier(boundary) => ExpectedLink::Earlier(boundary),
            RestoreStep::Birth => ExpectedLink::Birth,
        };
        entries.push(fields);
        Some(Self { database, expected, entries })
    }

    /// Open and check every record in page order. None is skipped.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.holds(origin@, before@), opens(records@, open, rows@),
        ensures
            out is Ok <==> whole(rows@) && chain(origin@, before@ + self.read_so_far() + opened(rows@)),
            out matches Ok(page) ==> {
                &&& page.holds(origin@, before@)
                &&& page.owner() == self.owner()
                &&& page.read_so_far() == self.read_so_far() + opened(rows@)
            },
    ))]
    pub(super) fn read<R, E, Open: Fn(&R) -> Result<RestoredControlFields, E>>(
        self, records: &[R], open: Open,
        #[cfg(verus_keep_ghost)] origin: Ghost<Origin>,
        #[cfg(verus_keep_ghost)] before: Ghost<Seq<Fields>>,
        #[cfg(verus_keep_ghost)] rows: Ghost<Seq<Option<Fields>>>,
    ) -> Result<Self, Refused<E>> {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost first = self.read_so_far();
            let ghost all = before@ + first + opened(rows@);
        }
        let mut page = self;
        let mut i = 0;
        #[cfg(verus_keep_ghost)]
        proof! { assert(first + opened(rows@).take(0) =~= first); }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= records@.len(),
                opens(records@, open, rows@),
                first == self.read_so_far(),
                all == before@ + first + opened(rows@),
                page.holds(origin@, before@),
                page.owner() == self.owner(),
                page.read_so_far() == first + opened(rows@).take(i as int),
                forall|j: int| 0 <= j < i ==> (#[trigger] rows@[j]) is Some,
            decreases records@.len() - i,
        ))]
        while i < records.len() {
            let fields = match open(&records[i]) {
                Ok(fields) => fields,
                Err(error) => {
                    #[cfg(verus_keep_ghost)]
                    proof! { assert(rows@[i as int] is None); }
                    return Err(Refused::Entry(error));
                }
            };
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(rows@[i as int] == Some(fields));
                let count = before@.len() + first.len() + i + 1;
                assert(all.take(count as int) =~= (before@ + page.read_so_far()).push(fields));
                if chain(origin@, all) { prefix(origin@, all, count as int); }
                assert(opened(rows@).take(i + 1) =~= opened(rows@).take(i as int).push(fields));
                assert(first + opened(rows@).take(i + 1) =~= page.read_so_far().push(fields));
            }
            page = match page.take(
                fields, #[cfg(verus_keep_ghost)] origin, #[cfg(verus_keep_ghost)] before,
            ) {
                Some(page) => page,
                None => return Err(Refused::Chain),
            };
            i += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(opened(rows@).take(i as int) =~= opened(rows@));
            assert(before@ + page.read_so_far() =~= all);
        }
        Ok(page)
    }

    /// Check the claimed end. A continuation needs progress on this page.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.holds(origin@, before@),
        ensures
            out is Some <==> ends(origin@, before@ + self.read_so_far(), claimed)
                && (claimed is More ==> self.read_so_far().len() > 0),
            out matches Some((entries, end)) ==> {
                &&& entries@ == self.read_so_far()
                &&& match claimed {
                    ClaimedEnd::More(marker) => {
                        &&& end matches VerifiedChainEnd::More(next)
                        &&& next.issued(origin@, before@ + entries@)
                        &&& next.owner() == self.owner()
                        &&& next.next() == marker
                    },
                    ClaimedEnd::Birth => end is Birth,
                    ClaimedEnd::Floor(at) => end == VerifiedChainEnd::Floor(at),
                }
            },
    ))]
    pub(super) fn finish(
        self, claimed: ClaimedEnd,
        #[cfg(verus_keep_ghost)] origin: Ghost<Origin>,
        #[cfg(verus_keep_ghost)] before: Ghost<Seq<Fields>>,
    ) -> Option<(Vec<RestoredControlFields>, VerifiedChainEnd)> {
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
