//! Read a restore chain one page at a time through the production page
//! verifier, and compare it with the same entries in a single page.

use crate::chain::{Named, legal};
use crate::coord::DatabaseId;
use crate::pages::{directions, physical, ready, row};
use crate::restored::{RestoredControlFields as Fields, edge, linked};
use crate::chain_page::{self,
    ChainPage, ClaimedEnd, Origin, RestoreChainStart, RestoreContinuation, VerifiedChainEnd, chain, ends, opened,
    starts, whole,
};
use vstd::prelude::*;

verus! {

/// One reply: the database it was checked for, its opened entries and the marker it says to continue at.
struct Page {
    database: DatabaseId,
    entries: Vec<Fields>,
    next: u64,
}

#[verifier::opaque]
spec fn flat(pages: Seq<Page>) -> Seq<Fields>
    decreases pages.len(),
{
    if pages.len() == 0 { Seq::empty() } else { flat(pages.drop_last()) + pages.last().entries@ }
}

/// A reply before the last is for this database, makes progress and names the marker its last entry names.
spec fn continues(page: Page, database: DatabaseId) -> bool {
    &&& page.database == database
    &&& page.entries@.len() > 0
    &&& page.entries@.last().named() == Some(page.next)
}

spec fn all_continue(pages: Seq<Page>, database: DatabaseId) -> bool {
    forall|i: int| 0 <= i < pages.len() ==> continues(#[trigger] pages[i], database)
}

proof fn grows(pages: Seq<Page>, count: int)
    requires 0 <= count <= pages.len(),
    ensures
        flat(pages.take(count)).len() <= flat(pages).len(),
        flat(pages).take(flat(pages.take(count)).len() as int) == flat(pages.take(count)),
    decreases pages.len() - count,
{
    if count == pages.len() {
        assert(pages.take(count) =~= pages);
        assert(flat(pages).take(flat(pages).len() as int) =~= flat(pages));
    } else {
        grows(pages, count + 1);
        let next = pages.take(count + 1);
        assert(next.drop_last() =~= pages.take(count));
        assert(flat(next) == flat(pages.take(count)) + next.last().entries@) by { reveal(flat); }
        assert(flat(pages.take(count)) =~= flat(pages).take(flat(pages.take(count)).len() as int));
    }
}

pub(crate) fn entries<'a>(
    page: ChainPage<'a>, records: &[Fields], Ghost(origin): Ghost<Origin>, Ghost(before): Ghost<Seq<Fields>>,
) -> (out: Option<ChainPage<'a>>)
    requires page.holds(origin, before), page.read_so_far().len() == 0,
    ensures
        out is Some <==> chain(origin, before + records@),
        out matches Some(read) ==> {
            &&& read.holds(origin, before)
            &&& read.owner() == page.owner()
            &&& read.read_so_far() == records@
        },
{
    let open = |record: &Fields| -> (reply: Result<Fields, ()>)
        ensures reply == Ok::<Fields, ()>(*record),
    {
        Ok(*record)
    };
    let ghost rows = records@.map_values(|f: Fields| Some(f));
    proof {
        assert(whole(rows));
        assert(chain_page::opens(records@, open, rows));
        assert(opened(rows) =~= records@);
        assert(page.read_so_far() + records@ =~= records@);
        assert(before + page.read_so_far() + records@ =~= before + records@);
    }
    match page.read(records, open) {
        Ok(read) => Some(read),
        Err(_) => None,
    }
}

/// The reference: every entry in one reply.
fn single(
    database: DatabaseId, start: RestoreChainStart<'_>, records: &[Fields], end: ClaimedEnd, Ghost(origin): Ghost<Origin>,
) -> (ok: bool)
    requires start.after(origin, Seq::empty()), !(start is Continue),
    ensures ok == (chain(origin, records@) && ends(origin, records@, end)),
{
    let ghost none = Seq::<Fields>::empty();
    proof {
        assert(none + records@ =~= records@);
        if chain(origin, records@) { chain_page::prefix(origin, records@, 0); assert(records@.take(0) =~= none); }
    }
    let Some(page) = ChainPage::open(database, start) else { return false };
    let Some(page) = entries(page, records, Ghost(origin), Ghost(none)) else { return false };
    page.finish(end, Ghost(origin), Ghost(none)).is_some()
}

/// Resume through the issued continuation only. The loop never sees an earlier page again.
fn paged<'a>(
    database: DatabaseId, start: RestoreChainStart<'a>, pages: &[Page], last: &[Fields], end: ClaimedEnd,
    Ghost(origin): Ghost<Origin>,
) -> (ok: bool)
    requires start.after(origin, Seq::empty()), !(start is Continue),
    ensures ok == {
        &&& all_continue(pages@, database)
        &&& chain(origin, flat(pages@) + last@)
        &&& ends(origin, flat(pages@) + last@, end)
        &&& end is More ==> last@.len() > 0
    },
{
    let ghost full = flat(pages@) + last@;
    let mut start = start;
    let mut i = 0;
    proof {
        assert(pages@.take(0) =~= Seq::empty());
        assert(flat(pages@.take(0)) == Seq::<Fields>::empty()) by { reveal(flat); }
        if chain(origin, full) { chain_page::prefix(origin, full, 0); assert(full.take(0) =~= Seq::empty()); }
    }
    while i < pages.len()
        invariant
            i <= pages@.len(),
            full == flat(pages@) + last@,
            start.after(origin, flat(pages@.take(i as int))),
            start.for_database(database),
            i > 0 ==> start is Continue,
            forall|j: int| 0 <= j < i ==> continues(#[trigger] pages@[j], database),
            chain(origin, full) ==> starts(origin, flat(pages@.take(i as int))),
        decreases pages@.len() - i,
    {
        let ghost before = flat(pages@.take(i as int));
        let ghost through = before + pages@[i as int].entries@;
        proof {
            assert(pages@.take(i + 1).drop_last() =~= pages@.take(i as int));
            assert(flat(pages@.take(i + 1)) == through) by { reveal(flat); }
            grows(pages@, i + 1);
            assert(full.take(through.len() as int) =~= through);
            if chain(origin, full) { chain_page::prefix(origin, full, through.len() as int); }
            assert(before.len() > 0 || pages@[i as int].entries@.len() > 0 ==> through.last() ==
                if pages@[i as int].entries@.len() > 0 { pages@[i as int].entries@.last() } else { before.last() });
        }
        let page = &pages[i];
        // A page for another database cannot start this walk either.
        let same = page.database.0 == database.0;
        proof { if same { assert(page.database.0 =~= database.0); } }
        if i == 0 && !same { return false; }
        let Some(open) = ChainPage::open(page.database, start) else {
            return false;
        };
        let Some(read) = entries(open, &page.entries, Ghost(origin), Ghost(before)) else { return false };
        let Some((_, VerifiedChainEnd::More(next))) = read.finish(
            ClaimedEnd::More(page.next), Ghost(origin), Ghost(before),
        ) else {
            proof { assert(!continues(pages@[i as int], database)); }
            return false;
        };
        proof { next.names(origin, through); }
        start = RestoreChainStart::Continue(next);
        i += 1;
    }
    let ghost before = flat(pages@);
    proof { assert(pages@.take(i as int) =~= pages@); }
    let Some(open) = ChainPage::open(database, start) else { return false };
    let Some(read) = entries(open, last, Ghost(origin), Ghost(before)) else { return false };
    read.finish(end, Ghost(origin), Ghost(before)).is_some()
}

/// Any paging of the same entries gives the unpaged verdict, whatever page sizes the server chose.
fn same_verdict<'a>(
    database: DatabaseId, head: Option<&'a Fields>, marker: u64, from_head: bool,
    pages: &[Page], last: &[Fields], joined: &[Fields], end: ClaimedEnd,
) -> (out: (bool, bool))
    requires
        joined@ == flat(pages@) + last@,
        all_continue(pages@, database),
        end is More ==> last@.len() > 0,
    ensures out.0 == out.1,
{
    if from_head {
        let ghost origin = Origin::Head(match head { Some(h) => Some(*h), None => None });
        let a = paged(database, RestoreChainStart::FromHead(head), pages, last, end, Ghost(origin));
        let b = single(database, RestoreChainStart::FromHead(head), joined, end, Ghost(origin));
        (a, b)
    } else {
        let ghost origin = Origin::Marker(marker);
        let a = paged(database, RestoreChainStart::FromMarker(marker), pages, last, end, Ghost(origin));
        let b = single(database, RestoreChainStart::FromMarker(marker), joined, end, Ghost(origin));
        (a, b)
    }
}

/// A continuation never opens a page of any other database.
fn foreign(next: RestoreContinuation, other: DatabaseId, Ghost(origin): Ghost<Origin>, Ghost(before): Ghost<Seq<Fields>>)
    requires next.issued(origin, before), next.owner() != other,
{
    assert(RestoreChainStart::Continue(next).after(origin, before));
    let page = ChainPage::open(other, RestoreChainStart::Continue(next));
    assert(page is None);
}

/// After a break the next entry must carry the named marker, and every
/// newer cap still constrains it, including caps from pages long gone.
fn pending(
    next: RestoreContinuation, database: DatabaseId, entry: Fields, newer: usize,
    Ghost(origin): Ghost<Origin>, Ghost(before): Ghost<Seq<Fields>>,
) -> (ok: bool)
    requires next.issued(origin, before), newer < before.len(),
    ensures
        ok ==> next.owner() == database && entry.marker_version.0 == next.next(),
        entry.cap_position.0 < before[newer as int].cap_position.0 < entry.marker_version.0 ==> !ok,
        next.owner() == database ==> ok == edge(before.push(entry), before.len() as int),
{
    proof {
        next.names(origin, before);
        let rows = before.push(entry);
        assert(before + seq![entry] =~= rows);
        assert(rows[newer as int] == before[newer as int]);
        assert(rows[before.len() - 1] == before.last());
        if edge(rows, before.len() as int) {
            assert forall|i: int| 0 <= i < rows.len() implies #[trigger] edge(rows, i) by {
                if i < before.len() {
                    assert(edge(before, i));
                    assert forall|j: int| 0 <= j < i implies
                        !(rows[i].cap_position.0 < (#[trigger] rows[j]).cap_position.0 < rows[i].marker_version.0) by {
                        assert(rows[j] == before[j]);
                    }
                }
            }
            assert(rows[0] == before[0]);
        }
        if chain(origin, rows) { assert(edge(rows, before.len() as int)); }
    }
    let one = [entry];
    assert(one@ =~= seq![entry]);
    assert(RestoreChainStart::Continue(next).after(origin, before));
    let Some(page) = ChainPage::open(database, RestoreChainStart::Continue(next)) else {
        return false;
    };
    entries(page, &one, Ghost(origin), Ghost(before)).is_some()
}

spec fn oldest_first(rows: Seq<Fields>) -> Seq<Named> {
    Seq::new(rows.len(), |i: int| (rows[rows.len() - 1 - i].named(), rows[rows.len() - 1 - i].projected()))
}

spec fn slots(rows: Seq<Fields>) -> Seq<u64> {
    Seq::new(rows.len(), |i: int| rows[rows.len() - 1 - i].marker_position.0)
}

/// Reading back to birth is the forward checkpoint validator's judgment plus physical order.
proof fn forward(rows: Seq<Fields>)
    requires rows.len() > 0,
    ensures (linked(rows) && rows.last().named() is None) == (legal(oldest_first(rows)) && physical(slots(rows))),
{
    let h = oldest_first(rows);
    let at = slots(rows);
    let n = rows.len() as int;
    directions(h, at);
    reveal(ready);
    if linked(rows) && rows.last().named() is None {
        assert forall|i: int| 0 <= i < n implies #[trigger] row(h, at, i) by {
            let k = n - 1 - i;
            assert(edge(rows, k));
            if k > 0 { assert(edge(rows, k - 1)); }
            if i > 0 { assert(edge(rows, k + 1)); }
            assert forall|j: int| i < j < n implies
                !(h[i].1.cap.0 < (#[trigger] h[j]).1.cap.0 < h[i].1.marker.0) by {
                assert(h[j].1.cap.0 == rows[n - 1 - j].cap_position.0);
            }
        }
    }
    if ready(h, at, 0) {
        assert forall|k: int| 0 <= k < n implies #[trigger] edge(rows, k) by {
            let i = n - 1 - k;
            assert(row(h, at, i));
            if k > 0 { assert(row(h, at, i + 1)); }
            assert forall|j: int| 0 <= j < k implies
                !(rows[k].cap_position.0 < (#[trigger] rows[j]).cap_position.0 < rows[k].marker_version.0) by {
                assert(h[n - 1 - j].1.cap.0 == rows[j].cap_position.0);
            }
        }
        assert(row(h, at, 0));
    }
}

/// A client that pages from its verified head to birth holds exactly the complete history the forward check admits.
fn complete(database: DatabaseId, head: &Fields, pages: &[Page], last: &[Fields]) -> (ok: bool)
    requires flat(pages@).len() + last@.len() > 0,
    ensures ok == {
        let rows = flat(pages@) + last@;
        &&& all_continue(pages@, database)
        &&& rows[0] == *head
        &&& legal(oldest_first(rows)) && physical(slots(rows))
    },
{
    let ghost origin = Origin::Head(Some(*head));
    let ghost rows = flat(pages@) + last@;
    proof {
        forward(rows);
        if linked(rows) { assert(edge(rows, 0)); }
    }
    paged(database, RestoreChainStart::FromHead(Some(head)), pages, last, ClaimedEnd::Birth, Ghost(origin))
}

} // verus!
