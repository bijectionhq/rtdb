use crate::{address, fixed, names, readback, retry};
use crate::listing::{ListContinuation, ListingCursors};
use vstd::{laws_cmp::obeys_cmp, prelude::*};

verus! {
// A successful page carries the logical name bytes delivered by the
// admission fold. A failed provider read or row validation is None.
struct Page {
    entries: Vec<Vec<u8>>,
    next: Option<ListContinuation>,
}

type Reply = Option<Page>;

spec fn prior(pages: Seq<Reply>, end: int, value: Seq<char>) -> bool {
    exists|j: int| 0 <= j < end && (#[trigger] pages[j] matches Some(p) &&
        p.next matches Some(s) && s.text() == value)
}

spec fn clear(pages: Seq<Reply>, end: int) -> bool {
    forall|i: int| 0 <= i < end ==> (#[trigger] pages[i] matches Some(p) &&
        p.next matches Some(s) && s.text().len() > 0 && !prior(pages, i, s.text()))
}

spec fn covered(directory: Seq<u8>, reply: Reply, bound: u64) -> bool {
    reply matches Some(p) && names::covers(directory, p.entries@, p.entries@.len() as int, bound)
}

spec fn all(directory: Seq<u8>, pages: Seq<Reply>, end: int, bound: u64) -> bool {
    forall|i: int| 0 <= i < end ==> covered(directory, #[trigger] pages[i], bound)
}

// Rows in fully accepted pages. Failed read or validation attempts
// can do additional work before they discard the provisional result.
spec fn rows(pages: Seq<Reply>, end: nat) -> nat
    decreases end,
{
    if end == 0 { 0 }
    else {
        rows(pages, (end - 1) as nat) + match pages[end - 1] {
            Some(page) => page.entries@.len(),
            None => 0,
        }
    }
}

proof fn extend(directory: Seq<u8>, pages: Seq<Reply>, i: int, old: u64, now: u64, bound: u64)
    requires
        0 <= i < pages.len(), old <= now,
        all(directory, pages, i, old), covered(directory, pages[i], now),
    ensures
        all(directory, pages, i + 1, now),
        all(directory, pages, i + 1, bound) ==
            (all(directory, pages, i, bound) && covered(directory, pages[i], bound)),
{
    assert forall|j: int| 0 <= j < i + 1 implies covered(directory, #[trigger] pages[j], now) by {
        if j < i {
            assert(covered(directory, pages[j], old));
            let rows = pages[j].unwrap().entries@;
            assert forall|k: int| 0 <= k < rows.len() implies
                address::covered(directory, (#[trigger] rows[k])@, now) by {
                assert(address::covered(directory, rows[k]@, old));
            }
        }
    }
}

// Return the number of accepted nonterminal pages and the outcome of
// the traversal. Only an explicit final page can release the cursor.
fn follow(directory: &[u8], base: u64, pages: &[Reply], bound: u64)
    -> (out: (usize, Option<Result<(u64, u64), ()>>, Ghost<nat>))
    requires obeys_cmp::<String>(), directory.len() == 72, base < 0x4000_0000_0000_0000u64,
    ensures
        out.0 <= pages.len(),
        clear(pages@, out.0 as int),
        out.2@ == rows(pages@, out.0 as nat + if out.1 matches Some(Ok(_)) { 1nat } else { 0nat }),
        out.1.is_none() == (out.0 == pages.len()),
        out.0 < pages.len() ==> match pages@[out.0 as int] {
            None => out.1 == Some(Err(())),
            Some(page) => match page.next {
                None => out.1.unwrap() is Ok,
                Some(s) => out.1 == Some(Err(())) &&
                    (s.text().len() == 0 || prior(pages@, out.0 as int, s.text())),
            },
        },
        out.1 matches Some(Ok((end, billed))) ==> {
            &&& billed as nat == names::saturated(out.2@)
            &&& base <= end <= 0x4000_0000_0000_0000u64
            &&& all(directory@, pages@, out.0 as int + 1, end)
            &&& (end <= bound) == (base <= bound && all(directory@, pages@, out.0 as int + 1, bound))
        },
{
    let mut cursors = ListingCursors::default();
    let mut next = base;
    let mut billed = 0u64;
    let ghost mut work = 0nat;
    let mut i = 0;
    while i < pages.len()
        invariant
            obeys_cmp::<String>(), directory.len() == 72, base <= next <= 0x4000_0000_0000_0000u64,
            all(directory@, pages@, i as int, next),
            (next <= bound) == (base <= bound && all(directory@, pages@, i as int, bound)),
            work == rows(pages@, i as nat), billed as nat == names::saturated(work),
            i <= pages.len(), clear(pages@, i as int), cursors.valid(),
            forall|s: Seq<char>| #[trigger] cursors.tokens().contains(s) == prior(pages@, i as int, s),
        decreases pages.len() - i,
    {
        let Some(page) = &pages[i] else { return (i, Some(Err(())), Ghost(work)); };
        let ghost before = cursors.tokens();
        let accepted = cursors.accept(page.next.as_ref());
        if !accepted { return (i, Some(Err(())), Ghost(work)); }
        let (now, count, total) = names::consume(directory, next, &page.entries, bound, billed);
        proof {
            extend(directory@, pages@, i as int, next, now, bound);
            work = work + count as nat;
            assert(work == rows(pages@, i as nat + 1));
            assert(total as nat == names::saturated(work));
        }
        next = now;
        billed = total;
        let Some(token) = page.next.as_ref() else { return (i, Some(Ok((next, billed))), Ghost(work)); };
        assert(clear(pages@, i as int + 1));
        assert forall|s: Seq<char>| #[trigger] cursors.tokens().contains(s)
            == prior(pages@, i as int + 1, s) by {
            assert(before.contains(s) == prior(pages@, i as int, s));
            if s == token.text() { assert(prior(pages@, i as int + 1, s)); }
        }
        i += 1;
    }
    (i, None, Ghost(work))
}

proof fn absent(
    directory: Seq<u8>, pages: Seq<Reply>, end: int, cursor: u64, issued: u64, bytes: Seq<u8>,
)
    requires
        0 <= end < pages.len(), all(directory, pages, end + 1, cursor),
        0x8000_0000_0000_0000u64 + cursor as int <= (issued as int) < 0xc000_0000_0000_0000u64,
        bytes == directory.push(47u8) + fixed::digits(issued, 16),
    ensures
        forall|i: int| 0 <= i <= end ==> {
            let entries = (#[trigger] pages[i]).unwrap().entries@;
            forall|j: int| 0 <= j < entries.len() ==> (#[trigger] entries[j])@ != bytes
        },
{
    assert forall|i: int| 0 <= i <= end implies {
        let entries = (#[trigger] pages[i]).unwrap().entries@;
        forall|j: int| 0 <= j < entries.len() ==> (#[trigger] entries[j])@ != bytes
    } by {
        assert(covered(directory, pages[i], cursor));
        let entries = pages[i].unwrap().entries@;
        assert forall|j: int| 0 <= j < entries.len() implies (#[trigger] entries[j])@ != bytes by {
            assert(address::covered(directory, entries[j]@, cursor));
        }
    }
}

// The first subsequent allocation, even after further valid increments,
// must differ from every entry of every consumed page.
fn fresh(space: &[u8; 32], base: u64, pages: &[Reply], bound: u64, later: u64)
    requires obeys_cmp::<String>(), base < 0x4000_0000_0000_0000u64,
{
    let directory = address::prefix(space);
    let (end, result, _) = follow(&directory, base, pages, bound);
    let Some(Ok((cursor, _))) = result else { return; };
    let mut next = if later > cursor { later } else { cursor };
    if let Some(issued) = readback::issue(&mut next) {
        let bytes = address::key(space, issued, None);
        assert(issued as int >= 0x8000_0000_0000_0000u64 + cursor as int);
        proof { absent(directory@, pages@, end as int, cursor, issued, bytes@); }
    }
}

// Feed the actual cursor and saturated count from a successful scan
// into an arbitrary run. A budget failure consumes every observed row.
// Any translated child in the resulting image clears every listed key.
fn after_scan(
    space: &[u8; 32], base: u64, next: u64, pages: &[Reply], bound: u64, terminals: u64, child: u64,
)
    requires
        obeys_cmp::<String>(), base <= next < 0x4000_0000_0000_0000u64,
        terminals > 0,
{
    let directory = address::prefix(space);
    let (end, result, work) = follow(&directory, next, pages, bound);
    let Some(Ok((cursor, billed))) = result else { return; };
    let (moves, finish, outcome) = retry::attempts(base, next, cursor, billed, terminals);
    assert(moves <= work@);
    assert(outcome is Unlisted ==> work@ == moves && moves < terminals);
    assert(outcome is Complete ==> terminals <= work@);
    let shift = readback::published_shift(base, next, finish).unwrap();
    assert((shift > 0) == (moves > 0));
    if moves > 0 && readback::fresh(child, true, base, next) {
        let moved = readback::relocate(child, true, base, next, shift).unwrap();
        let bytes = address::key(space, moved, None);
        proof { absent(directory@, pages@, end as int, cursor, moved, bytes@); }
    }
}
}
