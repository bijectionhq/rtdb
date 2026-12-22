use crate::{address, fixed, path::ObjectKey, permanent::{self, ADMISSION}, readback, register, retry};
use crate::listing::{ListContinuation, ListingCursors};
use vstd::{laws_cmp::obeys_cmp, prelude::*, string::StringSliceAdditionalSpecFns};

verus! {
// A successful provider read returns register keys in the mounted
// space. Each key still has to pass the admission fold.
struct Page {
    entries: Vec<ObjectKey>,
    next: Option<ListContinuation>,
}

type Reply = Option<Page>;

spec fn prior(pages: Seq<Reply>, end: int, value: Seq<char>) -> bool {
    exists|j: int| 0 <= j < end && (#[trigger] pages[j] matches Some(p) &&
        p.next matches Some(s) && s.text() == value)
}

spec fn clear(directory: Seq<u8>, pages: Seq<Reply>, end: int) -> bool {
    forall|i: int| 0 <= i < end ==> (#[trigger] pages[i] matches Some(p) &&
        valid(directory, p.entries@, p.entries@.len() as int) &&
        (p.next matches Some(s) && s.text().len() > 0 && !prior(pages, i, s.text())))
}

spec fn saturated(n: nat) -> nat {
    if n > u64::MAX { u64::MAX as nat } else { n }
}

spec fn logical(row: ObjectKey) -> Seq<u8> {
    row.raw().skip(ADMISSION.spec_bytes().len() as int + 1)
}

spec fn valid(directory: Seq<u8>, entries: Seq<ObjectKey>, end: int) -> bool {
    forall|j: int| 0 <= j < end ==> permanent::admitted(
        (#[trigger] entries[j]).raw(), ADMISSION.spec_bytes(), directory,
    )
}

spec fn covers(directory: Seq<u8>, entries: Seq<ObjectKey>, end: int, bound: u64) -> bool {
    forall|j: int| 0 <= j < end ==> address::covered(
        directory, logical(#[trigger] entries[j]), bound,
    )
}

// A rejected row discards the whole provisional page. The first
// component counts entries accepted before exhaustion or rejection.
fn consume(
    root: &ObjectKey, directory: &ObjectKey, base: u64, entries: &[ObjectKey], bound: u64, before: u64,
) -> (out: (usize, Option<(u64, u64)>))
    requires
        root.raw() == ADMISSION.spec_bytes(), directory.raw().len() == 72,
        base <= 0x4000_0000_0000_0000u64,
    ensures
        out.0 <= entries.len(),
        valid(directory.raw(), entries@, out.0 as int),
        out.0 < entries.len() ==> !permanent::admitted(
            entries@[out.0 as int].raw(), ADMISSION.spec_bytes(), directory.raw(),
        ),
        out.1.is_some() == (out.0 == entries.len()),
        out.1.is_some() == valid(directory.raw(), entries@, entries@.len() as int),
        out.1 matches Some((now, total)) ==> {
            &&& base <= now <= 0x4000_0000_0000_0000u64
            &&& covers(directory.raw(), entries@, entries@.len() as int, now)
            &&& (now <= bound) == (base <= bound &&
                    covers(directory.raw(), entries@, entries@.len() as int, bound))
            &&& total as nat == saturated(before as nat + entries@.len())
        },
{
    let mut next = base;
    let mut billed = before;
    let mut i = 0;
    while i < entries.len()
        invariant
            root.raw() == ADMISSION.spec_bytes(), directory.raw().len() == 72,
            base <= next <= 0x4000_0000_0000_0000u64, i <= entries.len(),
            valid(directory.raw(), entries@, i as int),
            covers(directory.raw(), entries@, i as int, next),
            (next <= bound) == (base <= bound && covers(directory.raw(), entries@, i as int, bound)),
            billed as nat == saturated(before as nat + i as nat),
        decreases entries.len() - i,
    {
        let Ok(Some(key)) = permanent::project(&entries[i], root, directory) else {
            assert(!valid(directory.raw(), entries@, entries@.len() as int));
            return (i, None);
        };
        let raw = key.as_str().as_bytes();
        let (now, charged) = address::reservation(directory.as_str().as_bytes(), raw, (next, billed));
        proof {
            let dir = directory.raw();
            assert(raw@ == logical(entries@[i as int]));
            assert(valid(dir, entries@, i as int + 1));
            assert((now <= bound) == (next <= bound && address::covered(dir, raw@, bound)));
            assert(covers(dir, entries@, i as int + 1, bound)
                == (covers(dir, entries@, i as int, bound) && address::covered(dir, raw@, bound)));
            assert forall|j: int| 0 <= j < i as int + 1 implies
                address::covered(dir, logical(#[trigger] entries@[j]), now) by {
                if j < i { assert(address::covered(dir, logical(entries@[j]), next)); }
            }
        }
        next = now;
        billed = charged;
        i += 1;
    }
    (i, Some((next, billed)))
}

spec fn covered(directory: Seq<u8>, reply: Reply, bound: u64) -> bool {
    reply matches Some(p) && valid(directory, p.entries@, p.entries@.len() as int)
        && covers(directory, p.entries@, p.entries@.len() as int, bound)
}

spec fn all(directory: Seq<u8>, pages: Seq<Reply>, end: int, bound: u64) -> bool {
    forall|i: int| 0 <= i < end ==> covered(directory, #[trigger] pages[i], bound)
}

// Rows in fully accepted pages. A failing reply additionally records
// the number of row projections attempted before the first refusal.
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
                address::covered(directory, logical(#[trigger] rows[k]), now) by {
                assert(address::covered(directory, logical(rows[k]), old));
            }
        }
    }
}

// Return the number of accepted nonterminal pages and the outcome of
// the traversal. Only an explicit final page can release the cursor.
fn follow(directory: &ObjectKey, base: u64, pages: &[Reply], bound: u64)
    -> (out: (usize, Option<Result<(u64, u64), Ghost<usize>>>, Ghost<nat>))
    requires obeys_cmp::<String>(), directory.raw().len() == 72, base < 0x4000_0000_0000_0000u64,
    ensures
        out.0 <= pages.len(),
        clear(directory.raw(), pages@, out.0 as int),
        out.2@ == rows(pages@, out.0 as nat + if out.1 matches Some(Ok(_)) { 1nat } else { 0nat }),
        out.1.is_none() == (out.0 == pages.len()),
        out.0 < pages.len() ==> match pages@[out.0 as int] {
            None => out.1 matches Some(Err(tried)) && tried@ == 0,
            Some(page) => {
                let entries = page.entries@;
                let rejected = page.next matches Some(s) &&
                    (s.text().len() == 0 || prior(pages@, out.0 as int, s.text()));
                let accepted = valid(directory.raw(), entries, entries.len() as int);
                &&& page.next.is_none() || rejected || !accepted
                &&& (out.1.unwrap() is Ok) == (page.next.is_none() && accepted)
                &&& out.1 matches Some(Err(tried)) ==> {
                    if rejected { tried@ == 0 }
                    else {
                        &&& 0 < tried@ <= entries.len()
                        &&& valid(directory.raw(), entries, tried@ as int - 1)
                        &&& !permanent::admitted(entries[tried@ as int - 1].raw(),
                            ADMISSION.spec_bytes(), directory.raw())
                    }
                }
            },
        },
        out.1 matches Some(Ok((end, billed))) ==> {
            &&& billed as nat == saturated(out.2@)
            &&& base <= end <= 0x4000_0000_0000_0000u64
            &&& all(directory.raw(), pages@, out.0 as int + 1, end)
            &&& (end <= bound) == (base <= bound && all(directory.raw(), pages@, out.0 as int + 1, bound))
        },
{
    let root = register::admission();
    let mut cursors = ListingCursors::default();
    let mut next = base;
    let mut billed = 0u64;
    let ghost mut work = 0nat;
    let mut i = 0;
    while i < pages.len()
        invariant
            root.raw() == ADMISSION.spec_bytes(),
            obeys_cmp::<String>(), directory.raw().len() == 72, base <= next <= 0x4000_0000_0000_0000u64,
            all(directory.raw(), pages@, i as int, next),
            (next <= bound) == (base <= bound && all(directory.raw(), pages@, i as int, bound)),
            work == rows(pages@, i as nat), billed as nat == saturated(work),
            i <= pages.len(), clear(directory.raw(), pages@, i as int), cursors.valid(),
            forall|s: Seq<char>| #[trigger] cursors.tokens().contains(s) == prior(pages@, i as int, s),
        decreases pages.len() - i,
    {
        let Some(page) = &pages[i] else { return (i, Some(Err(Ghost(0usize))), Ghost(work)); };
        let ghost before = cursors.tokens();
        let accepted = cursors.accept(page.next.as_ref());
        if !accepted { return (i, Some(Err(Ghost(0usize))), Ghost(work)); }
        let (count, result) = consume(&root, directory, next, &page.entries, bound, billed);
        let Some((now, total)) = result else {
            return (i, Some(Err(Ghost((count + 1) as usize))), Ghost(work));
        };
        proof {
            extend(directory.raw(), pages@, i as int, next, now, bound);
            work = work + count as nat;
            assert(work == rows(pages@, i as nat + 1));
            assert(total as nat == saturated(work));
        }
        next = now;
        billed = total;
        let Some(token) = page.next.as_ref() else { return (i, Some(Ok((next, billed))), Ghost(work)); };
        assert(clear(directory.raw(), pages@, i as int + 1));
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
            forall|j: int| 0 <= j < entries.len() ==> (#[trigger] entries[j]).raw() != ADMISSION.spec_bytes().push(47u8) + bytes
        },
{
    assert forall|i: int| 0 <= i <= end implies {
        let entries = (#[trigger] pages[i]).unwrap().entries@;
        forall|j: int| 0 <= j < entries.len() ==> (#[trigger] entries[j]).raw() != ADMISSION.spec_bytes().push(47u8) + bytes
    } by {
        assert(covered(directory, pages[i], cursor));
        let entries = pages[i].unwrap().entries@;
        assert forall|j: int| 0 <= j < entries.len() implies (#[trigger] entries[j]).raw() != ADMISSION.spec_bytes().push(47u8) + bytes by {
            assert(address::covered(directory, logical(entries[j]), cursor));
            assert(logical(entries[j]) != bytes);
            if entries[j].raw() == ADMISSION.spec_bytes().push(47u8) + bytes {
                assert(logical(entries[j]) =~= bytes);
            }
        }
    }
}

// The first subsequent allocation, even after further valid increments,
// must differ from every entry of every consumed page.
fn fresh(space: &[u8; 32], scope: &ObjectKey, base: u64, pages: &[Reply], bound: u64, later: u64)
    requires scope.raw() == address::directory(space@), obeys_cmp::<String>(), base < 0x4000_0000_0000_0000u64,
{
    let directory = address::prefix(space);
    let (end, result, _) = follow(scope, base, pages, bound);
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
    space: &[u8; 32], scope: &ObjectKey, base: u64, next: u64, pages: &[Reply], bound: u64, terminals: u64, child: u64,
)
    requires
        scope.raw() == address::directory(space@), obeys_cmp::<String>(), base <= next < 0x4000_0000_0000_0000u64,
        terminals > 0,
{
    let directory = address::prefix(space);
    let (end, result, work) = follow(scope, next, pages, bound);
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
