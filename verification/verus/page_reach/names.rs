use crate::{address, fixed, readback};
use vstd::prelude::*;

verus! {
// A caller stages each allocation in a private image and installs
// that image only after the last allocation. Select any slot to check
// the exact name returned to the producer, including the final one.
fn staged(cursor: &mut u64, count: u64, slot: u64) -> (out: (bool, Option<u64>))
    requires *old(cursor) <= 0x4000_0000_0000_0000u64,
    ensures
        out.0 == (*old(cursor) as int + count as int <= 0x4000_0000_0000_0000u64),
        out.0 ==> *final(cursor) as int == *old(cursor) as int + count as int,
        !out.0 ==> *final(cursor) == *old(cursor),
        out.1.is_some() == (out.0 && slot < count),
        out.1 matches Some(seq) ==> seq as int ==
            0x8000_0000_0000_0000u64 + *old(cursor) as int + slot as int,
{
    let mut next = *cursor;
    let mut i = 0u64;
    let mut selected = None;
    while i < count
        invariant
            *cursor == *old(cursor),
            i <= count, next <= 0x4000_0000_0000_0000u64,
            next as int == *old(cursor) as int + i as int,
            selected.is_some() == (slot < i),
            selected matches Some(seq) ==> seq as int ==
                0x8000_0000_0000_0000u64 + *old(cursor) as int + slot as int,
        decreases count - i,
    {
        let seq = match readback::issue(&mut next) {
            Some(seq) => seq,
            None => return (false, None),
        };
        let fresh = readback::fresh(seq, true, *cursor, next);
        assert(fresh);
        if i == slot { selected = Some(seq); }
        i += 1;
    }
    *cursor = next;
    (true, selected)
}

// Issuance cannot reuse any previously checked local child. Keep the
// publication cut and the inherited-page owner completely arbitrary.
fn allocation(mut next: u64, past: u64, through: u64) {
    let old_child = readback::child(past, true, next);
    let was_valid = readback::valid_count(next);
    let before = next;
    let issued = readback::issue(&mut next);
    let is_valid = readback::valid_count(next);
    assert(was_valid == is_valid);
    if let Some(seq) = issued {
        let top = readback::sequence(through);
        let fresh = readback::fresh(seq, true, before, next);
        let inherited = readback::fresh(seq, false, before, next);
        assert(fresh && !inherited && seq < top);
        assert(old_child ==> past < seq);
    } else {
        assert(next == before);
    }
}

fn full() {
    let count = 0x4000_0000_0000_0000u64;
    let last = 0xbfff_ffff_ffff_ffffu64;
    let fits = readback::valid_count(count);
    let oversize = readback::valid_count(count + 1);
    let final_page = readback::child(last, true, count);
    let unissued = readback::child(last, true, count - 1);
    let inherited = readback::child(last, false, 0);
    assert(fits && !oversize && final_page && !unissued && inherited);
}

// A top reference and a dependency can never address the same slot,
// even when the publication cut is too large to recover from its name.
fn distinct(through: u64, local: bool, next: u64) {
    let seq = readback::sequence(through);
    let child = readback::child(seq, local, next);
    let fresh = readback::fresh(seq, local, 0, next);
    assert(!child && !fresh);
}

// Local names partition into old and newly allocated slots. An
// inherited dependency can be readable but is never a fresh write.
fn delta(seq: u64, local: bool, base: u64, next: u64) {
    let before = readback::child(seq, local, base);
    let after = readback::child(seq, local, next);
    let fresh = readback::fresh(seq, local, base, next);
    assert(fresh == (after && !before));
    assert(!local ==> (!fresh && (before == after)));
    if base <= next {
        assert(after == (before || fresh));
        assert(!(before && fresh));
    }
}

// A checked local path stays below the top's counter at every depth.
// References crossing a space boundary need separate lineage evidence.
fn descendants(parent: u64, mid: u64, leaf: u64, next: u64) {
    let checked = readback::child(parent, true, next);
    let first = readback::nested(parent, true, mid);
    let second = readback::nested(mid, true, leaf);
    let both = readback::nested(parent, true, leaf);
    let inherited = readback::nested(parent, false, mid);
    let local = readback::child(mid, true, next);
    let foreign = readback::child(mid, false, next);
    assert(first && second ==> both);
    assert(checked && first ==> local);
    assert(checked ==> inherited == foreign);
    assert(checked && foreign ==> first == (mid < parent));
}

// The order check accepts exactly the same-space children available
// before issuing the directory, even at the last available ordinal.
fn directory(mut next: u64, seq: u64) {
    let child = readback::child(seq, true, next);
    if let Some(parent) = readback::issue(&mut next) {
        let ok = readback::nested(parent, true, seq);
        let same = readback::nested(parent, true, parent);
        let future = readback::fresh(seq, true, next, 0x4000_0000_0000_0000u64);
        assert(ok == child);
        assert(!same && (future ==> !ok));
    }
}

// The writer, collector and inventory agree on the whole key in a
// space. Opaque suffixes are arbitrary bytes supplied by the caller.
proof fn separates(left: Seq<u8>, right: Seq<u8>)
    requires address::directory(left) == address::directory(right),
    ensures left == right,
{
    let common = address::directory(left);
    assert(common.skip(8) =~= fixed::hex(left));
    assert(common.skip(8) =~= fixed::hex(right));
    fixed::equal_bytes(left, right);
}

fn locations(
    a: &[u8; 32], b: &[u8; 32], x: u64, y: u64,
    m: Option<&[u8; 32]>, n: Option<&[u8; 32]>,
) {
    let first = address::key(a, x, m);
    let second = address::key(b, y, n);
    if first.as_slice() == second.as_slice() {
        assert(first@ == second@);
        proof {
            fixed::width(a@);
            fixed::width(b@);
            assert(first@.take(72) =~= address::directory(a@));
            assert(second@.take(72) =~= address::directory(b@));
            separates(a@, b@);
        }
        let sx = fixed::encode(x);
        let sy = fixed::encode(y);
        assert(first@.subrange(73, 89) =~= sx@);
        assert(second@.subrange(73, 89) =~= sy@);
        proof { fixed::same(x, y); }
        if let (Some(left), Some(right)) = (m, n) {
            assert(first@.skip(90) =~= fixed::hex(left@));
            assert(second@.skip(90) =~= fixed::hex(right@));
            proof { fixed::equal_bytes(left@, right@); }
            assert(left@ == right@);
        }
        assert(a@ == b@ && x == y && m.is_some() == n.is_some());
    }
}

// Every admission for a child makes its number unavailable.
fn component(space: &[u8; 32], observed: &[u8; 32], suffix: &[u8; 32], value: u64, base: u64) {
    let directory = address::prefix(observed);
    let encoded = fixed::encode(value);
    assert forall|i: int| 0 <= i < 16 implies
        (48 <= #[trigger] encoded@[i] <= 57 || 97 <= encoded@[i] <= 102) by {}
    let raw = address::key(space, value, None);
    let root = address::key(space, value, Some(suffix));
    let snapshot = address::snapshot(space, suffix);
    let top = address::listed(&directory, &root);
    let census = address::listed(&directory, &snapshot);
    assert(top.is_none() && census.is_none());
    let read = address::listed(&directory, &raw);
    proof {
        fixed::width(space@);
        assert(raw@.take(72) =~= address::directory(space@));
        if read.is_some() { separates(space@, observed@); }
        assert(raw@[72] == 47u8);
        assert forall|i: int| 73 <= i < 89 implies fixed::valid(#[trigger] raw@[i]) by {
            assert(raw@[i] == encoded@[i - 73]);
        }
    }
    assert(read.is_some() == (space@ == observed@));
    if read.is_none() { return; }
    proof {
        assert(raw@.skip(73) =~= fixed::digits(value, 16));
        assert(raw@.skip(73) =~= fixed::digits(read.unwrap(), 16));
        fixed::same(value, read.unwrap());
    }
    let seq = read.unwrap();
    let mut next = readback::include(base, seq);
    let child = readback::child(value, false, 0);
    assert(seq == value);
    assert(!child ==> next == base);
    if let Some(issued) = readback::issue(&mut next) {
        assert(issued != value);
        assert(child ==> issued > value);
    }
}

// Any successfully decoded component is the one canonical spelling;
// extensions, including the digest suffix of a top key, cannot match.
fn canonical(input: &[u8]) {
    if let Some(value) = fixed::decode(input) {
        let written = fixed::encode(value);
        assert(written@ == input@);
    } else {
        assert(input.len() != 16
            || exists|i: int| 0 <= i < 16 && !fixed::valid(#[trigger] input@[i]));
    }
}

// The least safe cursor is characterized by every comparison, even
// when listings repeat entries or arrive out of allocation order.
pub(super) open spec fn covers(directory: Seq<u8>, seen: Seq<Vec<u8>>, end: int, bound: u64) -> bool {
    forall|i: int| 0 <= i < end ==> address::covered(directory, (#[trigger] seen[i])@, bound)
}

fn resume(directory: &[u8], base: u64, seen: &[Vec<u8>], bound: u64) -> (out: (u64, usize))
    requires directory.len() == 72, base <= 0x4000_0000_0000_0000u64,
    ensures
        base <= out.0 <= 0x4000_0000_0000_0000u64,
        (out.0 <= bound) == (base <= bound && covers(directory@, seen@, seen@.len() as int, bound)),
        covers(directory@, seen@, seen@.len() as int, out.0),
        out.1 == if base == 0x4000_0000_0000_0000u64 { 0usize } else { seen.len() },
{
    if !readback::representable(base) {
        proof {
            assert forall|j: int| 0 <= j < seen.len() implies
                address::covered(directory@, (#[trigger] seen@[j])@, base) by {}
            if base <= bound {
                assert forall|j: int| 0 <= j < seen.len() implies
                    address::covered(directory@, (#[trigger] seen@[j])@, bound) by {}
            }
        }
        return (base, 0);
    }
    let (cursor, count, _) = consume(directory, base, seen, bound, 0);
    (cursor, count)
}

pub(super) open spec fn saturated(n: nat) -> nat {
    if n > u64::MAX { u64::MAX as nat } else { n }
}

// A started listing folds every accepted row, even when a previous
// page already exhausted the namespace or saturated the row count.
pub(super) fn consume(directory: &[u8], base: u64, seen: &[Vec<u8>], bound: u64, before: u64)
    -> (out: (u64, usize, u64))
    requires directory.len() == 72, base <= 0x4000_0000_0000_0000u64,
    ensures
        base <= out.0 <= 0x4000_0000_0000_0000u64,
        (out.0 <= bound) == (base <= bound && covers(directory@, seen@, seen@.len() as int, bound)),
        covers(directory@, seen@, seen@.len() as int, out.0),
        out.1 == seen.len(),
        out.2 as nat == saturated(before as nat + seen@.len()),
{
    let mut next = base;
    let mut billed = before;
    let mut i = 0;
    while i < seen.len()
        invariant
            billed as nat == saturated(before as nat + i as nat),
            i <= seen.len(), directory.len() == 72, base <= next <= 0x4000_0000_0000_0000u64,
            covers(directory@, seen@, i as int, next),
            (next <= bound) == (base <= bound && covers(directory@, seen@, i as int, bound)),
        decreases seen.len() - i,
    {
        let raw = &seen[i];
        let (now, charged) = address::reservation(directory, raw, (next, billed));
        billed = charged;
        assert((now <= bound) == (next <= bound && address::covered(directory@, raw@, bound)));
        assert(covers(directory@, seen@, i as int + 1, bound)
            == (covers(directory@, seen@, i as int, bound) && address::covered(directory@, raw@, bound)));
        assert forall|j: int| 0 <= j < i as int + 1 implies
            address::covered(directory@, (#[trigger] seen@[j])@, now) by {
            if j < i { assert(address::covered(directory@, seen@[j]@, next)); }
        }
        next = now;
        i += 1;
    }
    (next, i, billed)
}

// From that cursor or any later cursor, a successful issue writes bytes
// distinct from every prior name. Repeated and malformed rows are allowed.
fn after_listing(space: &[u8; 32], base: u64, seen: &[Vec<u8>], limit: u64, later: u64)
    requires base <= 0x4000_0000_0000_0000u64,
{
    let directory = address::prefix(space);
    let (cursor, _) = resume(&directory, base, seen, limit);
    let mut next = if later > cursor { later } else { cursor };
    if let Some(issued) = readback::issue(&mut next) {
        let bytes = address::key(space, issued, None);
        assert forall|j: int| 0 <= j < seen.len() implies (#[trigger] seen@[j])@ != bytes@ by {
            assert(address::covered(directory@, seen@[j]@, cursor));
            assert(bytes@ == directory@.push(47u8) + fixed::digits(issued, 16));
        }
    }
}

// Composing successive intervals charges each fresh name just once.
fn partition(seq: u64, local: bool, base: u64, middle: u64, next: u64)
    requires base <= middle <= next,
{
    let first = readback::fresh(seq, local, base, middle);
    let second = readback::fresh(seq, local, middle, next);
    let both = readback::fresh(seq, local, base, next);
    assert(both == (first || second));
    assert(!(first && second));
}

// The last representable child can move exactly to the final ordinal.
// A further increment is refused for the entire interval.
fn full_shift() {
    let limit = 0x4000_0000_0000_0000u64;
    let end = readback::shifted(limit - 2, 2);
    let last = readback::relocate(0xbfff_ffff_ffff_fffdu64, true, limit - 3, limit - 2, 2);
    let beyond = readback::relocate(0xbfff_ffff_ffff_fffdu64, true, limit - 3, limit - 2, 3);
    assert(end == Some(limit) && last == Some(0xbfff_ffff_ffff_ffffu64) && beyond.is_none());
}

// Renaming preserves every strict dependency between local children.
// Neither a prior local child nor a foreign page is shifted.
fn shift(base: u64, next: u64, amount: u64, child: u64, directory: u64, local: bool)
    requires base <= next,
{
    let end = readback::shifted(next, amount);
    let a = readback::relocate(child, local, base, next, amount);
    let b = readback::relocate(directory, true, base, next, amount);
    assert(end.is_some() == a.is_some() && end.is_some() == b.is_some());
    let Some(limit) = end else { return; };
    let before = readback::fresh(child, local, base, next);
    let later = readback::fresh(a.unwrap(), local, base + amount, limit);
    let was_child = readback::child(child, local, next);
    let is_child = readback::child(a.unwrap(), local, limit);
    assert(!before ==> a == Some(child));
    assert(was_child ==> is_child && before == later);
    let prior = readback::nested(directory, local, child);
    let moved = readback::nested(b.unwrap(), local, a.unwrap());
    let issued = readback::child(directory, true, next);
    assert(issued && was_child ==> (prior == moved));
    assert(issued ==> b.unwrap() < 0xc000_0000_0000_0000u64);
}

// Exact feasibility and minimality for arbitrary old and competing
// preparations. The listing may reveal an attempt beyond either one.
fn replace(base: u64, next: u64, after: u64, observed: u64, trial: u64, child: u64, old: u64)
    requires base <= next <= after,
{
    let choice = readback::replacement(base, next, after, observed);
    let ghost admissible =
        base as int + trial as int >= after &&
        base as int + trial as int >= observed &&
        next as int + trial as int > after &&
        next as int + trial as int <= 0x4000_0000_0000_0000u64;
    assert(admissible ==> choice.is_some() && choice.unwrap() <= trial);
    let Some(shift) = choice else { return; };
    let end = readback::shifted(next, shift).unwrap();
    let start = base + shift;
    assert(shift > 0 && start >= after && start >= observed && end > after);
    assert(end - start == next - base && end <= 0x4000_0000_0000_0000u64);
    let issued = readback::fresh(child, true, base, next);
    let moved = readback::relocate(child, true, base, next, shift).unwrap();
    let fresh = readback::fresh(moved, true, start, end);
    let prepared = readback::child(old, true, after);
    let listed = readback::child(old, true, observed);
    assert(issued ==> fresh && ((listed || prepared) ==> moved > old));
}

fn last_replacement() {
    let full = 0x4000_0000_0000_0000u64;
    let last = readback::replacement(7, 8, 8, full - 1);
    let exhausted = readback::replacement(7, 8, 8, full);
    let top = readback::replacement(full - 1, full - 1, full - 1, 0);
    let none = readback::replacement(full, full, full, 0);
    assert(last == Some((full - 8) as u64) && exhausted.is_none() && top == Some(1u64) && none.is_none());
}

// The reader recovers precisely the writer's absolute shift from
// just the two counters, even after repeated top-only retries.
fn adoption(base: u64, next: u64, after: u64, seen: u64, child: u64, local: bool) {
    let Some(write) = readback::replacement(base, next, after, seen) else { return; };
    let published = readback::shifted(next, write).unwrap();
    let read = readback::published_shift(base, next, published).unwrap();
    assert(read == write);
    let at_write = readback::relocate(child, local, base, next, write);
    let at_read = readback::relocate(child, local, base, next, read);
    assert(at_write.is_some() && at_write == at_read);
}

// Conversely, every positive shift the reader accepts could have
// been selected by the writer for some admissible high-water mark.
fn possible(base: u64, next: u64, published: u64) {
    let Some(shift) = readback::published_shift(base, next, published) else { return; };
    let end = readback::shifted(next, shift);
    assert(end == Some(published));
    if shift > 0 {
        let start = base + shift;
        let witness = readback::replacement(base, next, next, start);
        assert(witness == Some(shift) && start >= next);
    }
}

fn rejected_shift() {
    let overlap = readback::published_shift(2, 5, 7);
    let unchanged = readback::published_shift(2, 5, 5);
    let moved = readback::published_shift(2, 5, 8);
    let stale = readback::published_shift(2, 5, 4);
    let malformed = readback::published_shift(6, 5, 5);
    let oversized = readback::published_shift(2, 5, 0x4000_0000_0000_0001u64);
    assert(overlap.is_none() && stale.is_none() && malformed.is_none() && oversized.is_none());
    assert(unchanged == Some(0u64) && moved == Some(3u64));
}
}
