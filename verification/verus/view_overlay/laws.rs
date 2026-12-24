// What a view key relies on: the bytes of its overlay say what was written, and there are no other bytes for it.

use crate::byte_reader::{Misread, Reader};
use crate::overlay::{Entry, entry_bytes, one_entry, proper, read, texts, used, write};
use vstd::prelude::*;

verus! {

/// VIEW-OVERLAY-1: an entry reads back as it was written, and the bytes behind it are left.
fn a_written_entry_reads_back(entry: Entry, rest: &[u8]) {
    let mut out: Vec<u8> = Vec::new();
    entry.write(&mut out);
    out.extend_from_slice(rest);
    let mut input = Reader::new(out.as_slice());
    assert(input.rest() =~= entry_bytes(entry) + rest@);
    let again = Entry::read(&mut input);
    proof { one_entry(entry, entry, rest@, rest@); }
    assert(again is Ok);
    proof { one_entry(entry, again->Ok_0, rest@, input.rest()); }
    assert(again == Ok::<Entry, Misread>(entry) && input.rest() == rest@);
}

/// VIEW-OVERLAY-2: bytes that are read as an overlay are what is written for it.
fn an_overlay_has_one_stored_form(bytes: &[u8]) {
    if let Ok(overlay) = read(bytes) {
        let again = write(overlay.patches.as_slice(), overlay.entries.as_slice());
        assert(again is Ok);
        assert(again->Ok_0@ == bytes@);
    }
}

/// The overlaid pages, each with the key of the patch that it is read from and its page there. Its pages ascend, so this is
/// what the map of a page view holds.
spec fn shown(keys: Seq<Seq<u8>>, entries: Seq<Entry>) -> Seq<(u32, Seq<u8>, u32)> {
    Seq::new(entries.len(), |i: int| (entries[i].page, keys[entries[i].patch as int], entries[i].patch_page))
}

proof fn used_grows(entries: Seq<Entry>, n: int)
    requires 0 <= n <= entries.len(),
    ensures 0 <= used(entries.take(n)) <= used(entries),
    decreases entries.len(),
{
    if n == entries.len() {
        assert(entries.take(n) =~= entries);
        if n > 0 {
            used_grows(entries.drop_last(), 0);
            assert(entries.drop_last().take(0) =~= Seq::empty());
        }
    } else {
        used_grows(entries.drop_last(), n);
        assert(entries.drop_last().take(n) =~= entries.take(n));
    }
}

/// The first `n` entries of two overlays that show the same are the same, and so are the keys that they name.
proof fn same_so_far(a: (Seq<Seq<u8>>, Seq<Entry>), b: (Seq<Seq<u8>>, Seq<Entry>), n: int)
    requires proper(a.0, a.1), proper(b.0, b.1), shown(a.0, a.1) == shown(b.0, b.1), 0 <= n <= a.1.len(),
    ensures
        a.1.len() == b.1.len(),
        used(a.1.take(n)) == used(b.1.take(n)),
        forall|j: int| 0 <= j < used(a.1.take(n)) ==> #[trigger] a.0[j] == b.0[j],
        forall|i: int| 0 <= i < n ==> #[trigger] a.1[i] == b.1[i],
    decreases n,
{
    assert(shown(a.0, a.1).len() == shown(b.0, b.1).len());
    if n > 0 {
        let at = n - 1;
        same_so_far(a, b, at);
        let named = used(a.1.take(at));
        let (x, y) = (a.1[at], b.1[at]);
        assert(shown(a.0, a.1)[at] == shown(b.0, b.1)[at]);
        assert(a.1.take(n).drop_last() =~= a.1.take(at) && a.1.take(n).last() == x);
        assert(b.1.take(n).drop_last() =~= b.1.take(at) && b.1.take(n).last() == y);
        used_grows(a.1, n);
        used_grows(b.1, n);
        used_grows(a.1, at);
        assert(x.patch <= named && y.patch <= named);
        assert(a.0[x.patch as int] == b.0[y.patch as int]);
        if x.patch < y.patch {
            assert(a.0[x.patch as int] == b.0[x.patch as int]);
            assert(b.0[x.patch as int] != b.0[y.patch as int]);
        }
        if y.patch < x.patch {
            assert(a.0[y.patch as int] == b.0[y.patch as int]);
            assert(a.0[y.patch as int] != a.0[x.patch as int]);
        }
        assert(x == y);
    }
}

/// VIEW-OVERLAY-3: two different byte strings never open to the same overlay, so a view has one key.
fn an_overlay_has_one_key(first: &[u8], second: &[u8]) {
    if let (Ok(a), Ok(b)) = (read(first), read(second)) {
        proof {
            let (p, q) = (texts(a.patches@), texts(b.patches@));
            if shown(p, a.entries@) == shown(q, b.entries@) {
                let all = a.entries@.len() as int;
                same_so_far((p, a.entries@), (q, b.entries@), all);
                assert(a.entries@.take(all) =~= a.entries@);
                assert(b.entries@.take(all) =~= b.entries@);
                assert(a.entries@ =~= b.entries@);
                assert(p =~= q);
                assert(first@ == second@);
            }
        }
    }
}

}
