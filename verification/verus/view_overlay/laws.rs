// What a view key relies on: the bytes of its overlay say what was written, and there are no other bytes for it.

use crate::byte_reader::{Misread, Reader};
use crate::overlay::{Entry, distinct, entry_bytes, one_entry, proper, read, texts, used, write};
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

/// What two overlays that show the same have in common at entry `i`.
proof fn same_shown(a: (Seq<Seq<u8>>, Seq<Entry>), b: (Seq<Seq<u8>>, Seq<Entry>), i: int)
    requires shown(a.0, a.1) == shown(b.0, b.1), 0 <= i < a.1.len(),
    ensures
        i < b.1.len(),
        a.1[i].page == b.1[i].page,
        a.1[i].patch_page == b.1[i].patch_page,
        a.0[a.1[i].patch as int] == b.0[b.1[i].patch as int],
{
    assert(shown(a.0, a.1).len() == a.1.len() && shown(b.0, b.1).len() == b.1.len());
    assert(shown(a.0, a.1)[i] == (a.1[i].page, a.0[a.1[i].patch as int], a.1[i].patch_page));
    assert(shown(b.0, b.1)[i] == (b.1[i].page, b.0[b.1[i].patch as int], b.1[i].patch_page));
}

proof fn as_many_shown(a: (Seq<Seq<u8>>, Seq<Entry>), b: (Seq<Seq<u8>>, Seq<Entry>))
    requires shown(a.0, a.1) == shown(b.0, b.1),
    ensures a.1.len() == b.1.len(),
{
    assert(shown(a.0, a.1).len() == a.1.len() && shown(b.0, b.1).len() == b.1.len());
}

proof fn nothing_used(entries: Seq<Entry>)
    ensures used(entries.take(0)) == 0,
{
    assert(entries.take(0).len() == 0);
}

/// How entry `n` changes the number of the patches that are named.
proof fn one_more_use(entries: Seq<Entry>, n: int)
    requires 0 <= n < entries.len(),
    ensures
        used(entries.take(n + 1)) == if entries[n].patch == used(entries.take(n)) {
            used(entries.take(n)) + 1
        } else {
            used(entries.take(n))
        },
{
    let next = entries.take(n + 1);
    assert(next.drop_last() =~= entries.take(n));
    assert(next.last() == entries[n]);
}

/// Entry `n` of a proper overlay names a patch that was named before, or the next one, and that patch is there.
proof fn in_turn(keys: Seq<Seq<u8>>, entries: Seq<Entry>, n: int)
    requires proper(keys, entries), 0 <= n < entries.len(),
    ensures
        distinct(keys),
        0 <= used(entries.take(n)),
        entries[n].patch <= used(entries.take(n)),
        entries[n].patch < keys.len(),
{
    hide(used);
    used_grows(entries, n);
    used_grows(entries, n + 1);
    one_more_use(entries, n);
}

/// Two patches with one key have one number, where the keys before are the same.
proof fn one_number(p: Seq<Seq<u8>>, q: Seq<Seq<u8>>, x: int, y: int, named: int)
    requires
        distinct(p), distinct(q), 0 <= x < p.len(), 0 <= y < q.len(), x <= named, y <= named, p[x] == q[y],
        forall|j: int| 0 <= j < named ==> #[trigger] p[j] == q[j],
    ensures x == y,
{
    if x < y {
        assert(p[x] == q[x]);
        assert(q[x] != q[y]);
    }
    if y < x {
        assert(p[y] == q[y]);
        assert(p[y] != p[x]);
    }
}

/// Two overlays that show the same, and name the same keys before entry `n`, are the same at it.
proof fn same_step(a: (Seq<Seq<u8>>, Seq<Entry>), b: (Seq<Seq<u8>>, Seq<Entry>), n: int)
    requires
        proper(a.0, a.1), proper(b.0, b.1), shown(a.0, a.1) == shown(b.0, b.1), 0 <= n < a.1.len(),
        used(a.1.take(n)) == used(b.1.take(n)),
        forall|j: int| 0 <= j < used(a.1.take(n)) ==> #[trigger] a.0[j] == b.0[j],
    ensures
        a.1.len() == b.1.len(),
        a.1[n] == b.1[n],
        used(a.1.take(n + 1)) == used(b.1.take(n + 1)),
        forall|j: int| 0 <= j < used(a.1.take(n + 1)) ==> #[trigger] a.0[j] == b.0[j],
{
    hide(used);
    hide(shown);
    hide(proper);
    hide(distinct);
    let named = used(a.1.take(n));
    let (x, y) = (a.1[n], b.1[n]);
    as_many_shown(a, b);
    same_shown(a, b, n);
    in_turn(a.0, a.1, n);
    in_turn(b.0, b.1, n);
    one_number(a.0, b.0, x.patch as int, y.patch as int, named);
    assert(x == y);
    one_more_use(a.1, n);
    one_more_use(b.1, n);
    assert forall|j: int| 0 <= j < used(a.1.take(n + 1)) implies #[trigger] a.0[j] == b.0[j] by {
        if j >= named { assert(j == x.patch); }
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
    hide(used);
    hide(shown);
    hide(proper);
    as_many_shown(a, b);
    if n == 0 {
        nothing_used(a.1);
        nothing_used(b.1);
    } else {
        same_so_far(a, b, n - 1);
        same_step(a, b, n - 1);
        assert forall|i: int| 0 <= i < n implies #[trigger] a.1[i] == b.1[i] by {
            if i == n - 1 { assert(a.1[n - 1] == b.1[n - 1]); }
        }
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
