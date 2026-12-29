//! What an accepted directory makes of the whole stream.

use crate::directory::{Entry, ascends, holds, one_reading, read_directory, rows_at, share, stored, write_directory};
use vstd::prelude::*;

verus! {

/// The timestamps of the first `n` pages, in order.
#[verifier::opaque]
spec fn read(pages: Seq<(Entry, Vec<i64>)>, n: int) -> Seq<i64>
    decreases n,
{
    if n <= 0 { Seq::empty() } else { read(pages, n - 1) + pages[n - 1].1@ }
}

/// DOD-DIRECTORY-1: a stream whose directory is accepted has every row of its count, and if it says that it is ordered, its
/// timestamps ascend through all pages. The page starts with the first timestamp of its entry, which is what decoding it
/// from there gives.
fn an_accepted_stream_has_every_row_in_order(pages: &Vec<(Entry, Vec<i64>)>, count: usize, ordered: bool) -> (accepted: bool)
    requires
        pages@.len() * 128 < count + 128, count <= pages@.len() * 128,
        forall|i: int| 0 <= i < pages@.len() ==> (#[trigger] pages@[i]).1@.len() == share(count as int, i),
        forall|i: int| 0 <= i < pages@.len() ==> (#[trigger] pages@[i]).1@.len() > 0 ==> pages@[i].1@[0] == pages@[i].0.first,
    ensures
        accepted ==> read(pages@, pages@.len() as int).len() == count,
        accepted && ordered ==> ascends(read(pages@, pages@.len() as int)),
{
    assert(read(pages@, 0) == Seq::<i64>::empty()) by { reveal(read); }
    let mut before: Option<i64> = None;
    let mut next = 0;
    while next < pages.len()
        invariant
            next <= pages@.len(),
            pages@.len() * 128 < count + 128, count <= pages@.len() * 128,
            forall|i: int| 0 <= i < pages@.len() ==> (#[trigger] pages@[i]).1@.len() == share(count as int, i),
            forall|i: int| 0 <= i < pages@.len() ==> (#[trigger] pages@[i]).1@.len() > 0 ==> pages@[i].1@[0] == pages@[i].0.first,
            read(pages@, next as int).len() == if next < pages@.len() { next * 128 } else { count as int },
            before is None ==> next == 0,
            ordered ==> ascends(read(pages@, next as int)),
            ordered ==> forall|i: int| 0 <= i < read(pages@, next as int).len()
                ==> before is Some && #[trigger] read(pages@, next as int)[i] <= before->Some_0,
        decreases pages@.len() - next,
    {
        let entry = pages[next].0;
        let rows = rows_at(count, next);
        if !entry.stands(rows, entry.offset, ordered, before) { return false; }
        if !holds(pages[next].1.as_slice(), entry.max, ordered) { return false; }
        proof {
            reveal(read);
            let (old, page) = (read(pages@, next as int), pages@[next as int].1@);
            let all = read(pages@, next + 1);
            assert(all == old + page);
            assert(page[0] == entry.first);
            if ordered {
                assert forall|i: int, j: int| 0 <= i <= j < all.len() implies #[trigger] all[i] <= #[trigger] all[j] by {
                    if i < old.len() && old.len() <= j {
                        assert(all[i] == old[i] && all[j] == page[j - old.len()]);
                        assert(old[i] <= before->Some_0);
                        assert(page[0] <= page[j - old.len()]);
                    } else if old.len() <= i {
                        assert(all[i] == page[i - old.len()] && all[j] == page[j - old.len()]);
                    } else {
                        assert(all[i] == old[i] && all[j] == old[j]);
                    }
                }
                assert forall|i: int| 0 <= i < all.len() implies #[trigger] all[i] <= entry.max by {
                    if i < old.len() {
                        assert(all[i] == old[i] && old[i] <= before->Some_0);
                    } else {
                        assert(all[i] == page[i - old.len()]);
                    }
                }
            }
        }
        before = Some(entry.max);
        next += 1;
    }
    true
}

/// DOD-DIRECTORY-2: a directory reads back as it was written, and the codes behind it are left.
fn a_written_directory_reads_back(ordered: bool, entries: &Vec<Entry>, data: &[u8]) {
    let mut out: Vec<u8> = Vec::new();
    write_directory(&mut out, ordered, entries.as_slice(), data);
    assert(out@ =~= stored(ordered, entries@, data@));
    match read_directory(out.as_slice(), entries.len()) {
        Ok((again, read, rest)) => {
            proof { one_reading((ordered, entries@, data@), (again, read@, rest@)); }
            assert(again == ordered && read@ == entries@ && rest@ == data@);
        }
        Err(_) => { assert(false); }
    }
}

/// DOD-DIRECTORY-3: bytes that are read as a directory are what a writer writes for it.
fn a_directory_has_one_stored_form(input: &[u8], pages: usize) {
    if let Ok((ordered, entries, data)) = read_directory(input, pages) {
        let mut out: Vec<u8> = Vec::new();
        write_directory(&mut out, ordered, entries.as_slice(), data);
        assert(out@ =~= input@);
    }
}

}
