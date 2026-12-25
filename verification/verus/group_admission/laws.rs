//! All rows of a key are held, or all of them are on disk.

use crate::group_admission::Admission;
use vstd::prelude::*;

verus! {

pub(crate) open spec fn refused(kept: Seq<bool>) -> bool { exists|at: int| 0 <= at < kept.len() && !#[trigger] kept[at] }

proof fn one_more(kept: Seq<bool>, next: bool)
    ensures refused(kept.push(next)) == (refused(kept) || !next),
{
    let more = kept.push(next);
    if refused(kept) {
        let at = choose|at: int| 0 <= at < kept.len() && !#[trigger] kept[at];
        assert(!more[at]);
    }
    if !next { assert(!more[kept.len() as int]); }
    if refused(more) {
        let at = choose|at: int| 0 <= at < more.len() && !#[trigger] more[at];
        if at < kept.len() { assert(!kept[at]); }
    }
}

proof fn one_more_key(held: Seq<u64>, key: u64)
    ensures forall|other: u64| #[trigger] held.push(key).contains(other) == (held.contains(other) || other == key),
{
    let more = held.push(key);
    assert forall|other: u64| #[trigger] more.contains(other) == (held.contains(other) || other == key) by {
        if held.contains(other) {
            let at = choose|at: int| 0 <= at < held.len() && held[at] == other;
            assert(more[at] == other);
        }
        if other == key { assert(more[held.len() as int] == other); }
        if more.contains(other) {
            let at = choose|at: int| 0 <= at < more.len() && more[at] == other;
            if at < held.len() { assert(held[at] == other); }
        }
    }
}

fn holds(held: &Vec<u64>, key: u64) -> (out: bool)
    ensures out == held@.contains(key),
{
    let mut at: usize = 0;
    while at < held.len()
        invariant at <= held@.len(), forall|before: int| 0 <= before < at ==> #[trigger] held@[before] != key,
        decreases held@.len() - at,
    {
        if held[at] == key {
            assert(held@[at as int] == key);
            return true;
        }
        at += 1;
    }
    false
}

/// GROUP-ADMISSION-1. Whether a row is held depends on its key alone, for each order of the rows, each size of the keys and
/// each room that is measured on the way. The key of the first row is held, and without a disk every key is.
pub(crate) fn every_key_has_one_place(keys: &Vec<u64>, bytes: &Vec<usize>, rooms: &Vec<usize>, has_disk: bool) -> (out: Vec<bool>)
    requires
        bytes@.len() == keys@.len(),
        rooms@.len() == keys@.len(),
    ensures
        out@.len() == keys@.len(),
        forall|one: int, other: int| 0 <= one < keys@.len() && 0 <= other < keys@.len() && keys@[one] == keys@[other]
            ==> #[trigger] out@[one] == #[trigger] out@[other],
        keys@.len() > 0 ==> out@[0],
        !has_disk ==> !refused(out@),
{
    let mut admission = if has_disk { Admission::Room(0) } else { Admission::Free };
    let mut held: Vec<u64> = Vec::new();
    let mut out: Vec<bool> = Vec::new();
    let mut row: usize = 0;
    while row < keys.len()
        invariant
            row <= keys@.len(),
            bytes@.len() == keys@.len(),
            rooms@.len() == keys@.len(),
            out@.len() == row,
            (admission is Closed) == refused(out@),
            !has_disk ==> admission is Free,
            forall|before: int| 0 <= before < row ==> #[trigger] out@[before] == held@.contains(keys@[before]),
            (held@.len() == 0) == (row == 0),
            row > 0 ==> out@[0],
        decreases keys@.len() - row,
    {
        admission = admission.measured(rooms[row]);
        let key = keys[row];
        let ghost (earlier, kept) = (held@, out@);
        let begins = !holds(&held, key);
        let (behind, keeps) = admission.takes(begins, held.len() == 0, bytes[row]);
        admission = behind;
        if begins && keeps {
            held.push(key);
            proof { one_more_key(earlier, key); }
        }
        proof {
            one_more(kept, keeps);
            // A key that is held now was refused in no earlier row, because nothing is refused before the admission closes.
            assert forall|before: int| 0 <= before < row implies #[trigger] kept[before] == held@.contains(keys@[before]) by {
                if !kept[before] { assert(refused(kept)); }
            }
            if row == 0 { assert(keeps); }
        }
        out.push(keeps);
        row += 1;
    }
    out
}

} // verus!
