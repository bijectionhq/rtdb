use crate::iid_block::{contains, holds, in_order, intersects, is_fenced, intervals_meet, meets, of_page, rows_of, selection_meets};
use crate::id::Iid;
use crate::lex;
use vstd::prelude::*;

verus! {

/// What the producer of a block owes: the block holds the id of every row of its page.
pub open spec fn covers(keys: Seq<[u8; 16]>, rows: Seq<[u8; 16]>) -> bool {
    forall|r: int| 0 <= r < rows.len() ==> holds(keys, #[trigger] rows[r]@)
}

/// LAW IID-BLOCK-1. A point read that skips a page skips no row of its entity.
fn a_point_skips_no_row(keys: &[[u8; 16]], rows: Ghost<Seq<[u8; 16]>>, key: &[u8; 16])
    requires crate::iid_block::ascending(keys@), covers(keys@, rows@),
{
    if !contains(keys, key) {
        assert(forall|r: int| 0 <= r < rows@.len() ==> #[trigger] rows@[r]@ != key@);
    }
}

/// LAW IID-BLOCK-6. A page written with its block is not skipped by a point read of any of its rows. A reader refuses a block
/// that is out of order.
fn a_written_block_hides_no_row(page: &[[u8; 16]], row: usize) -> (found: Option<bool>)
    requires row < page@.len(),
    ensures found is None || found == Some(true),
{
    let id_at = |row: usize| -> (id: Result<[u8; 16], ()>)
        requires row < page@.len(),
        ensures id == Ok::<[u8; 16], ()>(page@[row as int]),
    { Ok(page[row]) };
    let written = #[verus_spec(with Ghost(page@))] of_page(page.len(), id_at);
    match written {
        Ok(keys) => {
            assert(covers(keys@, page@));
            assert(holds(keys@, page@[row as int]@));
            if in_order(keys.as_slice()) { Some(contains(keys.as_slice(), &page[row])) } else { None }
        }
        Err(_) => None,
    }
}

/// LAW IID-BLOCK-2. A read of an id range that skips a page skips no row of the range.
fn a_range_skips_no_row(keys: &[[u8; 16]], rows: Ghost<Seq<[u8; 16]>>, lower: &[u8; 16], upper: &[u8; 16])
    requires crate::iid_block::ascending(keys@), covers(keys@, rows@),
{
    if !meets(keys, lower, upper) {
        proof {
            assert forall|r: int| 0 <= r < rows@.len()
                implies lex::before(#[trigger] rows@[r]@, lower@) || lex::before(upper@, rows@[r]@) by {
                assert(holds(keys@, rows@[r]@));
            }
        }
    }
}

/// LAW IID-BLOCK-3. A read of selected ids that skips a page skips no row of a selected entity.
fn a_selection_skips_no_row(keys: &[[u8; 16]], rows: Ghost<Seq<[u8; 16]>>, probes: &[Iid])
    requires crate::iid_block::ascending(keys@), crate::iid_block::selected(probes@), covers(keys@, rows@),
{
    if !intersects(keys, probes) {
        proof {
            assert forall|r: int, j: int| 0 <= r < rows@.len() && 0 <= j < probes@.len()
                implies #[trigger] rows@[r]@ != #[trigger] probes@[j].0@ by {
                assert(holds(keys@, rows@[r]@));
            }
        }
    }
}

/// What the bounds of a file, a branch or a page owe: the id of every row lies between them.
pub open spec fn bounded(rows: Seq<[u8; 16]>, first: Seq<u8>, last: Seq<u8>) -> bool {
    forall|r: int| 0 <= r < rows.len() ==> !lex::before(#[trigger] rows[r]@, first) && !lex::before(last, rows[r]@)
}

/// LAW IID-BLOCK-4. A read of selected ids that skips a file by its bounds skips no row of a selected entity.
fn a_selection_skips_no_file(rows: Ghost<Seq<[u8; 16]>>, probes: &[Iid], first: &Iid, last: &Iid)
    requires crate::iid_block::selected(probes@), bounded(rows@, first.0@, last.0@),
{
    if !selection_meets(probes, first, last) {
        proof {
            assert forall|r: int, j: int| 0 <= r < rows@.len() && 0 <= j < probes@.len()
                implies #[trigger] rows@[r]@ != (#[trigger] probes@[j]).0@ by {
                assert(lex::before(probes@[j].0@, first.0@) || lex::before(last.0@, probes@[j].0@));
            }
        }
    }
}

/// LAW IID-BLOCK-8. A read of selected ids that skips a range of history by the fences in its directory entry skips no row of
/// a selected entity. A range whose rows are not between its fences is refused where it is read.
fn a_selection_skips_no_fenced_range(keys: &[[u8; 16]], rows: usize, probes: &[Iid], first: &Iid, last: &Iid)
    requires crate::iid_block::selected(probes@),
{
    if !is_fenced(keys, rows, &first.0, &last.0) { return; }
    proof {
        assert forall|r: int| 0 <= r < keys@.len()
            implies !lex::before(#[trigger] keys@[r]@, first.0@) && !lex::before(last.0@, keys@[r]@) by {
            assert(!lex::before(keys@[r]@, keys@[0]@));
            assert(!lex::before(keys@[rows - 1]@, keys@[r]@));
        }
    }
    a_selection_skips_no_file(Ghost(keys@), probes, first, last);
}

/// LAW IID-BLOCK-5. A read of id intervals that skips a file by its bounds skips no row of an interval.
fn intervals_skip_no_file(rows: Ghost<Seq<[u8; 16]>>, spans: &[(Iid, Iid)], first: &Iid, last: &Iid)
    requires crate::iid_block::disjoint(spans@), bounded(rows@, first.0@, last.0@),
{
    if !intervals_meet(spans, first, last) {
        proof {
            assert forall|r: int, j: int| 0 <= r < rows@.len() && 0 <= j < spans@.len()
                implies lex::before(#[trigger] rows@[r]@, (#[trigger] spans@[j]).0.0@)
                    || lex::before(spans@[j].1.0@, rows@[r]@) by {
                let row = rows@[r]@;
                if !lex::before(row, spans@[j].0.0@) && !lex::before(spans@[j].1.0@, row) {
                    lex::chained(first.0@, row, spans@[j].1.0@);
                    lex::chained(spans@[j].0.0@, row, last.0@);
                    assert(false);
                }
            }
        }
    }
}

/// LAW IID-BLOCK-7. A batch read that looks for each wanted id behind the rows of the one before it finds every row of
/// every wanted id.
fn a_batch_read_finds_every_row(keys: &[[u8; 16]], probes: &[Iid])
    requires
        crate::iid_block::ascending(keys@),
        forall|i: int, j: int| 0 <= i < j < probes@.len() ==> lex::before((#[trigger] probes@[i]).0@, (#[trigger] probes@[j]).0@),
{
    let mut cursor = 0usize;
    let mut j = 0usize;
    while j < probes.len()
        invariant
            crate::iid_block::ascending(keys@), cursor <= keys@.len(),
            forall|i: int, k: int| 0 <= i < k < probes@.len() ==> lex::before((#[trigger] probes@[i]).0@, (#[trigger] probes@[k]).0@),
            forall|r: int, k: int| 0 <= r < cursor && j <= k < probes@.len() ==> lex::before(#[trigger] keys@[r]@, (#[trigger] probes@[k]).0@),
        decreases probes@.len() - j,
    {
        let (start, end) = rows_of(keys, cursor, &probes[j].0);
        proof {
            let wanted = probes@[j as int].0@;
            assert forall|r: int| 0 <= r < keys@.len() && #[trigger] keys@[r]@ == wanted implies start <= r < end by {
                lex::order(wanted, wanted);
                if r < cursor { assert(lex::before(keys@[r]@, probes@[j as int].0@)); }
            }
            assert forall|r: int, k: int| 0 <= r < end && j + 1 <= k < probes@.len()
                implies lex::before(#[trigger] keys@[r]@, (#[trigger] probes@[k]).0@) by {
                if start <= r {
                    assert(keys@[r]@ == wanted);
                } else if cursor <= r {
                    lex::transitive(keys@[r]@, wanted, probes@[k].0@);
                }
            }
        }
        cursor = end;
        j += 1;
    }
}

}
