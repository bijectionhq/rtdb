use crate::checkpoint::{Announcement, Image, Scan, last};
use crate::frame_index::{Admission, admit, retain, window};
use crate::readback::{covered_head, names_publication, representable, same_image, sequence};
use crate::replay_order::{admits_entry, following};
use crate::version_line::{alignment, earlier_cut, position, version};
use vstd::prelude::*;

verus! {

// Physical trim removes exactly the windows that start before the new
// floor. Every surviving range retains all its bytes, in the same order.
fn indexed_trim(bytes: &[u8], base: u64, floor: u64, first: u64, last: u64) {
    let before = window(bytes, base, first, last);
    if let Some((new_base, skip)) = retain(base, bytes.len(), floor) {
        let kept = &bytes[skip..];
        let after = window(kept, new_base, first, last);
        assert(after.is_some() == (before.is_some() && floor <= first));
        if let (Some(prior), Some(current)) = (before, after) {
            assert(prior@ =~= current@);
        }
    } else {
        assert(before.is_none() || first < floor);
    }
}

// Each 32-byte slot of the exact post-checkpoint tail is the digest
// compared on a takeover reread. No in-range position admits a new run.
fn indexed_tail(
    bytes: &[u8], base: u64, through: u64, target: u64, at: u64, digest: &[u8; 32],
) {
    if let Some(first) = following(through) {
        if let Some(tail) = window(bytes, base, first, target) {
            assert(through < target && tail@.len() == (target - through) * 32);
            if first <= at && at <= target {
                let decision = admit(bytes, base, at, digest);
                let ghost slot = at - first;
                assert(tail@.subrange(slot * 32, (slot + 1) * 32)
                    =~= bytes@.subrange((at - base) * 32, (at - base + 1) * 32));
                assert((decision == Admission::Duplicate)
                    == (tail@.subrange(slot * 32, (slot + 1) * 32) == digest@));
                assert(decision == Admission::Duplicate || decision == Admission::Conflict);
            }
        }
    } else {
        assert(target <= through);
    }
}

// Hold the database fixed. Even byte-identical images at different cuts
// must not substitute for each other. Use the actual physical name, wire
// bound, digest comparisons, publication check and replay successor.
fn physical_checkpoint_readback(
    written: u64, through: u64, publication: u64, offset: i64,
    predecessor: u64, target: u64, applied: u64, frontier: u64, recorded: i64, published: i64,
    object: &[u8; 32], observed: &[u8; 32], fold: &[u8; 32], expected: &[u8; 32], expected_fold: &[u8; 32],
) {
    let seq = sequence(written);
    let fits = representable(written);
    let own = names_publication(seq, written, object, object);
    assert(own == fits);
    if fits {
        let address = names_publication(seq, through, object, expected);
        let image = same_image(observed, fold, expected, expected_fold);
        let metadata = covered_head(applied, frontier, recorded, published);
        assert((address && image && metadata) == (
            written == through && object@ == expected@ && observed@ == expected@ && fold@ == expected_fold@
                && applied <= frontier && recorded == published
        ));
        let placed = earlier_cut(publication, through, frontier, offset);
        let admitted = crate::replay_order::admits_checkpoint(predecessor, through);
        if address && image && metadata && placed == Some(true) && admitted && through <= target {
            let inverse = position(frontier, offset);
            assert(inverse == Some(written));
            assert(predecessor <= written <= target && written < publication);
            if through < target {
                let next = following(written);
                assert(next matches Some(n) && n as int == through + 1 && n <= target);
            }
        }
    }
}

// A publication check is about the image's version at its own cut.
// In either direction the inverse recovers the original coordinate, including
// the extreme signed offset that cannot be negated in i64.
fn publication_coordinates(publication: u64, through: u64, frontier: u64, offset: i64) {
    let decision = earlier_cut(publication, through, frontier, offset);
    let mapped = version(through, offset);
    let inverted = position(frontier, offset);
    assert((mapped == Some(frontier)) == (inverted == Some(through)));
    assert((decision == Some(true)) == (through < publication && inverted == Some(through)));
    assert(decision.is_none() == (through < publication && mapped.is_none()));
    if let Some(v) = mapped {
        let original = position(v, offset);
        assert(original == Some(through));
        if offset >= 0 {
            let recovered = alignment(through, v);
            assert(recovered == Some(offset));
        }
    }
    if let Some(at) = inverted {
        let original = version(at, offset);
        assert(original == Some(frontier));
    }
    if let Some(d) = alignment(through, frontier) {
        let admitted = earlier_cut(publication, through, frontier, d);
        assert(admitted == Some(through < publication));
    }
}

fn admitted_step_is_one_successor(head: u64, position: u64, epoch: u64, entry_epoch: u64) {
    if let Some(next) = following(head) {
        if admits_entry(next, position, epoch, entry_epoch) {
            assert(position as int == head as int + 1);
            assert(epoch <= entry_epoch);
        }
    }
}

spec fn projected(row: (u64, u64, u64)) -> Result<Option<Announcement<u64>>, u8> {
    Ok(Some(Announcement { through: row.0, at: row.1, root: row.2 }))
}

// The intermediate gap hides the earlier basis. A later historical image
// shares the basis announcement's position, then a post-target image arrives.
fn independent_admission_basis(basis: u64, selected: u64, stale: u64, future: u64) {
    let rows = [(24u64, 25u64, basis), (23, 26, stale), (25, 28, selected), (28, 29, future)];
    let decode = |row: &(u64, u64, u64)| -> (out: Result<Option<Announcement<u64>>, u8>)
        ensures out == projected(*row),
    {
        Ok(Some(Announcement { through: row.0, at: row.1, root: row.2 }))
    };
    let ghost project = |row: (u64, u64, u64)| projected(row);
    let found = #[verus_spec(with Ghost(project))]
        crate::checkpoint::select(rows.as_slice(), 24, 27, decode);
    proof {
        reveal_with_fuel(last, 5);
        assert forall |i: int| 0 <= i < rows@.len() implies
            (#[trigger] projected(rows@[i])) is Ok by {}
    }
    assert(found == Ok(Scan::Later(
        Image { anchor: 25, before_publish: true, root: selected }, Some(basis),
    )));
}

}
