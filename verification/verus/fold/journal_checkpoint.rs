use crate::checkpoint::{Announcement, Image, Scan, last};
use crate::replay_order::{admits_entry, following};
use crate::version_line::{alignment, earlier_cut, position, version};
use vstd::prelude::*;

verus! {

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
