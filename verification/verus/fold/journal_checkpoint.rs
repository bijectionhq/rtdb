use crate::checkpoint::{Announcement, Image, Scan, last};
use crate::replay_order::{admits_entry, following};
use vstd::prelude::*;

verus! {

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
