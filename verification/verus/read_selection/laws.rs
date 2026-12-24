use crate::bound::ReadConsistency;
use crate::coord::Cut;
use crate::erase_line::EraseLine;
use crate::head_source::Source;
use crate::placement::AttachmentGeneration;
use crate::read_selector::{ReadPoint, ReadSelector};
use vstd::prelude::*;

verus! {

// LAW: a head at the basis that a selector requires covers both the floor of the reader and the cut that it names.
pub fn a_required_basis_covers_the_floor_and_the_cut(selector: ReadSelector, floor: Cut) {
    let selector = selector.with_floor(Some(floor));
    let required = selector.required_basis();
    let exact = selector.exact_basis();
    assert(required is Some);
    assert(floor.version.0 <= required->0.version.0);
    assert(exact matches Some(exact) ==> exact.version.0 <= required->0.version.0);
}

// LAW: a handle that reads its own seat follows no other.
pub fn a_seat_follows_nobody(source: &Source) {
    let seat = source.is_seat();
    let follows = source.follows();
    let followed = source.followed();
    assert(!(seat && follows));
    assert(follows == (followed is Some));
}

// LAW: a placement continues itself, and none of another tenure or of another database.
pub fn a_new_tenure_continues_no_other(earlier: AttachmentGeneration, now: AttachmentGeneration) {
    let itself = now.continues(&now);
    let goes_on = now.continues(&earlier);
    assert(itself);
    assert(goes_on ==> (now.writer_epoch == earlier.writer_epoch && now.database == earlier.database));
}

// LAW: a read that names a writer epoch or no cut goes to the writer, and a replica answers any other once it has applied
// the cut that the read names.
pub fn a_read_of_the_writer_goes_to_no_replica(writer_epoch: Option<u64>, at: Option<u64>, min_cut: Option<u64>) {
    let consistency = ReadConsistency::of(writer_epoch, at, min_cut);
    assert(writer_epoch is Some ==> consistency is Linearizable);
    if let ReadConsistency::Bounded(read) = consistency {
        let through = read.applied_through();
        assert(min_cut == Some(through) || (min_cut is None && at == Some(through)));
    }
}

// LAW: once a history records for itself, it does so at every later position.
pub fn a_history_goes_on_by_itself(at: u64, later: u64, forked_at: Option<u64>)
    requires at <= later,
{
    let line = EraseLine::of_position(at, forked_at);
    let then = EraseLine::of_position(later, forked_at);
    assert(line is Own ==> then is Own);
}

}
