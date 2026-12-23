// What the head rounds of one call let it say of its own seat (`rtdb_log::segment_log::SegmentLog::fresh_head`).
use crate::round_step::{judged, Round};
use vstd::prelude::*;

verus! {

/// The segment that round `i` named, or none.
pub open spec fn shows_another(rounds: Seq<(Option<u128>, bool)>, own: Seq<u128>, i: int) -> bool {
    rounds[i].0 is None || (rounds[i].0 != Some(own[i]) && !rounds[i].1)
}

/// A call reads the seat as fenced only from a round that shows another writer. Rounds that name only segments of the seat
/// never fence it, however many of them lag, and the call ends within its rounds.
pub fn only_another_writer_fences_the_seat(
    rounds: &[(Option<u128>, bool)], own: &[u128],
) -> (fenced: bool)
    requires
        0 < rounds@.len() <= u8::MAX,
        own@.len() == rounds@.len(),
    ensures
        fenced ==> exists|i: int| 0 <= i < rounds@.len() && #[trigger] shows_another(rounds@, own@, i),
{
    let mut next = 0usize;
    while next < rounds.len()
        invariant
            next <= rounds@.len() <= u8::MAX,
            own@.len() == rounds@.len(),
        decreases rounds@.len() - next,
    {
        let left = (rounds.len() - 1 - next) as u8;
        let (named, held) = rounds[next];
        match judged(named, own[next], held, left) {
            Round::Foreign => {
                assert(shows_another(rounds@, own@, next as int));
                return true;
            }
            Round::Own | Round::Open => return false,
            Round::Again => {}
        }
        next = next + 1;
    }
    false
}

}
