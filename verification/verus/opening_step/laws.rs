// What a writer that opens still has to read (`rtdb_writer` `open_writer`).
use crate::opening_step::{Reached, clean_wake, work};
use vstd::prelude::*;

verus! {

/// An opening that replays nothing stands at the end of the log it won, on a segment that starts at its root. Ledgers read
/// with the root serve only where no record lies above it.
fn a_writer_opens_at_the_end_of_its_log(
    empty_tail: bool, continues_segment: bool, recorded: u64, opened: u64, through: u64, preloaded: bool, founder: bool,
) {
    let clean = clean_wake(empty_tail, opened, recorded, continues_segment);
    let work = work(Reached { clean, opened, through, preloaded, founder });
    assert(!work.replay ==> opened == through && opened == recorded && empty_tail && !continues_segment);
    assert(work.masks_stand ==> opened == through && founder);
    assert(work.archive ==> work.replay);
}

}
