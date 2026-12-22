use vstd::prelude::*;

use crate::parked_step::{erase_step, resume_step, Erasures, EraseStep, ParkedHead, ResumeStep};

verus! {

/// Once a record did more than erase, no erase moves the verified prefix, and no resume follows it.
pub fn a_non_erase_ends_the_verified_prefix(
    parked: ParkedHead, held: Erasures, expected: ParkedHead, next: ParkedHead, epoch: u64, found: Option<u64>, successor: u64,
)
    requires held.non_erase is Some,
{
    if let EraseStep::Next(after) = erase_step(parked, held, expected, next, epoch, found) {
        assert(after.verified == held.verified);
        assert(after.non_erase is Some);
        let resumed = resume_step(next, after, next, true, epoch, epoch, successor);
        assert(resumed is NonErase);
    }
}

/// An erase retires the epoch that wrote it, so a resume seats a later one.
pub fn a_resume_seats_above_the_epoch_of_every_erase(
    parked: ParkedHead, held: Erasures, next: ParkedHead, epoch: u64, through: u64, suspended: u64, successor: u64,
) {
    if let EraseStep::Next(after) = erase_step(parked, held, parked, next, epoch, None) {
        if let ResumeStep::After(retired) = resume_step(next, after, next, true, through, suspended, successor) {
            assert(epoch <= retired < successor);
            assert(held.retired <= retired);
        }
    }
}

}
