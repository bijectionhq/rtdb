// What a reader of a record learns of the arms that were submitted.
//
// Left open: `Answered::of` names the arm of the outcome, and the codec of the record gives back the operations and the tag
// that it was given. The first is a shell rule, and decoding compares its own encoding with the bytes.

use crate::branch::Branch;
use crate::kept_arm::*;
use vstd::prelude::*;

verus! {

/// Whoever asks a record for the applied arm gets the submitted operations of that arm, each of them and in their order.
/// Whoever asks for the other arm gets nothing.
pub(crate) fn a_record_gives_back_the_applied_arm<T>(primary: &[T], alternative: Option<&[T]>, taken: Branch, asked: Branch)
    requires submitted(primary, alternative, taken) is Some,
{
    let kept = arm_of(Answered::Applied(taken), primary, alternative);
    if let KeptArm::Whole(ops) = kept {
        let read = applied(Answered::Applied(taken), ops, asked);
        assert(asked == taken ==> read == submitted(primary, alternative, taken));
        assert(asked != taken ==> read is None);
    } else {
        assert(false);
    }
}

/// An arm that a bound had no room for is kept, and never reads as applied.
pub(crate) fn a_full_arm_never_reads_as_applied<T>(primary: &[T], alternative: Option<&[T]>, full: Branch, asked: Branch)
{
    if let KeptArm::Whole(ops) = arm_of(Answered::Full(full), primary, alternative) {
        let read = applied(Answered::Full(full), ops, asked);
        assert(read is None);
    }
}

}
