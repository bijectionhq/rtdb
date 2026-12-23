use crate::extent::{self, blank, closed, over, Evidence, Kept, LogState, Whole};
use vstd::prelude::*;

verus! {

/// A frame that the member's log ever held or will hold. `late` is that it is appended after the head was read. `gone` is that
/// its segment was dropped, its key is destroyed and no lease on the key is left.
struct Frame {
    position: u64,
    time: i64,
    late: bool,
    gone: bool,
}

/// A writer settles the erases of its family before it serves, so what it appends after the head was read carries none of their
/// units. Any earlier frame can, whatever its time.
spec fn covered(frame: Frame, erased: i64) -> bool {
    frame.time <= erased || !frame.late
}

spec fn all_gone(log: Seq<Frame>, erased: i64) -> bool {
    forall|i: int| 0 <= i < log.len() && covered(#[trigger] log[i], erased) ==> log[i].gone
}

/// A record that every key was destroyed is true of the log it was made for, once the leases are over.
spec fn emptied(log: Seq<Frame>, whole: Whole) -> bool {
    !whole.leased ==> forall|i: int| 0 <= i < log.len() ==> (#[trigger] log[i]).gone
}

/// What each kind of evidence says of the frames, by who wrote it. Each kind says it only of a log in the state named here.
spec fn said(log: Seq<Frame>, evidence: Evidence, erased_at: i64) -> bool {
    match evidence {
        Evidence::Disposed(whole) => emptied(log, whole),
        Evidence::Listed { log: state, whole } => over(state) ==> emptied(log, whole),
        Evidence::LossSettled { log: state, whole } => state is Lost ==> emptied(log, whole),
        Evidence::Unwritten { log: state, lower, erased, drops, rooted } => {
            &&& erased == erased_at
            &&& blank(state) && drops == 0 && !rooted ==> forall|i: int| 0 <= i < log.len() ==> (#[trigger] log[i]).late && lower <= log[i].time
        }
        Evidence::Dropped { through, standing } => {
            &&& forall|i: int| 0 <= i < log.len() && covered(#[trigger] log[i], erased_at) ==> log[i].position <= through
            &&& forall|i: int| 0 <= i < log.len() && (#[trigger] log[i]).position < standing ==> log[i].gone
        }
    }
}

/// The answer is yes only if every frame that the erase covers is gone.
fn a_yes_leaves_no_covered_frame(evidence: Evidence, Ghost(log): Ghost<Seq<Frame>>, Ghost(erased): Ghost<i64>) -> (out: Result<u64, Kept>)
    requires said(log, evidence, erased),
    ensures out is Ok ==> all_gone(log, erased),
{
    extent::destroyed(evidence)
}

/// A frame above the end that bounds the log is not covered: it is appended after the read, at `lower` or later.
fn a_closed_end_bounds_every_covered_frame(
    state: LogState, recorded: u64, lower: i64, erased: i64, Ghost(log): Ghost<Seq<Frame>>,
) -> (out: Option<u64>)
    requires
        closed(state) ==> forall|i: int| 0 <= i < log.len() && recorded < (#[trigger] log[i]).position
            ==> log[i].late && lower <= log[i].time,
    ensures match out {
        Some(end) => forall|i: int| 0 <= i < log.len() && covered(#[trigger] log[i], erased) ==> log[i].position <= end,
        None => true,
    },
{
    extent::closed_end(state, recorded, lower, erased)
}

/// A review of a disposed member ends once the leases of its keys are over.
fn a_settled_disposal_ends_the_wait(end: u64) -> (out: Result<u64, Kept>)
    ensures out == Ok::<u64, Kept>(end),
{
    extent::destroyed(Evidence::Disposed(Whole { end, leased: false }))
}

}
