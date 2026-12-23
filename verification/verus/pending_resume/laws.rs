// A Resume over the three versions of its head, whoever sends its writes.
use crate::pending_resume::{Left, left};
use vstd::prelude::*;

verus! {

/// A head as a Resume changes it.
struct Head {
    version: u64,
    writer_epoch: u64,
    hot: bool,
    completed: bool,
}

/// Callers find a pending Resume one after the other, and `landed` says whose write took effect. Whatever is lost, exactly
/// one seat and one completion land, the successor holds the selected epoch, and no caller finds a head that it leaves alone.
fn every_caller_goes_on_to_the_one_successor(selected_at: u64, old_epoch: u64, landed: &Vec<bool>)
    requires selected_at < u64::MAX - 1, old_epoch <= selected_at,
{
    let successor = selected_at + 1;
    let mut head = Head { version: selected_at, writer_epoch: old_epoch, hot: false, completed: false };
    let mut at = 0usize;
    let ghost mut seats: nat = 0;
    let ghost mut completions: nat = 0;
    while at < landed.len() && !head.completed
        invariant
            at <= landed.len(),
            selected_at < u64::MAX - 1,
            successor == selected_at + 1,
            old_epoch <= selected_at,
            head.version == selected_at + seats + completions,
            seats <= 1,
            completions == if head.completed { 1nat } else { 0nat },
            head.completed ==> seats == 1,
            seats == 1 ==> head.hot && head.writer_epoch == successor,
            seats == 0 ==> !head.hot && head.writer_epoch == old_epoch,
        decreases landed.len() - at,
    {
        let next = left(selected_at, successor, head.version, head.writer_epoch, head.hot);
        assert(!(next is Unsettled));
        if landed[at] {
            match next {
                Left::Seat => {
                    head.version = head.version + 1;
                    head.writer_epoch = head.version;
                    head.hot = true;
                    proof { seats = seats + 1; }
                }
                Left::Complete => {
                    head.version = head.version + 1;
                    head.completed = true;
                    proof { completions = completions + 1; }
                }
                Left::Unsettled => {}
            }
        }
        at = at + 1;
    }
    assert(head.completed ==> head.version == selected_at + 2 && head.writer_epoch == successor && seats == 1);
}

/// A head that another act moved is left alone, also one at the successor's version whose writer has another epoch.
fn a_foreign_head_is_left_alone(selected_at: u64, successor: u64, version: u64, writer_epoch: u64, hot: bool)
    requires version != selected_at, writer_epoch != successor,
{
    let next = left(selected_at, successor, version, writer_epoch, hot);
    assert(next is Unsettled);
}

}
