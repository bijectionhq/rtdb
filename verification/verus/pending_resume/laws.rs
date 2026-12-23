// A Resume over the three versions of its head, whoever sends its writes.
use crate::pending_resume::{Left, Withdrawal, left, withdrawal};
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

/// **No Resume leaves a database that no act can end.** Its writer may never open. Before the seat every caller finds the
/// selection itself, which can be taken back, and after the seat what is left is the completion, which opens no writer.
fn a_resume_whose_writer_never_opens_still_ends(selected_at: u64, old_epoch: u64, seated: bool)
    requires selected_at < u64::MAX - 1, old_epoch <= selected_at,
{
    let successor = selected_at + 1;
    let next = if seated {
        left(selected_at, successor, successor, successor, true)
    } else {
        left(selected_at, successor, selected_at, old_epoch, false)
    };
    assert(seated ==> next is Complete);
    assert(!seated ==> next is Seat);
}

/// Taking the selection back writes the head once and seats nobody, so a caller that still holds the selection seats and
/// completes nothing over it.
fn a_withdrawn_resume_is_never_continued(selected_at: u64, old_epoch: u64)
    requires selected_at < u64::MAX - 1, old_epoch <= selected_at,
{
    let next = left(selected_at, selected_at + 1, selected_at + 1, old_epoch, false);
    assert(next is Unsettled);
}

/// **A Resume that a Suspend withdrew lifts nothing when it comes again.** A Resume lifts only the suspension whose epoch and
/// key it names, and the one that the Suspend leaves has another name. A copy of the Suspend before the Resume leaves the
/// Resume alone, so nobody is told by it that the database stays suspended.
fn a_withdrawn_resume_does_not_name_the_later_suspension(
    held_epoch: u64, held_key: u64, epoch: u64, key: u64, same_party: bool, head_epoch: u64,
)
    requires held_epoch <= head_epoch,
{
    let same_key = key == held_key;
    let repeats = same_party && same_key && epoch == held_epoch;
    let left_by = withdrawal(repeats, false, same_key, epoch, held_epoch, head_epoch);
    assert(!(left_by is GivenBack));
    assert(left_by is TakenOver ==> !(epoch == held_epoch && key == held_key));
    assert(epoch == held_epoch && key != held_key ==> left_by is TakenOver);
}

/// A head that another act moved is left alone, also one at the successor's version whose writer has another epoch.
fn a_foreign_head_is_left_alone(selected_at: u64, successor: u64, version: u64, writer_epoch: u64, hot: bool)
    requires version != selected_at, writer_epoch != successor,
{
    let next = left(selected_at, successor, version, writer_epoch, hot);
    assert(next is Unsettled);
}

}
