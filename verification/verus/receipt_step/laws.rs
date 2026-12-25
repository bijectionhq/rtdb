// Pass C3 `receipt_step`: laws of `LifecycleDesk::admit`'s pure receipt steps
// (`rust/crates/cell/src/lifecycle/receipt_step.rs`, a4f401bd49). `admit_receipt_step` decides after the
// confirming watermark re-read and `finish_receipt_step` after `finish_receipt`, as `shells/lifecycle-receipts.json`
// binds; `RTDB.Cell.ReceiptRace` interleaves them with the store steps (`admitStep`, `finishStep`).
use crate::production::{
    AttachClaim, AttachReceipt, ReceiptRoute, freed_receipt, keeps_every_receipt,
    ExistingReceipt, FinishReceiptStep, ForkReceipt, ReceiptAdmissionStep, UnseenOrder, admit_receipt_step, finish_receipt_step,
    no_fork_step, nothing_recorded, outsider_step, unseen_order_step,
};
use vstd::prelude::*;

verus! {

// A refusal that says so excludes every way in which an attempt under the key can have acted: an earlier attempt, which left
// a receipt before this one's; this attempt, whose refusal is not certain; one whose outcome was recorded meanwhile; one that
// went on under this receipt at the same time; and one that went to another pool.
pub fn an_unrecorded_order_never_acted(
    first: bool, for_certain: bool, unfinished: bool, alone: bool, only_here: bool,
    Ghost(earlier): Ghost<bool>, Ghost(this_one): Ghost<bool>, Ghost(recorded): Ghost<bool>,
    Ghost(beside): Ghost<bool>, Ghost(elsewhere): Ghost<bool>,
)
    requires earlier ==> !first, this_one ==> !for_certain, recorded ==> !unfinished, beside ==> !alone, elsewhere ==> !only_here,
{
    let out = nothing_recorded(first, for_certain, unfinished, alone, only_here);
    assert(out ==> !earlier && !this_one && !recorded && !beside && !elsewhere);
}

// A database that moved, or whose route nobody read, may have left a receipt of the order in another pool.
pub fn a_moved_database_leaves_receipts_behind() {
    let (moved, unread) = (keeps_every_receipt(ReceiptRoute::Moved), keeps_every_receipt(ReceiptRoute::Unread));
    assert(!moved && !unread);
}

// While the claim of another request stands, its receipt stays, and this attach does not go on.
pub fn a_standing_claim_keeps_its_receipt(held: AttachReceipt) {
    let freed = freed_receipt(held, AttachClaim::Another);
    assert(!freed.delete && !freed.goes_on);
}

// Admission: expiry, then skew, then the receipt the admission began on.

pub fn a_key_at_or_below_the_watermark_is_expired(
    issued_at: i64, now: i64, max_skew: i64, watermark: i64, existing: Option<&ExistingReceipt<u64>>,
)
    requires issued_at <= watermark,
{
    let step = admit_receipt_step(issued_at, now, max_skew, watermark, existing);
    assert(step is Expired);
}

pub fn a_key_past_the_skew_ceiling_is_refused(
    issued_at: i64, now: i64, max_skew: i64, watermark: i64, existing: Option<&ExistingReceipt<u64>>,
)
    requires watermark < issued_at, now + max_skew < issued_at,
{
    let step = admit_receipt_step(issued_at, now, max_skew, watermark, existing);
    assert(step is FutureSkew);
}

// Dispatch happens only above the watermark, within the skew ceiling, and on no receipt or an unfinished receipt
// of the same request.
pub fn dispatch_only_above_the_watermark_on_an_unfinished_receipt_of_the_request(
    issued_at: i64, now: i64, max_skew: i64, watermark: i64, existing: Option<&ExistingReceipt<u64>>,
) {
    let step = admit_receipt_step(issued_at, now, max_skew, watermark, existing);
    assert(step is Dispatch ==> watermark < issued_at && issued_at <= now + max_skew && match existing {
        None => true,
        Some(record) => record.fingerprint_matches && record.outcome is None,
    });
}

pub fn a_receipt_of_another_request_conflicts(issued_at: i64, now: i64, max_skew: i64, watermark: i64, outcome: Option<u64>)
    requires watermark < issued_at, issued_at <= now + max_skew,
{
    let record = ExistingReceipt { fingerprint_matches: false, outcome };
    let step = admit_receipt_step(issued_at, now, max_skew, watermark, Some(&record));
    assert(step is Conflict);
}

// A finished receipt of the request replays its recorded outcome and never dispatches again.
pub fn a_finished_receipt_replays_its_outcome_and_never_dispatches(
    issued_at: i64, now: i64, max_skew: i64, watermark: i64, recorded: u64,
)
    requires watermark < issued_at, issued_at <= now + max_skew,
{
    let record = ExistingReceipt { fingerprint_matches: true, outcome: Some(recorded) };
    let step = admit_receipt_step(issued_at, now, max_skew, watermark, Some(&record));
    assert(step is Replay);
    assert(match step { ReceiptAdmissionStep::Replay(replayed) => cloned(recorded, replayed), _ => false });
    assert(!(step is Dispatch));
}

// Finish: an applied CAS records its own outcome; a lost one never does, and answers the recorded winner.

pub fn an_applied_finish_records_its_own_outcome(dispatched: u64, recorded: Option<&ExistingReceipt<u64>>) {
    let step = finish_receipt_step(dispatched, true, recorded);
    assert(step == FinishReceiptStep::Recorded(dispatched));
}

pub fn a_lost_finish_never_records_its_own_outcome(dispatched: u64, recorded: Option<&ExistingReceipt<u64>>) {
    let step = finish_receipt_step(dispatched, false, recorded);
    assert(!(step is Recorded));
}

pub fn a_lost_finish_answers_the_recorded_winner(dispatched: u64, winner: u64) {
    let record = ExistingReceipt { fingerprint_matches: true, outcome: Some(winner) };
    let step = finish_receipt_step(dispatched, false, Some(&record));
    assert(step is ReplayWinner);
    assert(match step { FinishReceiptStep::ReplayWinner(answered) => cloned(winner, answered), _ => false });
}

pub fn a_lost_finish_on_a_receipt_of_another_request_conflicts(dispatched: u64, outcome: Option<u64>) {
    let record = ExistingReceipt { fingerprint_matches: false, outcome };
    let step = finish_receipt_step(dispatched, false, Some(&record));
    assert(step is Conflict);
}

pub fn a_lost_finish_without_a_recorded_outcome_is_unavailable(dispatched: u64, held: bool) {
    let record = ExistingReceipt::<u64> { fingerprint_matches: true, outcome: None };
    let recorded = if held { Some(&record) } else { None };
    let step = finish_receipt_step(dispatched, false, recorded);
    assert(step is Unavailable);
}

// `RTDB.Cell.HostedSuspension.never_means_that_nothing_was_done`. `acted`: an order under the key was admitted, which wrote
// its receipt. A receipt is deleted only once the watermark has passed its key.
pub fn never_admitted_means_that_no_receipt_was_deleted(held: bool, issued_at: i64, watermark: i64, acted: Ghost<bool>)
    requires acted@ ==> held || issued_at <= watermark,
{
    let step = outsider_step(held, issued_at, watermark);
    assert(step is NeverAdmitted ==> !acted@);
}

// `stands`: the key bore a fork, which its receipt tells once the order is finished. `under_way`: an attempt still runs under a
// key that admits its Attach, or inside its reservation.
pub fn a_free_fork_key_bore_nothing_that_can_stay(
    receipt: ForkReceipt, issued_at: i64, watermark: i64, now: i64, stands: Ghost<bool>, under_way: Ghost<bool>,
)
    requires
        stands@ ==> receipt is Forked,
        under_way@ ==> match receipt {
            ForkReceipt::Unfinished { expires_at } => watermark < issued_at || (expires_at matches Some(at) && now <= at),
            _ => false,
        },
{
    let free = no_fork_step(receipt, issued_at, watermark, now);
    assert(free ==> !stands@ && !under_way@);
}

// `acted`: an order under the key was admitted. Its receipt stands here, stood here and was deleted below the watermark, or lies
// in another pool. A finished receipt answers the replay before this step.
pub fn an_unseen_order_that_is_told_as_never_admitted_did_nothing(
    begun: bool, only_here: bool, issued_at: i64, watermark: i64, acted: Ghost<bool>,
)
    requires acted@ ==> begun || !only_here || issued_at <= watermark,
{
    let step = unseen_order_step(begun, only_here, issued_at, watermark);
    assert(step is NeverAdmitted ==> !acted@);
}

}
