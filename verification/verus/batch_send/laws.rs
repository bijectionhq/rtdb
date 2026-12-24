//! What a call says of a batch, against the groups that the seat took.

use crate::send_step::*;
use vstd::prelude::*;

verus! {

pub enum Call {
    /// It claimed nothing.
    Unclaimed,
    Refused,
    /// The groups from this one on wait.
    Waits(usize),
    /// The seat refused this group, with the earlier ones in flight.
    Partly(usize),
    Sent,
}

/// A call gives the batch back to its caller only if the seat took no group of it. `answers` has `None` for each group
/// that the seat took, in the order of the groups.
pub fn a_batch_given_back_has_no_group_in_flight(answers: &[Option<Untaken>]) -> (call: Call)
    ensures
        call is Unclaimed || call is Refused ==> answers@.len() > 0 && answers@[0] is Some,
        call matches Call::Partly(at) ==> 0 < at < answers@.len() && answers@[0] is None,
        call matches Call::Waits(at) ==> at < answers@.len() && answers@[at as int] is Some
            && forall|i: int| 0 <= i < at ==> #[trigger] answers@[i] is None,
        call is Sent ==> forall|i: int| 0 <= i < answers@.len() ==> #[trigger] answers@[i] is None,
{
    let mut at = 0usize;
    while at < answers.len()
        invariant
            at <= answers@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] answers@[i] is None,
        decreases answers@.len() - at,
    {
        if let Some(why) = answers[at] {
            return match opening(why, at > 0) {
                Opening::Unclaimed => Call::Unclaimed,
                Opening::Refused => Call::Refused,
                Opening::Defer => Call::Waits(at),
                Opening::Partly => Call::Partly(at),
            };
        }
        at = at + 1;
    }
    Call::Sent
}

/// A full seat never ends a batch. A waiting group settles what is in flight, or waits for room.
fn a_full_seat_ends_no_batch(in_flight: bool) -> (ends: bool)
    ensures !ends,
{
    match refill(Untaken::Busy, in_flight) {
        Refill::Stop => true,
        Refill::Settle | Refill::Wait => false,
    }
}

}
