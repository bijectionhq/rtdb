//! A stream that was cut off ends in an error for whoever reads it next.

use super::step::{AnswerPart, AnswerRead, Given, RequestPart, answer_end_hint, answer_opens, answer_step, request_step};
use vstd::prelude::*;

verus! {

pub open spec fn tells_status(part: AnswerPart) -> bool {
    part == (AnswerPart::Trailers { status: true })
}

/// WHOLE-1: an answer that ends in order carried its status, in its head or in a part that came before its end. It holds
/// for every sequence of parts, so for a task that panicked, a permit that was lost, a handler that was cancelled and a
/// process that stops.
fn an_answer_that_ends_in_order_told_its_status(status_in_head: bool, parts: Vec<AnswerPart>)
{
    let mut read = answer_opens(status_in_head);
    let mut at = 0;
    while at < parts.len()
        invariant
            at <= parts.len(),
            !(read is Over),
            read is Told ==> status_in_head || exists|told: int| 0 <= told < at && #[trigger] tells_status(parts@[told]),
        decreases parts.len() - at,
    {
        let hint = answer_end_hint(read);
        assert(hint != Some(true));
        if let None = hint {
            assert(status_in_head || exists|told: int| 0 <= told < at && #[trigger] tells_status(parts@[told]));
        }
        let part = parts[at];
        let (next, given) = answer_step(read, part);
        if let Given::End = given {
            assert(status_in_head || exists|told: int| 0 <= told < at && #[trigger] tells_status(parts@[told]));
            return;
        }
        if let AnswerRead::Over = next {
            return;
        }
        proof {
            if next is Told && !(read is Told) {
                assert(tells_status(parts@[at as int]));
            }
        }
        read = next;
        at += 1;
    }
}

/// WHOLE-2: an answer whose status came is given to its end, whatever else came with it.
fn a_whole_answer_ends_in_order() {
    let (read, given) = answer_step(AnswerRead::Open, AnswerPart::Trailers { status: true });
    assert(given is Part);
    let (_, given) = answer_step(read, AnswerPart::Ended);
    assert(given is End);
}

/// WHOLE-3: an error of the answer is handed on, and the reader is told once.
fn a_failed_answer_is_told_once(read: AnswerRead, after: AnswerPart)
    requires !(read is Over),
{
    let (over, given) = answer_step(read, AnswerPart::Failed);
    assert(given is Part);
    let (_, given) = answer_step(over, after);
    assert(given is End);
}

/// WHOLE-4: a request ends in order only where its client said so.
fn a_request_ends_where_its_client_said(part: RequestPart)
    requires part != (RequestPart::Ended { said: true }),
{
    let given = request_step(part);
    assert(!(given is End));
}

/// WHOLE-5: a request that its client cancelled is refused by name, because tonic takes the cancellation for its end.
fn a_cancelled_request_is_cut() {
    let given = request_step(RequestPart::Cancelled);
    assert(given is Cut);
}

} // verus!
