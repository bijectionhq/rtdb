// What the requests of a writer handle rely on (`rtdb_writer::pipeline::writer`, `ports`).
use crate::asked::{boxed, decided, handed, step, told, Asked, Deciding, Loss};
use vstd::prelude::*;

verus! {

/// A submission made of a reply carries that reply.
pub fn a_submission_carries_its_own_reply(reply: u64) {
    let ask = |reply: u64| -> (out: (u8, u64)) ensures out == (7u8, reply) { (7, reply) };
    let out = handed(reply, ask);
    assert(out == (7u8, reply));
}

/// So does one that waits in the queue, and its caller may ask again.
pub fn a_queued_step_carries_its_own_reply(reply: u64) {
    let ask = |reply: u64| -> (out: (u8, u64)) ensures out == (7u8, reply) { (7, reply) };
    let (out, asked) = step(reply, ask).split();
    assert(out == (7u8, reply) && asked == Asked::Step);
}

/// So does the control inside a submission: the caller that waits on `reply` is the one that is answered.
pub fn a_boxed_control_carries_its_own_reply(reply: u64) {
    let control = |reply: u64| -> (out: (u8, u64)) ensures out == (7u8, reply) { (7, reply) };
    let carry = |made: Box<(u8, u64)>| -> (out: (bool, u8, u64)) ensures out == (true, made.0, made.1) { (true, made.0, made.1) };
    let (out, asked) = boxed(reply, control, carry).split();
    assert(out == (true, 7u8, reply) && asked == Asked::Step);
}

/// The writer answers the caller that waits, also through the reply of a publication.
pub fn a_deciding_reply_is_the_callers(reply: Deciding<u64>) -> (out: u64)
    ensures out == reply.held(),
{
    reply.into_reply()
}

/// A caller whose publication got no answer is never told that it was refused, and the queue held that caller's reply.
pub fn an_unanswered_publication_is_unknown(reply: u64) {
    let ended = || -> (out: u8) ensures out == 0 { 0 };
    let closed = || -> (out: u8) ensures out == 1 { 1 };
    let unknown = || -> (out: u8) ensures out == 2 { 2 };
    let decide = |own: Deciding<u64>| -> (out: Deciding<u64>) ensures out == own { own };
    let carry = |made: Box<Deciding<u64>>| -> (out: Box<Deciding<u64>>) ensures out == made { made };
    let (submission, asked) = decided(reply, decide, carry).split();
    assert((*submission).held() == reply);
    let out = told(Loss::Unanswered(asked), ended, closed, unknown);
    assert(out == 2);
}

/// A request that the queue never took is never told to look for its outcome.
pub fn an_unsent_request_is_refused(gone: bool) {
    let ended = || -> (out: u8) ensures out == 0 { 0 };
    let closed = || -> (out: u8) ensures out == 1 { 1 };
    let unknown = || -> (out: u8) ensures out == 2 { 2 };
    let out = told(Loss::Unsent { ended: gone }, ended, closed, unknown);
    assert(out != 2);
}

}
