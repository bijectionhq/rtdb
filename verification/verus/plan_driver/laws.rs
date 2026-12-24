//! What a caller of the loop learns, for a plan that asks once.

use core::future::Future;

use crate::{contract::{Law, Next, Plan, leads}, driver::{MayStop, drive, truthful}};
use vstd::prelude::*;

verus! {

/// `answer` is a true answer to `request`.
uninterp spec fn holds(request: u64, answer: u64) -> bool;

/// Asks once and ends with the answer.
struct Once {
    asked: u64,
}

impl Law<u64, u64, u64> for Once {
    type Goal = u64;

    closed spec fn goal(&self) -> u64 { self.asked }

    closed spec fn awaits(&self, request: u64) -> bool { request == self.asked }

    closed spec fn answers(request: u64, answer: u64) -> bool { holds(request, answer) }

    closed spec fn meets(goal: u64, end: u64) -> bool { holds(goal, end) }

    closed spec fn left(&self) -> (nat, nat) { (0, 0) }
}

impl Plan<u64, u64, u64> for Once {
    fn step(self, answer: u64) -> Next<u64, Self, u64> { Next::Done(answer) }
}

/// The caller gets a true answer to its own question, or the fault of the port.
async fn a_true_answer_reaches_the_caller<X, T: Fn(u64) -> F, F: Future<Output = Result<u64, X>>>(
    asked: u64, port: T,
) -> (out: Result<u64, X>) where u64: MayStop<X>
    requires forall|request: u64| port.requires((request,)),
    ensures truthful::<u64, u64, u64, X, Once, T, F>(port) ==> (out matches Ok(end) ==> holds(asked, end)),
{
    let first = Next::Ask(asked, Once { asked });
    proof { assert(leads::<u64, u64, u64, Once>(first, asked)); }
    drive(first, port).await
}

}
