//! Execution contract of passive in-process operations.
use std::{fmt, future::Future};

/// No external wake can be awaited while the caller owns a database turn.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Suspended;

impl fmt::Display for Suspended {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str("embedded operation exceeded its cooperative yield budget")
    }
}

impl std::error::Error for Suspended {}

/// Run an RTDB memory read or interest registration on the
/// calling thread. These operations only suspend at cooperative yield sites.
/// The caller may already be inside a runtime. Never pass network, timer,
/// lock or other externally driven futures to this entry point.
///
/// A bounded retry also covers a Tokio yield whose wake is deferred until
/// the caller returns to its runtime. Exceeding it drops the future and
/// refuses delivery. Work and byte budgets still apply inside the engine.
#[inline(always)]
pub fn run_inline<F: Future>(operation: F) -> Result<F::Output, Suspended> {
    use std::task::{Context, Poll, Waker};
    let mut operation = std::pin::pin!(operation);
    let mut cx = Context::from_waker(Waker::noop());
    for _ in 0..4096 {
        let poll = tokio::task::coop::unconstrained(std::future::poll_fn(|cx| {
            Poll::Ready(operation.as_mut().poll(cx))
        }));
        let mut poll = std::pin::pin!(poll);
        if let Poll::Ready(Poll::Ready(value)) = poll.as_mut().poll(&mut cx) {
            return Ok(value);
        }
    }
    Err(Suspended)
}

#[cfg(test)]
#[test]
fn yields_are_local_and_an_external_wait_cannot_hold_the_turn() {
    let read = || async { tokio::task::yield_now().await; 7 };
    assert_eq!(run_inline(read()), Ok(7));
    let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
    runtime.block_on(async { assert_eq!(run_inline(read()), Ok(7)); });
    assert_eq!(run_inline(std::future::pending::<()>()), Err(Suspended));
}

#[cfg(test)]
#[test]
fn inline_accepts_the_last_poll_and_drops_an_unfinished_operation() {
    use std::{cell::Cell, future::poll_fn, rc::Rc, task::Poll};

    for (ready, expected) in [(1, Ok(1)), (4096, Ok(4096)), (4097, Err(Suspended))] {
        let polls = Rc::new(Cell::new(0));
        let count = polls.clone();
        let operation = poll_fn(move |_| {
            count.set(count.get() + 1);
            if count.get() == ready { Poll::Ready(count.get()) } else { Poll::Pending }
        });
        assert_eq!(run_inline(operation), expected);
        assert_eq!(Rc::try_unwrap(polls).unwrap().get(), ready.min(4096));
    }
}
