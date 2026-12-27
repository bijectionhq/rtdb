//! Execution contract of passive in-process operations.
use std::{fmt, future::Future, pin::pin, task::{Context, Poll, Waker}};

/// No external wake can be awaited while the caller owns a database turn.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Suspended;

impl fmt::Display for Suspended {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str("embedded operation exceeded its cooperative yield budget")
    }
}

impl std::error::Error for Suspended {}

/// Run an RTDB memory read, interest registration or family scan on the
/// calling thread. These operations only suspend at cooperative yield sites.
/// The caller may already be inside a runtime. Never pass network, timer,
/// lock or other externally driven futures to this entry point.
///
/// A bounded retry also covers a Tokio yield whose wake is deferred until
/// the caller returns to its runtime. Exceeding it drops the future and
/// refuses delivery. Work and byte budgets still apply inside the engine.
pub fn run_inline<F: Future>(operation: F) -> Result<F::Output, Suspended> {
    let mut context = Context::from_waker(Waker::noop());
    let mut operation = pin!(tokio::task::coop::unconstrained(operation));
    for _ in 0..4096 {
        if let Poll::Ready(value) = operation.as_mut().poll(&mut context) {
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
