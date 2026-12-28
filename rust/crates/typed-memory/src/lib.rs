//! In-process serving for typed databases.

#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

pub mod durable;
pub mod memory;
pub mod replication;

pub use memory::MaterializedSnapshot;

/// Drive a passive in-memory operation up to the embedded turn limit.
/// No operation that waits for an external event may run here.
pub fn complete_read<F: std::future::Future>(operation: F) -> Option<F::Output> {
    use std::{pin::pin, task::{Context, Poll, Waker}};
    let mut operation = pin!(operation);
    let mut context = Context::from_waker(Waker::noop());
    let mut remaining = 4096;
    while let Some(left) = memory::take_read_turn(remaining) {
        remaining = left;
        if let Poll::Ready(value) = operation.as_mut().poll(&mut context) { return Some(value); }
    }
    None
}
