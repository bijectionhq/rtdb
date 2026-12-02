//! Decision functions for folding the database log.

#![forbid(unsafe_code)]

#[allow(unexpected_cfgs)]
pub mod ack;
#[allow(unexpected_cfgs)]
pub mod ready;

pub use ack::may_acknowledge;
pub use ready::{Readiness, readiness};
