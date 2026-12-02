//! Decision functions for folding the database log.

#![forbid(unsafe_code)]
#![deny(clippy::disallowed_methods)]

#[allow(unexpected_cfgs)]
pub mod ack;
#[allow(unexpected_cfgs)]
mod admission_bounds;
#[allow(unexpected_cfgs)]
pub mod changes;
#[allow(unexpected_cfgs)]
pub mod codec;
#[allow(unexpected_cfgs)]
pub mod cover;
pub mod cursor;
#[allow(unexpected_cfgs)]
mod cursor_decision;
pub mod digest;
pub mod history;
pub mod install;
#[allow(unexpected_cfgs)]
pub mod intake;
#[allow(unexpected_cfgs)]
pub mod kafka;
#[allow(unexpected_cfgs)]
pub mod ready;
#[allow(unexpected_cfgs)]
pub mod select;
pub mod token;

#[cfg(test)]
mod differential;

pub use ack::may_acknowledge;
pub use changes::changes;
pub use cursor::{Cursor, Decision, decide};
pub use history::{Delivery, Folded, Kind, Machine, StepError, Stepped, kind, step};
pub use install::{VerifiedCut, capture, install, verify_cut, verify_image};
pub use ready::{Readiness, readiness};
