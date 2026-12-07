//! Decision functions for folding the database log and resolving temporal visibility.

#![forbid(unsafe_code)]
#![deny(clippy::disallowed_methods)]

use rtdb_value::timestamp::Timestamp;

#[cfg(test)]
#[allow(unexpected_cfgs)]
mod ack;
#[allow(unexpected_cfgs)]
mod admission_bounds;
#[allow(unexpected_cfgs)]
pub mod codec;
#[cfg(test)]
#[allow(unexpected_cfgs)]
mod cover;
pub mod cursor;
#[allow(unexpected_cfgs)]
mod cursor_decision;
pub mod digest;
#[cfg(test)]
mod differential;
pub mod erase_mask;
pub mod history;
pub mod install;
#[allow(unexpected_cfgs)]
pub mod intake;
#[cfg(test)]
#[allow(unexpected_cfgs)]
mod kafka;
mod owned_changes;
#[path = "catalog/publish_step.rs"]
pub mod publish_step;
#[cfg(test)]
#[allow(unexpected_cfgs)]
mod ready;
#[cfg(test)]
#[allow(unexpected_cfgs)]
mod select;
pub mod temporal;
pub mod writer_fence;

pub use cursor::{Cursor, Decision, decide};
pub use history::{Delivery, Folded, Kind, Machine, StepError, Stepped, kind, step};
pub use install::{VerifiedCut, capture, install, verify_cut};
pub use owned_changes::{OwnedChange, OWNED_CHANGE_PAGE_GROUPS, change_feed_uncovered};

pub mod ancestry;
