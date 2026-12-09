//! Decision functions for folding the database log and resolving temporal visibility.

#![forbid(unsafe_code)]
#![deny(clippy::disallowed_methods)]

use rtdb_value::timestamp::Timestamp;

#[cfg(test)]
#[allow(unexpected_cfgs)]
mod ack;
#[cfg(test)]
#[allow(unexpected_cfgs)]
mod cover;
pub mod digest;
pub mod erasure;
pub mod index;
#[allow(unexpected_cfgs)]
pub mod intake;
#[cfg(test)]
#[allow(unexpected_cfgs)]
mod kafka;
mod owned_changes;
pub mod publish_step;
#[cfg(test)]
#[allow(unexpected_cfgs)]
mod ready;
#[cfg(test)]
#[allow(unexpected_cfgs)]
mod select;
pub mod temporal;

pub use owned_changes::{OwnedChange, OWNED_CHANGE_PAGE_GROUPS, change_feed_uncovered};

pub mod ancestry;
pub mod errors;
