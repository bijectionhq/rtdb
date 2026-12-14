//! Decision functions for folding the database log and resolving temporal visibility.

#![forbid(unsafe_code)]
#![deny(clippy::disallowed_methods)]

use rtdb_value::timestamp::Timestamp;

pub mod digest;
pub mod erasure;
#[allow(unexpected_cfgs)]
pub mod intake;
mod owned_changes;
pub mod publish;
mod publish_step;
pub mod temporal;

pub use owned_changes::{OwnedChange, OWNED_CHANGE_PAGE_GROUPS, change_feed_uncovered};

pub mod ancestry;
pub mod errors;
