//! Decision functions for folding the database log and resolving temporal visibility.

#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

use rtdb_value::timestamp::Timestamp;

pub mod digest;
pub mod erasure;
pub mod publish;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod publish_step;
pub mod temporal;


#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod ancestry;
pub mod errors;
