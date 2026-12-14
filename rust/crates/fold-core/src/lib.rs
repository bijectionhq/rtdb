//! Decision functions for folding the database log and resolving temporal visibility.

#![forbid(unsafe_code)]
#![deny(clippy::disallowed_methods)]

use rtdb_value::timestamp::Timestamp;

pub mod digest;
pub mod erasure;
#[allow(unexpected_cfgs)]
pub mod intake;
pub mod publish;
mod publish_step;
pub mod temporal;


pub mod ancestry;
pub mod errors;
