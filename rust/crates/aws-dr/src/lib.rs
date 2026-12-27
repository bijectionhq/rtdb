//! What a deployment on AWS asks of the services that outlive the loss of a cell: the multi-Region KMS key of a storage
//! domain ([`key_bucket`]) and the DynamoDB table of the recovery witness ([`witness_registers`]).
//!
//! Each is one port of `rtdb-keys` or `rtdb-dr-recovery` over one SDK client that the process made. `rtdb-s3` holds the
//! objects, and neither crate names the other.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod acts;
pub mod errors;
pub mod key_bucket;
pub mod witness_registers;
