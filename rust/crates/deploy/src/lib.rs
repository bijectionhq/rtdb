//! Deployment assembly between `rtdb-host` and the process roots (Pass O §2, §3.3).
//!
//! Only the roots depend on this crate, and only this crate names provider leaves.
//! It owns the one configuration document ([`config::Config`]), the sealed [`deployment::Deployment`] a process runs
//! on, the real providers each deployment opens ([`providers::providers`]), and the IAM policy of the cell's registers
//! bucket, rendered from the register-family grant classes ([`iam`]).
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod aws_credentials;
pub mod errors;
pub mod config;
pub mod deployment;
pub mod iam;
pub mod providers;
pub mod secret;
pub mod storage_rights;
