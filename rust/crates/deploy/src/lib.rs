//! Deployment assembly between `rtdb-host` and the process roots (Pass O §2, §3.3).
//!
//! Only the roots depend on this crate, and only this crate names provider leaves.
//! It owns the one configuration document ([`config::ResolvedConfig`]), the sealed [`deployment::Deployment`] a process runs
//! on, the real providers each deployment opens ([`providers::providers`]), and what an operator does to a cell ([`operator`]).
//! The IAM policies of a cell are values of `rtdb-iam`, which needs no provider.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

mod aws_dr;
pub mod errors;
pub mod config;
pub mod deployment;
pub mod operator;
pub mod providers;
pub mod secret;
