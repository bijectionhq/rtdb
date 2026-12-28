#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod access;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod access_step;
pub mod actor;
pub mod authorization;
pub mod acl;
pub mod policy;
pub mod operator;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod operator_step;
pub mod principal;
pub mod rights;
pub mod session;
pub mod errors;
