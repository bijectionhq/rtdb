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
pub mod admin;
pub mod authorization;
pub mod capability;
pub mod copy_publication;
pub mod operator;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod operator_step;
pub mod principal;
pub mod receipt_namespace;
pub mod release;
pub mod rights;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod root_watch;
pub mod rotation;
pub mod trust_roots;
pub mod errors;
