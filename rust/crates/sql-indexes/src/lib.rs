#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]
#![recursion_limit = "256"]

//! SQL access claims and readers over captured signed bitemporal index sections.

mod common;
mod errors;

pub mod ordered;
pub mod search;
#[cfg(feature = "eval")]
pub mod spatial;
#[cfg(feature = "eval")]
pub mod vector;
