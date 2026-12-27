//! What a rewrite of a published file shares, whether a merge or an erase asks for it: the patch of its pages,
//! the search for closed units, and the findings about a file whose own evidence is wrong.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod errors;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod findings;
mod held_units;
pub mod page_values;
pub mod unit_search;

pub use held_units::HeldUnits;
