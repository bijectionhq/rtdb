//! Evidence and requests shared by the persisted fold and its callers.

#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod domain_reclaim;
pub mod durable_roots;
pub mod errors;
pub mod head;
pub mod obligations;
pub mod restorable_floor;
pub mod scoped_hold;
