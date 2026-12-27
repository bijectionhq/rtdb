//! The recovery of a Cell whose region is lost: the witnessed head of each fork family, the shipping of certified images
//! to the partner region, the settlement of their keys and the succession of the lost writer.
//!
//! The certificates and cuts themselves are the passive data of `rtdb-recovery-proof`, which any client verifies without
//! this crate. Everything here opens a key, reads a store or asks a witness.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_methods))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod family_head;
#[cfg(feature = "test-support")]
pub mod memory;
