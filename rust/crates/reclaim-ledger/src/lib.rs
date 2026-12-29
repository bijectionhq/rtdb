//! Durable collection, disposal and sealed receipt evidence.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod collection;
pub mod deadline;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod deadline_step;
pub mod errors;
pub mod held_answers;
mod key_segment;
pub mod receipt_seals;
pub mod recovery;
pub mod seal_archive;
pub mod root_history;
