//! Durable collection, disposal and sealed receipt evidence.

#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]

pub mod collection;
pub mod errors;
pub mod held_answers;
pub mod receipt_seals;
pub mod recovery;
pub mod seal_archive;
pub mod segment_description;
pub mod root_history;
