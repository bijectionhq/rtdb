//! XTDB client wire compatibility edge.
//!
//! This crate lives in the `Protocols` layer as a wire leaf that no engine crate depends on.
//! It owns the passive [`TransitCodec`] for decoding XTDB Transit JSON and MessagePack into
//! native [`rtdb_value::value::Value`] values (refusing JVM-only kinds with [`TransitRefusal`]),
//! and encoding native values and Arrow cells back into Transit.
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod arrow_json;
pub mod codec;
pub mod interval;
pub mod refusal;
pub mod wire;
pub mod errors;

pub use arrow_json::{write_arrow_batch_json, write_arrow_json, write_arrow_row_json};
pub use codec::{DecodedTransit, TransitCodec};
pub use refusal::TransitRefusal;
pub use wire::{MAX_DEPTH, TransitReadBuilder, TransitValue};
