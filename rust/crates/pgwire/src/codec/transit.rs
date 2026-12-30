//! The passive Transit codec of the XTDB client drivers.
//!
//! [`TransitCodec`] decodes Transit JSON and MessagePack into native [`rtdb_storage_encoding::value::Value`] values, refusing the kinds that
//! only a JVM has with [`TransitRefusal`], and encodes native values and Arrow cells back into Transit.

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
