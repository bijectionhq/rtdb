//! The canonical bincode the text statistics sections (`text_erase`, `text_writes`) store their ordered maps in.
//!
//! A stored payload is accepted only when it is exactly the encoding of the value it decodes to: the decoder ends
//! with the verified [`rtdb_value::canonical::is_encoding`] (Lean `RTDB.Recovery.CanonicalPages.checked_iff`), so
//! bincode's tolerance of map keys in any order cannot make two byte strings stand for one section.

use bincode::Options;
use rtdb_value::error::{Anomaly, Result};

/// Fixed-width integers, no trailing bytes.
fn codec() -> impl Options {
    bincode::DefaultOptions::new().with_fixint_encoding().reject_trailing_bytes()
}

/// Encodes `value`, refusing with `invalid` when it cannot be encoded.
pub(super) fn encode<T: serde::Serialize>(value: &T, invalid: fn() -> Anomaly) -> Result<Vec<u8>> {
    codec().serialize(value).map_err(|_| invalid())
}

/// Decodes `bytes`, refusing with `invalid` unless they are exactly the encoding of the value they decode to.
pub(super) fn decode<T: serde::de::DeserializeOwned + serde::Serialize>(bytes: &[u8], invalid: fn() -> Anomaly) -> Result<T> {
    let value = codec().with_limit(bytes.len() as u64).deserialize(bytes).map_err(|_| invalid())?;
    if !rtdb_value::canonical::is_encoding(bytes, &encode(&value, invalid)?) { return Err(invalid()); }
    Ok(value)
}
