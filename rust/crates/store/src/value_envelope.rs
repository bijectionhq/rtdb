//! Deterministic versioned JSON envelope for non-register transactional and KV values.
//!
//! Unlike [`crate::register::encode_envelope`], this codec embeds no per-write random identity.
//! It MUST be used only for deterministic database values (such as folded-table and copy-on-write
//! tree rows in `rtdb-row-deadlines`) where replay determinism and content-addressed page digests
//! require identical bytes for identical inputs. Conditional object-store registers in
//! `RegisterSpace` MUST use [`crate::register`] so every mutation carries a fresh
//! [`crate::register::WriteId`].

use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ValueEnvelope<T> {
    format: u32,
    value: T,
}

/// Encodes `value` deterministically inside a versioned `{format, value}` JSON envelope.
pub fn encode_value<T: Serialize>(format: u32, value: &T) -> Result<Vec<u8>> {
    serde_json::to_vec(&ValueEnvelope { format, value })
        .map_err(|error| Anomaly::from_code(crate::errors::CODEC, error.to_string()))
}

/// Decodes `bytes` from a deterministic `{format, value}` JSON envelope, refusing any format other
/// than `expected` and rejecting unknown fields (including register `write` identities).
pub fn decode_value<T: DeserializeOwned>(expected: u32, bytes: &[u8]) -> Result<T> {
    #[derive(Deserialize)]
    struct FormatHeader {
        format: u32,
    }
    let header: FormatHeader = serde_json::from_slice(bytes)
        .map_err(|error| Anomaly::from_code(crate::errors::CODEC, error.to_string()))?;
    if !crate::register::format_matches(header.format, expected) {
        return Err(Anomaly::from_code(
            crate::errors::FORMAT_UNSUPPORTED,
            format!("Value format {} is not readable here", header.format),
        ));
    }
    let envelope: ValueEnvelope<T> = serde_json::from_slice(bytes)
        .map_err(|error| Anomaly::from_code(crate::errors::CODEC, error.to_string()))?;
    Ok(envelope.value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
    struct Entry {
        n: u64,
    }

    #[test]
    fn deterministic_value_envelope_is_byte_identical_and_disjoint_from_register_envelopes() {
        let first = encode_value(3, &Entry { n: 9 }).unwrap();
        let second = encode_value(3, &Entry { n: 9 }).unwrap();
        assert_eq!(first, second);
        assert_eq!(decode_value::<Entry>(3, &first).unwrap(), Entry { n: 9 });
        assert_eq!(
            decode_value::<Entry>(4, &first).unwrap_err().code.name,
            "rtdb.directory/format-unsupported",
        );

        let register_bytes = crate::register::encode_envelope(3, &Entry { n: 9 }).unwrap();
        assert_eq!(
            decode_value::<Entry>(3, &register_bytes).unwrap_err().code.name,
            "rtdb.directory/codec",
        );
        assert_eq!(
            crate::register::decode_envelope::<Entry>(3, &first).unwrap_err().code.name,
            "rtdb.directory/codec",
        );
    }
}
