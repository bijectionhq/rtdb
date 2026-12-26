use crate::error::{Anomaly, Result};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod fixed;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod shortest;

pub use shortest::lex_hex;

/// The lowercase digits of `bytes`, two for each byte ([`fixed::append`]).
pub fn hex_bytes(bytes: &[u8]) -> String {
    let mut encoded = String::with_capacity(fixed::text_len(bytes));
    fixed::append(&mut encoded, bytes);
    encoded
}

/// Format a sequence number as the fixed-size suffix of a physical key.
pub struct Hex16(pub u64);

impl std::fmt::Display for Hex16 {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let bytes = fixed::encode(self.0);
        out.write_str(std::str::from_utf8(&bytes).map_err(|_| std::fmt::Error)?)
    }
}

/// A fixed-width lowercase sequence in a physical key.
pub fn parse_u64_hex16(text: &str) -> Option<u64> {
    fixed::decode(text.as_bytes())
}

/// The `N` bytes that [`hex_bytes`] writes as `text`. A capital digit, a sign or another length is refused.
pub fn parse_hex_bytes<const N: usize>(text: &str) -> Option<[u8; N]> {
    fixed::decode_bytes(text.as_bytes())
}

/// The id that a key writes as its 32 lowercase digits. An id has this one spelling in a key, so no key names it twice.
pub fn parse_simple_uuid(text: &str) -> Option<uuid::Uuid> {
    Some(uuid::Uuid::from_bytes(fixed::decode_id(text.as_bytes())?))
}

pub fn parse_lex_hex(value: &str) -> Result<u64> {
    shortest::read_either_case(value.as_bytes()).ok_or_else(|| invalid_storage_key(value))
}

pub fn invalid_storage_key(value: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_KEY, format!("Invalid storage key: {value}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_short_number_is_its_length_and_its_digits() {
        for value in (0..64).flat_map(|bit| [(1u64 << bit) - 1, 1 << bit]).chain([u64::MAX]) {
            let digits = format!("{value:x}");
            assert_eq!(lex_hex(value), format!("{:x}{digits}", digits.len() - 1));
            let written = lex_hex(value);
            assert_eq!(parse_lex_hex(&written).unwrap(), value);
            assert_eq!(parse_lex_hex(&written.to_ascii_uppercase()).unwrap(), value);
        }
    }

    #[test]
    fn the_component_needs_exactly_the_advertised_significant_digits() {
        assert_eq!(parse_lex_hex("1aF").unwrap(), 175);
        for bad in ["", "0", "00f", "1f", "100", "10f", "1+f", "0g", "0é", "é0", "f0000000000000000", "f10000000000000000"] {
            assert!(parse_lex_hex(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_later_component_breaks_only_numeric_ties() {
        let pair = |a, b| format!("{}{}", lex_hex(a), lex_hex(b));
        for n in [0, 9, 15, 16, 255, 0xffff, (1 << 60) - 1, u64::MAX - 1] {
            assert!(pair(n, u64::MAX) < pair(n + 1, 0));
            assert!(pair(n, n) < pair(n, n + 1));
        }
    }

    #[test]
    fn bytes_have_one_spelling() {
        let bytes = [0x00, 0x0a, 0x9f, 0xff];
        assert_eq!(parse_hex_bytes(&hex_bytes(&bytes)), Some(bytes));
        for text in ["", "000a9f", "000a9fff0", "000A9fff", "00+a9fff", "000a9ffg"] {
            assert_eq!(parse_hex_bytes::<4>(text), None, "{text}");
        }
        assert_eq!(parse_hex_bytes::<0>(""), Some([]));
    }

    #[test]
    fn an_id_has_one_spelling_in_a_key() {
        for raw in [0, 1, u128::MAX] {
            let id = uuid::Uuid::from_u128(raw);
            assert_eq!(parse_simple_uuid(&id.simple().to_string()), Some(id));
        }
        let id = uuid::Uuid::from_u128(0x00ab_0000_0000_4000_8000_0000_0000_00cd);
        let text = id.simple().to_string();
        assert_eq!(parse_simple_uuid(&text), Some(id));
        for other in [id.to_string(), text.to_uppercase(), format!("{{{text}}}"), format!("+{}", &text[1..])] {
            assert_eq!(parse_simple_uuid(&other), None, "{other}");
        }
    }
}
