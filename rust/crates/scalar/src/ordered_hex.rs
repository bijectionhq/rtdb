//! Lowercase hexadecimal in ordered keys: fixed width, whole byte strings, and the shortest spelling that sorts as its number.

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod fixed;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod shortest;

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

#[cfg(test)]
mod tests {
    use super::*;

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
}
