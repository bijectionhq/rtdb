use rtdb_value::error::{Anomaly, Result};

pub use rtdb_scalar::ordered_hex::{Hex16, fixed, hex_bytes, lex_hex, parse_hex_bytes, parse_u64_hex16, shortest};

/// The id that a key writes as its 32 lowercase digits. An id has this one spelling in a key, so no key names it twice.
pub fn parse_simple_uuid(text: &str) -> Option<uuid::Uuid> {
    Some(uuid::Uuid::from_bytes(fixed::decode_id(text.as_bytes())?))
}

pub fn parse_lex_hex(value: &str) -> Result<u64> {
    shortest::read_either_case(value.as_bytes()).ok_or_else(|| invalid_storage_key(value))
}

pub fn invalid_storage_key(value: &str) -> Anomaly {
    Anomaly::from_code(rtdb_value::errors::INVALID_KEY, format!("Invalid storage key: {value}"))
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
