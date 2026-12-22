use crate::error::{Anomaly, Result};

pub fn lex_hex(value: u64) -> String {
    let body = format!("{value:x}");
    format!("{:x}{body}", body.len() - 1)
}

pub fn hex_bytes(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut encoded = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(&mut encoded, "{byte:02x}").expect("writing to String succeeds");
    }
    encoded
}

/// A fixed-width lowercase sequence in a physical key.
pub fn parse_u64_hex16(text: &str) -> Option<u64> {
    if text.len() != 16 || !text.bytes().all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()) {
        return None;
    }
    u64::from_str_radix(text, 16).ok()
}

pub fn parse_lex_hex(value: &str) -> Result<u64> {
    let bytes = value.as_bytes();
    if bytes.len() < 2 || !bytes.iter().all(u8::is_ascii_hexdigit) {
        return Err(invalid_storage_key(value));
    }
    let expected = (bytes[0] as char).to_digit(16).unwrap_or_default() as usize + 1;
    if bytes.len() != expected + 1 {
        return Err(invalid_storage_key(value));
    }
    let number = u64::from_str_radix(&value[1..], 16).map_err(|_| invalid_storage_key(value))?;
    if lex_hex(number) != value.to_ascii_lowercase() {
        return Err(invalid_storage_key(value));
    }
    Ok(number)
}

pub fn invalid_storage_key(value: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_KEY, format!("Invalid storage key: {value}"))
}
