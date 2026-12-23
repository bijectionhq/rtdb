use crate::error::{Anomaly, Result};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod fixed;

pub fn lex_hex(value: u64) -> String {
    let body = format!("{value:x}");
    format!("{:x}{body}", body.len() - 1)
}

pub fn hex_bytes(bytes: &[u8]) -> String {
    let mut encoded = String::with_capacity(bytes.len() * 2);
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

pub fn parse_lex_hex(value: &str) -> Result<u64> {
    let Some((length, digits)) = value.split_at_checked(1).filter(|_| value.bytes().all(|byte| byte.is_ascii_hexdigit())) else {
        return Err(invalid_storage_key(value));
    };
    let expected = usize::from_str_radix(length, 16).map_err(|_| invalid_storage_key(value))? + 1;
    if digits.len() != expected {
        return Err(invalid_storage_key(value));
    }
    let number = u64::from_str_radix(digits, 16).map_err(|_| invalid_storage_key(value))?;
    if lex_hex(number) != value.to_ascii_lowercase() {
        return Err(invalid_storage_key(value));
    }
    Ok(number)
}

pub fn invalid_storage_key(value: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_KEY, format!("Invalid storage key: {value}"))
}
