//! The forms in which a birth statement arrives from outside: a byte string of any length and lowercase hexadecimal text.
//! Both end at [`BirthStatement::new`], the only way to one.

use super::statement::BirthStatement;

impl BirthStatement {
    /// Exactly 32 bytes, not all zero.
    pub fn from_slice(bytes: &[u8]) -> Option<Self> {
        <[u8; 32]>::try_from(bytes).ok().and_then(Self::new)
    }
}

/// 64 lowercase hexadecimal digits, the form configuration and records hold.
impl From<BirthStatement> for String {
    fn from(statement: BirthStatement) -> Self {
        rtdb_storage_encoding::ordered_hex::hex_bytes(&statement.bytes())
    }
}

impl TryFrom<String> for BirthStatement {
    type Error = &'static str;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        const REFUSED: &str = "A birth statement is 64 lowercase hexadecimal digits, not all zero";
        let digit = |byte: u8| match byte {
            b'0'..=b'9' => Some(byte - b'0'),
            b'a'..=b'f' => Some(byte - b'a' + 10),
            _ => None,
        };
        let digits = text.as_bytes();
        if digits.len() != 64 { return Err(REFUSED); }
        let mut bytes = [0; 32];
        for (byte, pair) in bytes.iter_mut().zip(digits.chunks_exact(2)) {
            let &[high, low] = pair else { return Err(REFUSED) };
            let (Some(high), Some(low)) = (digit(high), digit(low)) else { return Err(REFUSED) };
            *byte = high << 4 | low;
        }
        Self::new(bytes).ok_or(REFUSED)
    }
}
