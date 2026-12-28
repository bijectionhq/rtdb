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
        let bytes = rtdb_scalar::ordered_hex::fixed::decode_bytes::<32>(text.as_bytes()).ok_or(REFUSED)?;
        Self::new(bytes).ok_or(REFUSED)
    }
}
