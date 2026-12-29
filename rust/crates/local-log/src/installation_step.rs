//! Each database identifier byte contributes two lowercase digits, most significant first.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn ascii(n: int) -> int {
        if n < 10 { 48 + n } else { 97 + (n - 10) }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires n < 16,
    ensures out as int == ascii(n as int),
))]
fn digit(n: u8) -> u8 {
    if n < 10 { 48 + n } else { 87 + n }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 as int == ascii(byte as int / 16),
        out.1 as int == ascii(byte as int % 16),
))]
pub(super) fn hex_pair(byte: u8) -> (u8, u8) {
    (digit(byte / 16), digit(byte % 16))
}

#[cfg(test)]
mod tests {
    #[test]
    fn every_byte_matches_zero_padded_lower_hex() {
        for byte in u8::MIN..=u8::MAX {
            let (high, low) = super::hex_pair(byte);
            assert_eq!([high, low].as_slice(), format!("{byte:02x}").as_bytes());
        }
    }
}
