//! Which names a row deadline may have.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, string::StringSliceAdditionalSpecFns};

#[cfg(verus_keep_ghost)]
verus! {

/// An ASCII letter or digit, `-` or `_`.
pub open spec fn role_byte(byte: u8) -> bool {
    0x30 <= byte <= 0x39 || 0x41 <= byte <= 0x5a || 0x61 <= byte <= 0x7a || byte == 0x2d || byte == 0x5f
}

}

/// Whether `role` can name a row deadline: between one and 64 letters, digits, `-` and `_` of ASCII.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (
    1 <= role.spec_bytes().len() <= 64
        && forall|i: int| 0 <= i < role.spec_bytes().len() ==> role_byte(#[trigger] role.spec_bytes()[i])
)))]
pub fn valid_role(role: &str) -> bool {
    let bytes = role.as_bytes();
    if bytes.is_empty() || bytes.len() > 64 { return false; }
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            bytes@ == role.spec_bytes(), at <= bytes@.len(),
            forall|i: int| 0 <= i < at ==> role_byte(#[trigger] bytes@[i]),
        decreases bytes@.len() - at,
    ))]
    while at < bytes.len() {
        if !matches!(bytes[at], b'0'..=b'9' | b'A'..=b'Z' | b'a'..=b'z' | b'-' | b'_') { return false; }
        at += 1;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::valid_role;

    #[test]
    fn a_role_is_one_to_64_ascii_letters_digits_dashes_and_underscores() {
        for byte in 0..=127_u8 {
            let role = char::from(byte).to_string();
            assert_eq!(valid_role(&role), byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'), "{byte}");
        }
        assert!(valid_role(&"a".repeat(64)));
        for refused in [String::new(), "a".repeat(65), "caf\u{e9}".into(), "a b".into(), "ok.".into()] {
            assert!(!valid_role(&refused), "{refused}");
        }
    }
}
