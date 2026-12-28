//! The fields of a canonical protobuf message.
//!
//! The messages of `contracts/records/` are composed of these fields and nothing else.
//! Every field has a one-byte key, so its number is at most 15. A reader accepts exactly what the writer wrote:
//! a field out of its place, an unknown field and a number that is not minimal are refused.
//!
//! Lean mirror: `RTDB.Recovery.ProtoRecord`.
#![allow(unexpected_cfgs)]

#[path = "proto_field_w44_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod proto_field_w44_step;

use {crate::submessage, rtdb_scalar::varint};
use proto_field_w44_step::field_number;
#[cfg(verus_keep_ghost)]
pub use crate::submessage::{bytes as bytes_spec, parse as parse_bytes};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why bytes are not the message.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FieldError {
    /// The field with this key is not at its place.
    Absent(u8),
    /// The value of the field with this key is cut short, not minimal or of another width.
    Malformed(u8),
    /// Bytes follow the last field.
    Trailing,
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
impl std::fmt::Display for FieldError {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Absent(key) => write!(out, "field {} is not at its place", field_number(*key)),
            Self::Malformed(key) => write!(out, "field {} is malformed", field_number(*key)),
            Self::Trailing => out.write_str("bytes follow the last field"),
        }
    }
}

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn starts(input: Seq<u8>, key: u8) -> bool {
        input.len() > 0 && input[0] == key
    }

    pub open spec fn number_spec(key: u8, n: u64) -> Seq<u8> {
        seq![key] + varint::bytes(n)
    }

    pub open spec fn signed_spec(key: u8, n: i64) -> Seq<u8> {
        number_spec(key, varint::encoded_signed(n))
    }

    pub open spec fn parse_number(input: Seq<u8>, key: u8) -> Option<(u64, Seq<u8>)> {
        if !starts(input, key) { None }
        else {
            match varint::parse(input.skip(1), u64::MAX) {
                Ok((n, rest)) => Some((n, rest)),
                Err(_) => None,
            }
        }
    }

    pub open spec fn parse_signed(input: Seq<u8>, key: u8) -> Option<(i64, Seq<u8>)> {
        match parse_number(input, key) {
            Some((code, rest)) => Some((varint::decoded_signed(code), rest)),
            None => None,
        }
    }

    pub open spec fn parse_fixed(input: Seq<u8>, key: u8, width: nat) -> Option<(Seq<u8>, Seq<u8>)> {
        match parse_bytes(input, key) {
            Some((value, rest)) => if value.len() == width { Some((value, rest)) } else { None },
            None => None,
        }
    }

    /// An optional field is there exactly when its key comes next. `read` is its value read there.
    pub open spec fn maybe<T>(input: Seq<u8>, key: u8, read: Option<(T, Seq<u8>)>) -> Option<(Option<T>, Seq<u8>)> {
        if !starts(input, key) { Some((None, input)) }
        else {
            match read {
                Some((value, rest)) => Some((Some(value), rest)),
                None => None,
            }
        }
    }

    pub proof fn lemma_number_read(key: u8, n: u64, tail: Seq<u8>)
        ensures
            starts(number_spec(key, n) + tail, key),
            parse_number(number_spec(key, n) + tail, key) == Some((n, tail)),
    {
        let input = number_spec(key, n) + tail;
        assert(input[0] == key);
        assert(input.skip(1) =~= varint::bytes(n) + tail);
        varint::prepend(n, tail, u64::MAX);
    }

    pub proof fn lemma_signed_read(key: u8, n: i64, tail: Seq<u8>)
        ensures
            starts(signed_spec(key, n) + tail, key),
            parse_signed(signed_spec(key, n) + tail, key) == Some((n, tail)),
    {
        lemma_number_read(key, varint::encoded_signed(n), tail);
        varint::signed_width(n, 10);
    }

    pub proof fn lemma_bytes_read(key: u8, value: Seq<u8>, tail: Seq<u8>)
        requires value.len() <= u64::MAX,
        ensures
            starts(bytes_spec(key, value) + tail, key),
            parse_bytes(bytes_spec(key, value) + tail, key) == Some((value, tail)),
    {
        submessage::appended(key, value, tail);
        assert((bytes_spec(key, value) + tail)[0] == key);
    }

    pub proof fn lemma_fixed_read(key: u8, value: Seq<u8>, tail: Seq<u8>)
        requires value.len() <= u64::MAX,
        ensures
            starts(bytes_spec(key, value) + tail, key),
            parse_fixed(bytes_spec(key, value) + tail, key, value.len()) == Some((value, tail)),
    {
        lemma_bytes_read(key, value, tail);
    }
}

/// Whether the field with this key comes next.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == starts(input@, key)))]
pub fn has(input: &[u8], key: u8) -> bool {
    !input.is_empty() && input[0] == key
}

#[cfg_attr(verus_keep_ghost, verus_spec(ensures final(out)@ == old(out)@ + number_spec(key, n)))]
pub fn put_number(out: &mut Vec<u8>, key: u8, n: u64) {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost before = out@; }
    out.push(key);
    varint::append(out, n);
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= before + number_spec(key, n)); }
}

#[cfg_attr(verus_keep_ghost, verus_spec(ensures final(out)@ == old(out)@ + signed_spec(key, n)))]
pub fn put_signed(out: &mut Vec<u8>, key: u8, n: i64) {
    put_number(out, key, varint::zigzag(n));
}

#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    final(out)@ == old(out)@ + bytes_spec(key, value@),
    value@.len() <= u64::MAX,
))]
pub fn put_bytes(out: &mut Vec<u8>, key: u8, value: &[u8]) {
    submessage::append(out, key, value);
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok((n, rest)) ==>
        input@ == number_spec(key, n) + rest@ && parse_number(input@, key) == Some((n, rest@)),
    out is Err ==> parse_number(input@, key) is None,
    out matches Err(why) ==> why == (if starts(input@, key) { FieldError::Malformed(key) } else { FieldError::Absent(key) }),
))]
pub fn take_number(input: &[u8], key: u8) -> Result<(u64, &[u8]), FieldError> {
    if !has(input, key) {
        return Err(FieldError::Absent(key));
    }
    let after = &input[1..];
    #[cfg(verus_keep_ghost)]
    proof! { assert(after@ =~= input@.skip(1)); }
    match varint::split(after) {
        Ok((n, rest)) => {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(input@ =~= seq![key] + after@);
                assert(input@ =~= number_spec(key, n) + rest@);
            }
            Ok((n, rest))
        }
        Err(_) => Err(FieldError::Malformed(key)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok((n, rest)) ==>
        input@ == signed_spec(key, n) + rest@ && parse_signed(input@, key) == Some((n, rest@)),
    out is Err ==> parse_signed(input@, key) is None,
    out matches Err(why) ==> why == (if starts(input@, key) { FieldError::Malformed(key) } else { FieldError::Absent(key) }),
))]
pub fn take_signed(input: &[u8], key: u8) -> Result<(i64, &[u8]), FieldError> {
    let (code, rest) = take_number(input, key)?;
    Ok((varint::unzigzag(code), rest))
}

/// The value stays borrowed, so a false length allocates nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok((value, rest)) ==>
        starts(input@, key) && input@ == bytes_spec(key, value@) + rest@ && parse_bytes(input@, key) == Some((value@, rest@)),
    out is Err ==> parse_bytes(input@, key) is None,
    out matches Err(why) ==> why == (if starts(input@, key) { FieldError::Malformed(key) } else { FieldError::Absent(key) }),
))]
pub fn take_bytes(input: &[u8], key: u8) -> Result<(&[u8], &[u8]), FieldError> {
    match submessage::split(input, key) {
        Some((value, rest)) => Ok((value, rest)),
        None if has(input, key) => Err(FieldError::Malformed(key)),
        None => Err(FieldError::Absent(key)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok((value, rest)) ==>
        input@ == bytes_spec(key, value@) + rest@ && parse_fixed(input@, key, N as nat) == Some((value@, rest@)),
    out is Err ==> parse_fixed(input@, key, N as nat) is None,
    out matches Err(why) ==> why == (if starts(input@, key) { FieldError::Malformed(key) } else { FieldError::Absent(key) }),
))]
pub fn take_fixed<const N: usize>(input: &[u8], key: u8) -> Result<([u8; N], &[u8]), FieldError> {
    let (value, rest) = take_bytes(input, key)?;
    if value.len() != N {
        return Err(FieldError::Malformed(key));
    }
    let mut array = [0u8; N];
    array.copy_from_slice(value);
    Ok((array, rest))
}

/// Refuse the bytes after the last field.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> rest@.len() == 0,
    out matches Err(why) ==> why == FieldError::Trailing,
))]
pub fn end(rest: &[u8]) -> Result<(), FieldError> {
    if rest.is_empty() { Ok(()) } else { Err(FieldError::Trailing) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_field_reads_back_and_leaves_the_bytes_after_it() {
        for n in [0, 1, 127, 128, u64::MAX] {
            let mut out = Vec::new();
            put_number(&mut out, 8, n);
            out.push(9);
            assert_eq!(take_number(&out, 8), Ok((n, &[9][..])));
            assert_eq!(take_number(&out, 16), Err(FieldError::Absent(16)));
        }
        for n in [0, -1, 1, i64::MIN, i64::MAX] {
            let mut out = Vec::new();
            put_signed(&mut out, 24, n);
            assert_eq!(take_signed(&out, 24), Ok((n, &[][..])));
        }
        let mut out = Vec::new();
        put_bytes(&mut out, 18, &[7; 32]);
        assert_eq!(take_fixed::<32>(&out, 18), Ok(([7; 32], &[][..])));
        assert_eq!(take_fixed::<16>(&out, 18), Err(FieldError::Malformed(18)));
        assert_eq!(take_bytes(&out[..33], 18), Err(FieldError::Malformed(18)));
    }

    #[test]
    fn refusal_preserves_the_requested_key_and_distinguishes_presence() {
        for input in [&[][..], &[8, 0]] {
            assert_eq!(take_signed(input, 24), Err(FieldError::Absent(24)));
            assert_eq!(take_fixed::<1>(input, 18), Err(FieldError::Absent(18)));
        }
        assert_eq!(take_signed(&[24, 128], 24), Err(FieldError::Malformed(24)));
        assert_eq!(take_fixed::<1>(&[18, 0], 18), Err(FieldError::Malformed(18)));
        assert_eq!(end(&[0]), Err(FieldError::Trailing));
    }

    #[test]
    fn both_field_errors_discard_only_the_wire_type() {
        for key in u8::MIN..=u8::MAX {
            let number = key >> 3;
            assert_eq!(FieldError::Absent(key).to_string(), format!("field {number} is not at its place"));
            assert_eq!(FieldError::Malformed(key).to_string(), format!("field {number} is malformed"));
        }
        assert_eq!(FieldError::Trailing.to_string(), "bytes follow the last field");
    }

    #[test]
    fn a_padded_number_is_malformed() {
        assert_eq!(take_number(&[8, 128, 0], 8), Err(FieldError::Malformed(8)));
        assert_eq!(FieldError::Malformed(8).to_string(), "field 1 is malformed");
    }
}
