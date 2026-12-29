//! The standard library contract for reading a big-endian u128.
//! Mount this separately so proofs of shorter words need no assumption about u128.

use vstd::prelude::*;

verus! {

/// The bytes as a number, the first highest.
pub open spec fn number(bytes: Seq<u8>) -> int
    decreases bytes.len(),
{
    if bytes.len() == 0 { 0 } else { 256 * number(bytes.drop_last()) + bytes.last() as int }
}

pub assume_specification[ <u128>::from_be_bytes ](bytes: [u8; 16]) -> (n: u128)
    ensures
        n == number(bytes@),
        n == vstd::bytes::spec_u128_from_le_bytes(bytes@.reverse()),
;

}
