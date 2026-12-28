//! One ledger entry. Logkeeper owns the votes inside its length prefix.

#![allow(unexpected_cfgs)]

use {rtdb_value::big_endian, rtdb_storage_encoding::field};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn wire(segment: Seq<u8>, last: u64, votes: Seq<u8>) -> Seq<u8> {
    segment + big_endian::bytes(last) + big_endian::bytes32(votes.len() as u32) + votes
}

pub(super) open spec fn declared(input: Seq<u8>) -> u32 {
    big_endian::value32(input.skip(24))
}
}

/// The store bounds the encoded votes before they can enter the ledger.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures
        final(out)@ == old(out)@ + segment@ + big_endian::bytes(last)
            + big_endian::bytes32(votes@.len() as u32) + votes@,
))]
pub(super) fn append(out: &mut Vec<u8>, segment: [u8; 16], last: u64, votes: &[u8]) {
    field::put(out, &segment);
    field::put(out, &big_endian::encode(last));
    field::put(out, &big_endian::encode32(votes.len() as u32));
    field::put(out, votes);
}

/// A successful read consumes exactly the canonical entry and preserves the next one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> input@.len() >= 28 && declared(input@) + 28 <= input@.len(),
        out matches Some((segment, last, votes, rest)) ==> {
            &&& segment@ == input@.take(16)
            &&& last == big_endian::value(input@.skip(16))
            &&& votes@.len() == declared(input@)
            &&& input@ == wire(segment@, last, votes@) + rest@
        },
))]
pub(super) fn read(input: &[u8]) -> Option<([u8; 16], u64, &[u8], &[u8])> {
    let mut cursor = input;
    let segment = field::array::<16>(&mut cursor)?;
    let (last, mut rest) = big_endian::split(cursor)?;
    #[cfg(verus_keep_ghost)]
    proof! { assert(rest@ =~= input@.skip(24)); }
    let length = field::array::<4>(&mut rest)?;
    let size = big_endian::word32(length);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(length@ =~= input@.skip(24).take(4));
        assert(size == declared(input@));
        big_endian::bytes_value32(input@.skip(24));
    }
    let votes = field::take(&mut rest, size as usize)?;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(input@ =~= wire(segment@, last, votes@) + rest@);
    }
    Some((segment, last, votes, rest))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_ledger_entry_keeps_the_next_prefix_and_refuses_every_truncation() {
        let mut bytes = vec![];
        let segment = (u128::MAX - 1).to_be_bytes();
        let votes = [9, 8, 7];
        append(&mut bytes, segment, u64::MAX, &votes);
        assert_eq!(bytes, [segment.as_slice(), &[255; 8], &[0, 0, 0, 3], &votes].concat());
        for end in 0..bytes.len() {
            assert!(read(&bytes[..end]).is_none());
        }
        bytes.extend_from_slice(&[4, 5]);
        assert_eq!(read(&bytes), Some((segment, u64::MAX, votes.as_slice(), &[4, 5][..])));
    }
}
