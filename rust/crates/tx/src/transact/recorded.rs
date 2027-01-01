//! The canonical key, basis and signed time at the start of rtdb.tx.Receipt.
//! Stored receipts and log records share this prefix. The following bytes
//! belong to the answer, including any adapter evidence and cancellations.

#![allow(unexpected_cfgs)]

use {rtdb_storage_encoding::submessage, rtdb_scalar::varint};

#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::sequence::{exact_word, word};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub(super) struct Origin<'a> {
    pub(super) key: &'a [u8],
    pub(super) database: [u8; 16],
    pub(super) position: u64,
    pub(super) time: i64,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) ghost struct Stamp {
    pub(super) key: Seq<u8>,
    pub(super) database: [u8; 16],
    pub(super) position: u64,
    pub(super) time: i64,
}

impl<'a> Origin<'a> {
    pub(super) open spec fn stamp(self) -> Stamp {
        Stamp { key: self.key@, database: self.database, position: self.position, time: self.time }
    }
}

pub(super) open spec fn number(tag: u8, value: u64) -> Seq<u8> {
    seq![tag] + varint::bytes(value)
}

pub(super) open spec fn cut(db: [u8; 16], position: u64) -> Seq<u8> {
    submessage::bytes(10, db@) + number(16, position)
}

pub(super) open spec fn prefix(stamp: Stamp) -> Seq<u8> {
    submessage::bytes(10, stamp.key) +
        submessage::bytes(18, cut(stamp.database, stamp.position)) +
        number(24, varint::encoded_signed(stamp.time))
}

pub(super) open spec fn integer(input: Seq<u8>, tag: u8) -> Option<(u64, Seq<u8>)> {
    if input.len() == 0 || input[0] != tag { None }
    else {
        match varint::parse(input.skip(1), u64::MAX) {
            Ok(pair) => Some(pair),
            Err(_) => None,
        }
    }
}

spec fn basis(input: Seq<u8>) -> Option<([u8; 16], u64)> {
    match submessage::parse(input, 10) {
        Some((db, rest)) if db.len() == 16 => match integer(rest, 16) {
            Some((position, tail)) if tail.len() == 0 => Some((word(db), position)),
            _ => None,
        },
        _ => None,
    }
}

pub(super) closed spec fn parse(input: Seq<u8>) -> Option<(Stamp, Seq<u8>)> {
    match submessage::parse(input, 10) {
        Some((key, rest)) => match submessage::parse(rest, 18) {
            Some((encoded, next)) => match (basis(encoded), integer(next, 24)) {
                (Some((database, position)), Some((code, tail))) =>
                    Some((Stamp { key, database, position, time: varint::decoded_signed(code) }, tail)),
                _ => None,
            },
            None => None,
        },
        None => None,
    }
}

pub(super) proof fn with_number(tag: u8, value: u64, tail: Seq<u8>)
    ensures integer(number(tag, value) + tail, tag) == Some((value, tail)),
{
    let input = number(tag, value) + tail;
    assert(input[0] == tag);
    assert(input.skip(1) =~= varint::bytes(value) + tail);
    varint::prepend(value, tail, u64::MAX);
}

proof fn cut_size(db: [u8; 16], position: u64)
    ensures
        cut(db, position).len() == 19 + varint::bytes(position).len(),
        20 <= cut(db, position).len() <= 29,
        varint::bytes(cut(db, position).len() as u64) == seq![cut(db, position).len() as u8],
{
    varint::width(position);
    assert(varint::bytes(db@.len() as u64) == seq![16u8]);
    assert(submessage::bytes(10, db@).len() == 18);
    assert(number(16, position).len() == 1 + varint::bytes(position).len());
}

/// The length of a receipt whose key has `key` bytes and whose answer has `answer`: `Origin::len`. The widths are those of
/// the key's length, the position and the time's code.
// lean-link: batch_length = RTDB.Writer.BatchLength.receipt
pub(super) closed spec fn origin_size(key: nat, key_width: nat, position_width: nat, time_width: nat, answer: nat) -> int {
    (key + 23 + key_width + position_width + time_width + answer) as int
}

pub(super) proof fn origin_sized(stamp: Stamp, answer: nat)
    requires stamp.key.len() <= u64::MAX,
    ensures prefix(stamp).len() + answer == origin_size(
        stamp.key.len(), varint::bytes(stamp.key.len() as u64).len(), varint::bytes(stamp.position).len(),
        varint::bytes(varint::encoded_signed(stamp.time)).len(), answer),
{
    cut_size(stamp.database, stamp.position);
}

proof fn prefix_parts(stamp: Stamp, answer: Seq<u8>)
    ensures prefix(stamp) + answer == submessage::bytes(10, stamp.key) +
        (submessage::bytes(18, cut(stamp.database, stamp.position)) +
            (number(24, varint::encoded_signed(stamp.time)) + answer)),
{
    assert(prefix(stamp) + answer =~= submessage::bytes(10, stamp.key) +
        (submessage::bytes(18, cut(stamp.database, stamp.position)) +
            (number(24, varint::encoded_signed(stamp.time)) + answer)));
}

pub(super) proof fn recover(stamp: Stamp, answer: Seq<u8>)
    requires stamp.key.len() <= u64::MAX,
    ensures parse(prefix(stamp) + answer) == Some((stamp, answer)),
{
    let db = stamp.database;
    let position = stamp.position;
    let code = varint::encoded_signed(stamp.time);
    let at = cut(db, position);
    let when = number(24, code) + answer;
    cut_size(db, position);
    with_number(16, position, Seq::empty());
    assert(number(16, position) + Seq::<u8>::empty() =~= number(16, position));
    exact_word(db@, db);
    submessage::appended(10, db@, number(16, position));
    assert(basis(at) == Some((db, position)));
    with_number(24, code, answer);
    varint::signed_width(stamp.time, 10);
    submessage::appended(18, at, when);
    submessage::appended(10, stamp.key, submessage::bytes(18, at) + when);
    prefix_parts(stamp, answer);
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some((value, rest)) ==> integer(input@, tag) == Some((value, rest@)) &&
        input@ == number(tag, value) + rest@,
    out.is_none() ==> integer(input@, tag).is_none(),
))]
pub(super) fn read(input: &[u8], tag: u8) -> Option<(u64, &[u8])> {
    if input.is_empty() || input[0] != tag { return None; }
    let following = &input[1..];
    let Ok((value, rest)) = varint::split(following) else { return None; };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(input@ =~= seq![tag] + following@);
        assert(following@ == varint::bytes(value) + rest@);
        assert(input@ =~= number(tag, value) + rest@);
    }
    Some((value, rest))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == basis(input@),
    out matches Some((db, position)) ==> input@ == cut(db, position),
))]
fn read_cut(input: &[u8]) -> Option<([u8; 16], u64)> {
    let (bytes, version) = submessage::split(input, 10)?;
    if bytes.len() != 16 { return None; }
    let mut database = [0; 16];
    database.copy_from_slice(bytes);
    let (position, tail) = read(version, 16)?;
    if !tail.is_empty() { return None; }
    #[cfg(verus_keep_ghost)]
    proof! {
        exact_word(bytes@, database);
        assert(version@ =~= number(16, position));
        assert(input@ =~= cut(database, position));
    }
    Some((database, position))
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a> Origin<'a> {
    /// One key tag, two bytes for the outer cut header, 19 fixed cut bytes,
    /// one timestamp tag and three canonical variable-width numbers
    /// precede the answer in either durable representation.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_some() == (prefix(self.stamp()).len() + answer <= usize::MAX),
        out matches Some(n) ==> n == prefix(self.stamp()).len() + answer,
    ))]
    pub(super) fn len(self, answer: usize) -> Option<usize> {
        #[cfg(verus_keep_ghost)]
        proof! { cut_size(self.database, self.position); }
        self.key.len().checked_add(23 + varint::encoded_len(self.key.len() as u64)
            + varint::encoded_len(self.position) + varint::encoded_len(varint::zigzag(self.time)))?
            .checked_add(answer)
    }

    /// The cut is 20 to 29 bytes on every platform, so its length fits one byte.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(out)@ == old(out)@ + prefix(self.stamp()),
    ))]
    pub(super) fn append(self, out: &mut Vec<u8>) {
        submessage::append(out, 10, self.key);
        out.push(18);
        out.push(19 + varint::encoded_len(self.position) as u8);
        submessage::append(out, 10, &self.database);
        out.push(16);
        varint::append(out, self.position);
        out.push(24);
        varint::append(out, varint::zigzag(self.time));
        #[cfg(verus_keep_ghost)]
        proof! {
            cut_size(self.database, self.position);
            assert(out@ =~= old(out)@ + prefix(self.stamp()));
        }
    }

    /// Once the key and cut have been read, the following field can
    /// supply only the signed time and the bytes left for the answer.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_none() == integer(next@, 24).is_none(),
        out matches Some((origin, rest)) ==>
            origin.key == key && origin.database == database && origin.position == position &&
            (integer(next@, 24) matches Some((code, suffix)) &&
                origin.time == varint::decoded_signed(code) && suffix == rest@) &&
            next@ == number(24, varint::encoded_signed(origin.time)) + rest@,
    ))]
    fn read_time(
        key: &'a [u8], database: [u8; 16], position: u64, next: &'a [u8],
    ) -> Option<(Self, &'a [u8])> {
        let (code, answer) = read(next, 24)?;
        let origin = Self { key, database, position, time: varint::unzigzag(code) };
        Some((origin, answer))
    }

    #[cfg_attr(verus_keep_ghost, verifier::rlimit(15))]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some((origin, rest)) ==> parse(input@) == Some((origin.stamp(), rest@))
            && input@ == prefix(origin.stamp()) + rest@,
        out.is_none() ==> parse(input@).is_none(),
    ))]
    pub(super) fn split(input: &'a [u8]) -> Option<(Self, &'a [u8])> {
        let (key, rest) = submessage::split(input, 10)?;
        let (cut, next) = submessage::split(rest, 18)?;
        let (database, position) = read_cut(cut)?;
        let (origin, answer) = Self::read_time(key, database, position, next)?;
        #[cfg(verus_keep_ghost)]
        proof! { prefix_parts(origin.stamp(), answer@); }
        Some((origin, answer))
    }
}

#[cfg(verus_keep_ghost)]
verus! {
spec fn present(wire: Seq<u8>, tag: u8) -> Option<(Option<Seq<u8>>, Seq<u8>)> {
    if wire.len() > 0 && wire[0] == tag {
        match submessage::parse(wire, tag) {
            Some((value, tail)) => Some((Some(value), tail)),
            None => None,
        }
    } else { Some((None, wire)) }
}

pub(super) closed spec fn envelope(wire: Seq<u8>) -> Option<(Option<Seq<u8>>, Option<Seq<u8>>, Seq<u8>)> {
    match present(wire, 10) {
        Some((fingerprint, rest)) => match present(rest, 18) {
            Some((receipt, tail)) => Some((fingerprint, receipt, tail)),
            None => None,
        },
        None => None,
    }
}

pub(super) open spec fn record(fp: [u8; 32], receipt: Seq<u8>, tail: Seq<u8>) -> Seq<u8> {
    submessage::bytes(10, fp@) + submessage::bytes(18, receipt) + tail
}

pub(super) proof fn recover_record(fp: [u8; 32], receipt: Seq<u8>, tail: Seq<u8>)
    requires receipt.len() <= u64::MAX,
    ensures envelope(record(fp, receipt, tail)) == Some((Some(fp@), Some(receipt), tail)),
{
    let rest = submessage::bytes(18, receipt) + tail;
    let input = record(fp, receipt, tail);
    submessage::appended(18, receipt, tail);
    submessage::appended(10, fp@, rest);
    assert(rest[0] == 18);
    assert(input =~= submessage::bytes(10, fp@) + rest);
    assert(input[0] == 10);
}

pub(super) open spec fn borrowed(value: Option<&[u8]>) -> Option<Seq<u8>> {
    match value { Some(b) => Some(b@), None => None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some((value, tail)) ==> present(input@, tag) == Some((borrowed(value), tail@)),
    out.is_none() ==> present(input@, tag).is_none(),
))]
fn optional(input: &[u8], tag: u8) -> Option<(Option<&[u8]>, &[u8])> {
    if input.is_empty() || input[0] != tag { return Some((None, input)); }
    let (value, rest) = submessage::split(input, tag)?;
    Some((Some(value), rest))
}

/// Preserve field absence until the family has checked for unsupported sections.
/// Both fields are mandatory for admission. Their tags cannot recur in the tail.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some((f, r, tail)) ==> envelope(input@) == Some((borrowed(f), borrowed(r), tail@)),
    out.is_none() ==> envelope(input@).is_none(),
))]
pub(super) fn split_record(input: &[u8]) -> Option<(Option<&[u8]>, Option<&[u8]>, &[u8])> {
    let (fingerprint, rest) = optional(input, 10)?;
    let (receipt, tail) = optional(rest, 18)?;
    Some((fingerprint, receipt, tail))
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn lead(fp: [u8; 32], length: u64) -> Seq<u8> {
    submessage::bytes(10, fp@) + seq![18u8] + varint::bytes(length)
}

pub(super) open spec fn charge(receipt: u64, tail: u64) -> int {
    35 + varint::bytes(receipt).len() + receipt + tail
}

pub(super) open spec fn writes_record<F: FnOnce(Vec<u8>) -> Option<Vec<u8>>, G: FnOnce(Vec<u8>) -> Option<Vec<u8>>>(
    fp: [u8; 32], length: usize, write_receipt: F, write_tail: G, receipt: Option<Seq<u8>>, tail: Option<Seq<u8>>,
) -> bool {
    &&& submessage::writer(write_receipt, lead(fp, length as u64), receipt)
    &&& (receipt matches Some(r) ==> (r.len() == length ==>
        submessage::writer(write_tail, lead(fp, length as u64) + r, tail)))
}
}

/// Reserve one complete transaction and check each embedded writer's declared length.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        charge(length as u64, remaining as u64) <= isize::MAX ==>
            forall|v: Vec<u8>| v@ == lead(*fp, length as u64) ==> #[trigger] call_requires(write_receipt, (v,)),
        charge(length as u64, remaining as u64) <= isize::MAX ==>
            forall|v0: Vec<u8>, v1: Vec<u8>|
                v0@ == lead(*fp, length as u64)
                && #[trigger] call_ensures(write_receipt, (v0,), Some(v1))
                && v1@.len() == lead(*fp, length as u64).len() + length
                ==> #[trigger] call_requires(write_tail, (v1,)),
    ensures
        out.is_some() ==> charge(length as u64, remaining as u64) <= isize::MAX,
        forall|receipt: Option<Seq<u8>>, tail: Option<Seq<u8>>|
            charge(length as u64, remaining as u64) <= isize::MAX
            && #[trigger] writes_record(*fp, length, write_receipt, write_tail, receipt, tail) ==> {
                &&& out.is_some() == ((receipt matches Some(r) && r.len() == length)
                    && (tail matches Some(t) && t.len() == remaining))
                &&& out matches Some(bytes) ==> bytes@ == record(*fp, receipt.unwrap(), tail.unwrap()) &&
                    bytes@.len() == charge(length as u64, remaining as u64)
            },
))]
pub(super) fn encode_record<F: FnOnce(Vec<u8>) -> Option<Vec<u8>>, G: FnOnce(Vec<u8>) -> Option<Vec<u8>>>(
    fp: &[u8; 32], length: usize, remaining: usize, write_receipt: F, write_tail: G,
) -> Option<Vec<u8>> {
    let width = varint::encoded_len(length as u64);
    let size = 35 + width as u128 + length as u128 + remaining as u128;
    if size > isize::MAX as u128 { return None; }
    let mut bytes = Vec::with_capacity(size as usize);
    submessage::append(&mut bytes, 10, fp);
    bytes.push(18);
    varint::append(&mut bytes, length as u64);
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= lead(*fp, length as u64)); }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost lead_bytes = bytes; }
    let bytes = write_receipt(bytes)?;
    if bytes.len() != 35 + width + length { return None; }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost after_receipt = bytes; }
    let bytes = write_tail(bytes)?;
    if bytes.len() != size as usize { return None; }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|receipt: Option<Seq<u8>>, tail: Option<Seq<u8>>|
            charge(length as u64, remaining as u64) <= isize::MAX
            && #[trigger] writes_record(*fp, length, write_receipt, write_tail, receipt, tail)
        implies
            (receipt matches Some(r) && r.len() == length
                && (tail matches Some(t) && bytes@ == record(*fp, r, t)))
        by {
            assert(call_ensures(write_receipt, (lead_bytes,), Some(after_receipt)));
            let r = receipt.unwrap();
            assert(after_receipt@ =~= lead(*fp, length as u64) + r);
            assert(call_ensures(write_tail, (after_receipt,), Some(bytes)));
            let t = tail.unwrap();
            assert(bytes@ =~= record(*fp, r, t));
        }
    }
    Some(bytes)
}
