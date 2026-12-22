//! One scope stores its writer epoch once. A predecessor digest, if
//! present, belongs to that epoch. Lengths also frame the parked base
//! inside a pending restore and the final seal in its marker history.

#![allow(unexpected_cfgs)]

use super::revision;
use crate::head_word as big_endian;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) const TAG: &[u8; revision::PREFIX - 1] = b"rtdb/head-current/v3";
pub(super) const PLAIN: u8 = 0;
pub(super) const CHAINED: u8 = 1;
const EPOCH: usize = 37;

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Default))]
pub(super) struct BirthEvidence<'a> {
    pub(super) birth: &'a [u8],
    pub(super) restores: &'a [u8],
    pub(super) epoch_predecessor: Option<(u64, [u8; 32])>,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn width(n: u32) -> Seq<u8> {
    seq![(n >> 24u32) as u8, (n >> 16u32) as u8, (n >> 8u32) as u8, n as u8]
}

pub(super) open spec fn length(raw: Seq<u8>) -> u32
    recommends raw.len() >= 4,
{
    ((raw[0] as u32) << 24u32) | ((raw[1] as u32) << 16u32)
        | ((raw[2] as u32) << 8u32) | (raw[3] as u32)
}

pub(super) proof fn length_width(n: u32)
    ensures length(width(n)) == n,
{
    assert(((((n >> 24u32) as u8 as u32) << 24u32)
        | (((n >> 16u32) as u8 as u32) << 16u32)
        | (((n >> 8u32) as u8 as u32) << 8u32)
        | (n as u8 as u32)) == n) by (bit_vector);
}

proof fn width_length(raw: Seq<u8>)
    requires raw.len() >= 4,
    ensures width(length(raw)) == raw.take(4),
{
    let n = length(raw);
    let a = raw[0];
    let b = raw[1];
    let c = raw[2];
    let d = raw[3];
    assert((n >> 24u32) as u8 == a
        && (n >> 16u32) as u8 == b
        && (n >> 8u32) as u8 == c
        && n as u8 == d) by (bit_vector)
        requires n == (((a as u32) << 24u32) | ((b as u32) << 16u32) | ((c as u32) << 8u32) | d as u32);
    assert(width(n) =~= raw.take(4));
}


#[verifier::opaque]
pub(super) open spec fn field(data: Seq<u8>) -> Seq<u8> {
    width(data.len() as u32) + data
}

pub(super) open spec fn complete(raw: Seq<u8>) -> bool {
    raw.len() >= 4 && length(raw) + 4 <= raw.len()
}

pub(super) open spec fn content(raw: Seq<u8>) -> Seq<u8> {
    raw.skip(4).take(length(raw) as int)
}

pub(super) open spec fn remaining(raw: Seq<u8>) -> Seq<u8> {
    raw.skip(4).skip(length(raw) as int)
}

pub(super) proof fn field_inverse(data: Seq<u8>, tail: Seq<u8>)
    requires data.len() <= u32::MAX,
    ensures ({
        let raw = field(data) + tail;
        &&& complete(raw)
        &&& field(data).len() == 4 + data.len()
        &&& content(raw) == data
        &&& remaining(raw) == tail
    }),
{
    reveal(field);
    let raw = field(data) + tail;
    length_width(data.len() as u32);
    assert(raw.take(4) =~= width(data.len() as u32));
    assert(length(raw) == data.len());
    assert(content(raw) =~= data);
    assert(remaining(raw) =~= tail);
}
} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> bytes@.len() >= 4,
        out matches Some((n, rest)) ==> n == length(bytes@) && rest@ == bytes@.skip(4)
            && bytes@ == width(n) + rest@,
))]
pub(super) fn split_length(bytes: &[u8]) -> Option<(u32, &[u8])> {
    if bytes.len() < 4 { return None; }
    let n = (bytes[0] as u32) << 24 | (bytes[1] as u32) << 16
        | (bytes[2] as u32) << 8 | bytes[3] as u32;
    #[cfg(verus_keep_ghost)]
    proof! { width_length(bytes@); };
    Some((n, &bytes[4..]))
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures final(bytes)@ == old(bytes)@ + width(n),
))]
pub(super) fn append_length(bytes: &mut Vec<u8>, n: u32) {
    let length = [(n >> 24) as u8, (n >> 16) as u8, (n >> 8) as u8, n as u8];
    #[cfg(verus_keep_ghost)]
    proof! { assert(length@ =~= width(n)); };
    bytes.extend_from_slice(&length);
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    requires data@.len() <= u32::MAX,
    ensures final(bytes)@ == old(bytes)@ + field(data@),
        final(bytes)@ == old(bytes)@ + width(data@.len() as u32) + data@,
        final(bytes)@.len() == old(bytes)@.len() + 4 + data@.len(),
))]
pub(super) fn append_field(bytes: &mut Vec<u8>, data: &[u8]) {
    let n = data.len() as u32;
    append_length(bytes, n);
    #[cfg(verus_keep_ghost)]
    proof! { reveal(field); }
    bytes.extend_from_slice(data);
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= old(bytes)@ + field(data@)); }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> complete(raw@),
        out matches Some((data, rest)) ==> content(raw@) == data@
            && remaining(raw@) == rest@ && data@.len() <= u32::MAX
            && raw@ == field(data@) + rest@,
))]
pub(super) fn take_evidence(raw: &[u8]) -> Option<(&[u8], &[u8])> {
    let (length, rest) = split_length(raw)?;
    let (data, tail) = rest.split_at_checked(length as usize)?;
    #[cfg(verus_keep_ghost)]
    proof! { reveal(field); assert(raw@ =~= field(data@) + tail@); }
    Some((data, tail))
}

#[cfg(verus_keep_ghost)]
verus! {
#[verifier::opaque]
pub(super) open spec fn encoded_epoch(raw: Seq<u8>) -> u64 {
    big_endian::value(raw.skip(37))
}

pub(super) open spec fn matching(epoch: u64, birth: BirthEvidence<'_>) -> Option<(u64, [u8; 32])> {
    match birth.epoch_predecessor {
        Some((bound, digest)) if bound == epoch => Some((epoch, digest)),
        _ => None,
    }
}

pub(super) open spec fn size(epoch: u64, birth: BirthEvidence<'_>) -> int {
    53 + birth.birth@.len() + birth.restores@.len()
        + (if matching(epoch, birth) is Some { 32int } else { 0int })
}

pub(super) open spec fn representable(epoch: u64, birth: BirthEvidence<'_>) -> bool {
    epoch > 0 && birth.birth@.len() <= u32::MAX && birth.restores@.len() <= u32::MAX
        && size(epoch, birth) <= isize::MAX
}

#[verifier::opaque]
pub(super) open spec fn packed(write: Seq<u8>, epoch: u64, birth: BirthEvidence<'_>) -> Seq<u8> {
    let source = matching(epoch, birth);
    let kind = if source is Some { CHAINED } else { PLAIN };
    let digest = match source {
        None => Seq::empty(),
        Some((_, digest)) => digest@,
    };
    TAG@ + seq![kind] + write + big_endian::bytes(epoch)
        + field(birth.birth@) + field(birth.restores@) + digest
}
} // verus!

/// The epoch sits immediately after the physical revision, independent
/// of the evidence lengths and the presence of a predecessor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> raw@.len() >= 45 && encoded_epoch(raw@) != 0,
        out matches Some((epoch, rest)) ==> epoch == encoded_epoch(raw@)
            && rest@ == raw@.skip(45)
            && raw@ == raw@.take(37) + big_endian::bytes(epoch) + rest@,
))]
pub(super) fn split_epoch(raw: &[u8]) -> Option<(u64, &[u8])> {
    #[cfg(verus_keep_ghost)]
    proof! { reveal(encoded_epoch); }
    if raw.len() < EPOCH { return None; }
    let (epoch, rest) = big_endian::split(&raw[EPOCH..])?;
    if epoch == 0 { return None; }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(rest@ =~= raw@.skip(45));
        assert(raw@ =~= raw@.take(37) + big_endian::bytes(epoch) + rest@);
    }
    Some((epoch, rest))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> representable(epoch, birth),
        out matches Some(bytes) ==> bytes@ == packed(write@, epoch, birth)
            && bytes@.len() == size(epoch, birth),
))]
pub(super) fn header(write: [u8; 16], epoch: u64, birth: BirthEvidence<'_>) -> Option<Vec<u8>> {
    if epoch == 0 || birth.birth.len() > u32::MAX as usize || birth.restores.len() > u32::MAX as usize {
        return None;
    }
    let predecessor = match birth.epoch_predecessor {
        Some((bound, digest)) if bound == epoch => Some(digest),
        _ => None,
    };
    let fixed: usize = if predecessor.is_some() { 85 } else { 53 };
    let size = fixed.checked_add(birth.birth.len())?.checked_add(birth.restores.len())?;
    if size > isize::MAX as usize { return None; }
    let mut bytes = Vec::with_capacity(size);
    bytes.extend_from_slice(TAG);
    bytes.push(if predecessor.is_some() { CHAINED } else { PLAIN });
    bytes.extend_from_slice(&write);
    bytes.extend_from_slice(&big_endian::encode(epoch));
    append_field(&mut bytes, birth.birth);
    append_field(&mut bytes, birth.restores);
    if let Some(digest) = predecessor {
        bytes.extend_from_slice(&digest);
    }
    #[cfg(verus_keep_ghost)]
    proof! { reveal(packed); assert(bytes@ =~= packed(write@, epoch, birth)); }
    Some(bytes)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (bytes@.len() >= 20 && bytes@.take(20) == tag@),
))]
pub(super) fn starts(bytes: &[u8], tag: &[u8; 20]) -> bool {
    let yes = bytes.starts_with(tag);
    #[cfg(verus_keep_ghost)]
    proof! {
        if yes { assert(bytes@.take(20) =~= tag@); }
        if bytes@.len() >= 20 && bytes@.take(20) == tag@ {
            assert forall|i: int| 0 <= i < tag@.len() implies bytes@[i] == tag@[i] by {
                assert(bytes@.take(20)[i] == bytes@[i]);
            };
        }
    }
    yes
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn body(raw: Seq<u8>) -> Seq<u8> {
    remaining(remaining(raw.skip(45)))
}

pub(super) open spec fn fits(raw: Seq<u8>) -> bool {
    &&& raw.len() >= 45 && raw.take(20) == TAG@
    &&& raw[20] == PLAIN || raw[20] == CHAINED
    &&& encoded_epoch(raw) != 0
    &&& complete(raw.skip(45)) && complete(remaining(raw.skip(45)))
    &&& raw[20] == CHAINED ==> body(raw).len() >= 32
}

pub(super) open spec fn selected(raw: Seq<u8>, birth: BirthEvidence<'_>, epoch: u64, tail: Seq<u8>) -> bool {
    &&& epoch == encoded_epoch(raw)
    &&& birth.birth@ == content(raw.skip(45))
    &&& birth.restores@ == content(remaining(raw.skip(45)))
    &&& match birth.epoch_predecessor {
        None => raw[20] == PLAIN && tail == body(raw),
        Some((bound, digest)) => raw[20] == CHAINED && bound == epoch
            && digest@ == body(raw).take(32) && tail == body(raw).skip(32),
    }
}
} // verus!

#[cfg(verus_keep_ghost)]
verus! {
proof fn field_as_read(raw: Seq<u8>)
    requires complete(raw),
    ensures raw == field(content(raw)) + remaining(raw),
{
    reveal(field);
    width_length(raw);
    assert(content(raw).len() == length(raw));
    assert(raw =~= field(content(raw)) + remaining(raw));
}

proof fn canonical(raw: Seq<u8>, held: BirthEvidence<'_>, epoch: u64, tail: Seq<u8>)
    requires fits(raw), selected(raw, held, epoch, tail),
    ensures raw == packed(raw.subrange(21, 37), epoch, held) + tail,
{
    let stamp = raw.subrange(21, 37);
    let prefix = TAG@ + seq![raw[20]] + stamp + big_endian::bytes(epoch);
    let a = field(held.birth@);
    let b = field(held.restores@);
    let digest = match held.epoch_predecessor {
        None => Seq::empty(),
        Some((_, digest)) => digest@,
    };
    assert(raw == prefix + raw.skip(45)) by {
        reveal(encoded_epoch);
        big_endian::bytes_value(raw.skip(37));
        assert(raw =~= prefix + raw.skip(45));
    }
    field_as_read(raw.skip(45));
    field_as_read(remaining(raw.skip(45)));
    assert(body(raw) =~= digest + tail);
    vstd::seq_lib::lemma_concat_associative(prefix, a, remaining(raw.skip(45)));
    vstd::seq_lib::lemma_concat_associative(prefix + a, b, body(raw));
    vstd::seq_lib::lemma_concat_associative(prefix + a + b, digest, tail);
    reveal(packed);
}
} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> fits(raw@),
        out matches Some((birth, epoch, tail)) ==> selected(raw@, birth, epoch, tail@)
            && matching(epoch, birth) == birth.epoch_predecessor
            && raw@ == packed(raw@.subrange(21, 37), epoch, birth) + tail@,
))]
pub(super) fn split_birth(raw: &[u8]) -> Option<(BirthEvidence<'_>, u64, &[u8])> {
    if !starts(raw, TAG) { return None; }
    let (epoch, fields) = split_epoch(raw)?;
    let (birth, rest) = take_evidence(fields)?;
    let (restores, rest) = take_evidence(rest)?;
    let (epoch_predecessor, tail) = match raw[20] {
        PLAIN => (None, rest),
        CHAINED => {
            if rest.len() < 32 { return None; }
            let mut digest = [0u8; 32];
            digest.copy_from_slice(&rest[..32]);
            #[cfg(verus_keep_ghost)]
            proof! { assert(digest@ =~= rest@.take(32)); }
            (Some((epoch, digest)), &rest[32..])
        }
        _ => return None,
    };
    let held = BirthEvidence { birth, restores, epoch_predecessor };
    #[cfg(verus_keep_ghost)]
    proof! { canonical(raw@, held, epoch, tail@); }
    Some((held, epoch, tail))
}

#[cfg(verus_keep_ghost)]
verus! {
proof fn fixed_inverse(write: Seq<u8>, kind: u8, epoch: u64, suffix: Seq<u8>)
    requires write.len() == 16,
    ensures ({
        let raw = TAG@ + seq![kind] + write + big_endian::bytes(epoch) + suffix;
        &&& raw.len() == 45 + suffix.len()
        &&& raw.take(20) == TAG@
        &&& raw[20] == kind
        &&& raw.subrange(21, 37) == write
        &&& encoded_epoch(raw) == epoch
        &&& raw.skip(45) == suffix
    }),
{
    reveal(encoded_epoch);
    let raw = TAG@ + seq![kind] + write + big_endian::bytes(epoch) + suffix;
    big_endian::value_bytes(epoch);
    assert(raw.take(20) =~= TAG@);
    assert(raw[20] == kind);
    assert(raw.subrange(21, 37) =~= write);
    assert(raw.skip(37).take(8) =~= big_endian::bytes(epoch));
    assert(raw.skip(45) =~= suffix);
}

pub(super) proof fn after_stamp(before: Seq<u8>, after: Seq<u8>)
    requires
        fits(before), before.len() == after.len(),
        before.take(21) == after.take(21), before.skip(37) == after.skip(37),
    ensures
        fits(after),
        before[20] == after[20],
        before.skip(45) == after.skip(45),
        encoded_epoch(before) == encoded_epoch(after),
{
    reveal(encoded_epoch);
    assert(before.take(20) =~= after.take(20));
    assert(before.take(21)[20] == before[20] && after.take(21)[20] == after[20]);
    assert(before.skip(45) =~= before.skip(37).skip(8));
    assert(after.skip(45) =~= after.skip(37).skip(8));
}

/// Recover all fields with an arbitrary outer revision and arbitrary
/// suffix. A predecessor from another writer is absent on readback.
pub(super) proof fn recover(write: Seq<u8>, epoch: u64, birth: BirthEvidence<'_>, tail: Seq<u8>)
    requires write.len() == 16, representable(epoch, birth),
    ensures ({
        let raw = packed(write, epoch, birth) + tail;
        &&& fits(raw)
        &&& PLAIN != CHAINED
        &&& raw.len() == size(epoch, birth) + tail.len()
        &&& raw.subrange(21, 37) == write
        &&& encoded_epoch(raw) == epoch
        &&& content(raw.skip(45)) == birth.birth@
        &&& content(remaining(raw.skip(45))) == birth.restores@
        &&& match matching(epoch, birth) {
            None => raw[20] == PLAIN && body(raw) == tail,
            Some((bound, digest)) => raw[20] == CHAINED && bound == epoch
                && body(raw).take(32) == digest@ && body(raw).skip(32) == tail,
        }
    }),
{
    let raw = packed(write, epoch, birth) + tail;
    let suffix = match matching(epoch, birth) {
        None => tail,
        Some((_, digest)) => digest@ + tail,
    };
    let kind = if matching(epoch, birth) is Some { CHAINED } else { PLAIN };
    let rest = field(birth.restores@) + suffix;
    let fields = field(birth.birth@) + rest;
    assert(raw == TAG@ + seq![kind] + write + big_endian::bytes(epoch) + fields) by {
        reveal(packed);
        let prefix = TAG@ + seq![kind] + write + big_endian::bytes(epoch);
        let a = field(birth.birth@);
        let b = field(birth.restores@);
        let digest = match matching(epoch, birth) {
            None => Seq::empty(),
            Some((_, bytes)) => bytes@,
        };
        assert(suffix =~= digest + tail);
        vstd::seq_lib::lemma_concat_associative(prefix + a + b, digest, tail);
        vstd::seq_lib::lemma_concat_associative(prefix + a, b, suffix);
        vstd::seq_lib::lemma_concat_associative(prefix, a, rest);
    }
    fixed_inverse(write, kind, epoch, fields);
    field_inverse(birth.birth@, rest);
    field_inverse(birth.restores@, suffix);
    if let Some((_, digest)) = matching(epoch, birth) {
        assert(suffix.take(32) =~= digest@);
        assert(suffix.skip(32) =~= tail);
    }
}
} // verus!
