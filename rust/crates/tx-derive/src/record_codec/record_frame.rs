//! The fixed entry tag chooses the record codec. No byte in the record is reserved.
//!
//! `tag 4 ‖ masking 1 ‖ epoch 8 ‖ witness count 4 ‖ witnesses 24 each ‖ payload`. The masking byte says whether the record
//! hides something that an earlier one shows, an erase for one. It is 0 or 1, and every other value refuses the frame. The
//! whole frame is sealed under the segment's key and bound by its plaintext commitment, so nobody but the writer sets it.

#![allow(unexpected_cfgs)]

use rtdb_value::big_endian;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const RAW: &[u8; 4] = &[b'R', b'T', b'E', 5];
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const PACKED: &[u8; 4] = &[b'R', b'T', b'Z', 5];
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const MAX_DECODED_RECORD_BYTES: usize = 64 * 1024 * 1024;

pub(super) type Witness = (u64, i64, i64);

enum Frame<'a> {
    Plain(&'a [u8]),
    Compressed { bytes: &'a [u8], length: usize },
}

pub(super) enum Issue {
    Entry,
    Compression,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn count(data: Seq<u8>) -> int {
    big_endian::value32(data.subrange(13, 17)) as int
}

pub(super) open spec fn start(n: int) -> int { 17 + 24 * n }

pub(super) open spec fn mask_byte(masking: bool) -> u8 { if masking { 1 } else { 0 } }

/// The masking byte that `data` holds is one of the two that exist.
pub(super) open spec fn marked(data: Seq<u8>) -> bool { data[4] == 0 || data[4] == 1 }

pub(super) open spec fn row(data: Seq<u8>, i: int) -> Witness {
    let pos = start(i);
    (big_endian::value(data.subrange(pos, pos + 8)), big_endian::value(data.subrange(pos + 8, pos + 16)) as i64,
        big_endian::value(data.subrange(pos + 16, pos + 24)) as i64)
}

pub(super) open spec fn header(data: Seq<u8>, masking: bool, epoch: u64, n: int, packed: bool) -> bool {
    &&& start(n) <= data.len()
    &&& data.take(4) == (if packed { PACKED@ } else { RAW@ })
    &&& data[4] == mask_byte(masking)
    &&& big_endian::value(data.subrange(5, 13)) == epoch
    &&& count(data) == n
}

pub(super) open spec fn smaller(raw: Seq<u8>, candidate: Option<&[u8]>) -> bool {
    candidate matches Some(body) && body@.len() + 4 < raw.len()
}

pub(super) open spec fn payload(raw: Seq<u8>, candidate: Option<&[u8]>) -> Seq<u8> {
    if smaller(raw, candidate) { big_endian::bytes32(raw.len() as u32) + (candidate->Some_0)@ } else { raw }
}

pub(super) open spec fn fits(n: int, raw: Seq<u8>, candidate: Option<&[u8]>) -> bool {
    n <= u32::MAX && raw.len() <= MAX_DECODED_RECORD_BYTES &&
        start(n) + payload(raw, candidate).len() <= isize::MAX
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == big_endian::bytes32(n)))]
pub(super) fn length(n: u32) -> [u8; 4] {
    let bytes = [(n >> 24) as u8, (n >> 16) as u8, (n >> 8) as u8, n as u8];
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= big_endian::bytes32(n)); };
    bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == (data@.len() >= 4),
    out matches Some((n, rest)) ==> n == big_endian::value32(data@) && rest@ == data@.skip(4)
        && data@ == big_endian::bytes32(n) + rest@,
))]
pub(super) fn split_length(data: &[u8]) -> Option<(u32, &[u8])> {
    if data.len() < 4 { return None; }
    let n = ((data[0] as u32) << 24) | ((data[1] as u32) << 16)
        | ((data[2] as u32) << 8) | data[3] as u32;
    #[cfg(verus_keep_ghost)]
    proof! { big_endian::bytes_value32(data@); };
    Some((n, &data[4..]))
}

#[cfg(verus_keep_ghost)]
verus! {
proof fn keep_prefix(before: Seq<u8>, after: Seq<u8>, n: int)
    requires n >= 0, start(n) <= before.len() <= after.len(), after.take(before.len() as int) == before,
    ensures
        after.take(4) == before.take(4),
        after[4] == before[4],
        big_endian::value(after.subrange(5, 13)) == big_endian::value(before.subrange(5, 13)),
        count(after) == count(before),
        forall |i: int| 0 <= i < n ==> #[trigger] row(after, i) == row(before, i),
{
    assert(after.take(4) =~= before.take(4));
    assert(after.take(before.len() as int)[4] == after[4]);
    assert(after.subrange(5, 13) =~= before.subrange(5, 13));
    assert(after.subrange(13, 17) =~= before.subrange(13, 17));
    assert forall |i: int| 0 <= i < n implies #[trigger] row(after, i) == row(before, i) by {
        let p = start(i);
        assert(after.subrange(p, p + 8) =~= before.subrange(p, p + 8));
        assert(after.subrange(p + 8, p + 16) =~= before.subrange(p + 8, p + 16));
        assert(after.subrange(p + 16, p + 24) =~= before.subrange(p + 16, p + 24));
    }
}

proof fn last_row(data: Seq<u8>, n: int, w: Witness)
    requires n >= 0, data.len() == start(n),
    ensures row(data + big_endian::bytes(w.0) + big_endian::bytes(w.1 as u64)
        + big_endian::bytes(w.2 as u64), n) == w,
{
    let p = start(n);
    let joined = data + big_endian::bytes(w.0) + big_endian::bytes(w.1 as u64) + big_endian::bytes(w.2 as u64);
    assert(joined.subrange(p, p + 8) =~= big_endian::bytes(w.0));
    assert(joined.subrange(p + 8, p + 16) =~= big_endian::bytes(w.1 as u64));
    assert(joined.subrange(p + 16, p + 24) =~= big_endian::bytes(w.2 as u64));
    let lo = w.1;
    let hi = w.2;
    assert(lo as u64 as i64 == lo && hi as u64 as i64 == hi) by (bit_vector);
    big_endian::value_bytes(w.0);
    big_endian::value_bytes(w.1 as u64);
    big_endian::value_bytes(w.2 as u64);
}
}

/// Build the entry once, including exactly the compressed length word when it pays for itself.
#[cfg_attr(verus_keep_ghost, verifier::spinoff_prover)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == fits(witnesses@.len() as int, raw@, candidate),
        out matches Some(data) ==> {
            &&& header(data@, masking, epoch, witnesses@.len() as int, smaller(raw@, candidate))
            &&& forall |i: int| 0 <= i < witnesses@.len() ==> #[trigger] row(data@, i) == witnesses@[i]
            &&& data@.skip(start(witnesses@.len() as int)) == payload(raw@, candidate)
            &&& data@.len() == start(witnesses@.len() as int) + payload(raw@, candidate).len()
        },
))]
pub(super) fn encode(
    masking: bool, epoch: u64, witnesses: &[Witness], raw: &[u8], candidate: Option<&[u8]>,
) -> Option<Vec<u8>> {
    let n = witnesses.len();
    if n > u32::MAX as usize || raw.len() > MAX_DECODED_RECORD_BYTES { return None; }
    let (tag, body, packed) = match candidate {
        Some(bytes) if raw.len() > 4 && bytes.len() < raw.len() - 4 => (PACKED, bytes, true),
        _ => (RAW, raw, false),
    };
    let body_len = if packed { body.len() + 4 } else { body.len() };
    if n > (isize::MAX as usize - 17 - body_len) / 24 { return None; }
    let mut data = Vec::with_capacity(17 + n * 24 + body_len);
    data.extend_from_slice(tag);
    data.push(if masking { 1 } else { 0 });
    data.extend_from_slice(&big_endian::encode(epoch));
    data.extend_from_slice(&length(n as u32));
    #[cfg(verus_keep_ghost)]
    proof! {
        big_endian::value_bytes(epoch);
        big_endian::value_bytes32(n as u32);
        assert(data@.take(4) =~= tag@);
        assert(data@.subrange(5, 13) =~= big_endian::bytes(epoch));
        assert(data@.subrange(13, 17) =~= big_endian::bytes32(n as u32));
    };
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= n == witnesses@.len(),
            data@.len() == start(i as int),
            data@.take(4) == tag@,
            data@[4] == mask_byte(masking),
            big_endian::value(data@.subrange(5, 13)) == epoch,
            count(data@) == n,
            forall |j: int| 0 <= j < i ==> #[trigger] row(data@, j) == witnesses@[j],
        decreases n - i,
    ))]
    while i < n {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost prior = data@; }
        let witness = witnesses[i];
        data.extend_from_slice(&big_endian::encode(witness.0));
        data.extend_from_slice(&big_endian::encode(witness.1 as u64));
        data.extend_from_slice(&big_endian::encode(witness.2 as u64));
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(data@.take(prior.len() as int) =~= prior);
            keep_prefix(prior, data@, i as int);
            last_row(prior, i as int, witness);
        };
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost prefix = data@; }
    if packed { data.extend_from_slice(&length(raw.len() as u32)); }
    data.extend_from_slice(body);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(data@.take(prefix.len() as int) =~= prefix);
        keep_prefix(prefix, data@, n as int);
        assert(data@.skip(start(n as int)) =~= payload(raw@, candidate));
    };
    Some(data)
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) type Restore<T> = spec_fn(Witness) -> Option<T>;

pub(super) open spec fn restores_as<T, F: Fn(Witness) -> Option<T>>(restore: F, project: Restore<T>) -> bool {
    forall |w: Witness, v: Option<T>| #[trigger] restore.ensures((w,), v) ==> v == project(w)
}

pub(super) open spec fn can_store<T>(n: int) -> bool {
    let width = vstd::layout::size_of::<T>() as int;
    width == 0 || n <= isize::MAX as int / width
}

pub(super) open spec fn readable<T>(data: Seq<u8>, restore: Restore<T>) -> bool {
    &&& data.len() >= 17
    &&& data.take(4) == RAW@ || data.take(4) == PACKED@
    &&& marked(data)
    &&& start(count(data)) <= data.len()
    &&& can_store::<T>(count(data))
    &&& forall |i: int| 0 <= i < count(data) ==> #[trigger] restore(row(data, i)) is Some
}

pub(super) open spec fn bounded(data: Seq<u8>) -> bool {
    let payload = data.skip(start(count(data)));
    data.take(4) == RAW@ || (payload.len() >= 4 && 0 < big_endian::value32(payload) <= MAX_DECODED_RECORD_BYTES)
}

spec fn describes(data: Seq<u8>, frame: Frame) -> bool {
    let payload = data.skip(start(count(data)));
    match frame {
        Frame::Plain(body) => data.take(4) == RAW@ && body@ == payload,
        Frame::Compressed { bytes, length } => data.take(4) == PACKED@
            && length == big_endian::value32(payload) && bytes@ == payload.skip(4),
    }
}

proof fn field(data: Seq<u8>, p: int, n: u64)
    requires 0 <= p, p + 8 <= data.len(), n == big_endian::value(data.skip(p)),
    ensures n == big_endian::value(data.subrange(p, p + 8)),
{
    big_endian::bytes_value(data.skip(p));
    big_endian::value_bytes(n);
    assert(data.skip(p).take(8) =~= data.subrange(p, p + 8));
}
}

/// Choose the representation using only the entry tag. A length word
/// is meaningful only on the compressed branch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == (plain || (rest@.len() >= 4 &&
        0 < big_endian::value32(rest@) <= MAX_DECODED_RECORD_BYTES)),
    out matches Some(Frame::Plain(bytes)) ==> plain && bytes@ == rest@,
    out matches Some(Frame::Compressed { bytes, length }) ==>
        !plain && length == big_endian::value32(rest@) && bytes@ == rest@.skip(4),
))]
fn select_frame(plain: bool, rest: &[u8]) -> Option<Frame<'_>> {
    if plain { return Some(Frame::Plain(rest)); }
    let (size, bytes) = split_length(rest)?;
    let length = size as usize;
    if length == 0 || length > MAX_DECODED_RECORD_BYTES { return None; }
    Some(Frame::Compressed { bytes, length })
}

#[cfg_attr(verus_keep_ghost, verifier::spinoff_prover)]
#[cfg_attr(verus_keep_ghost, verifier::rlimit(5))]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall |w: Witness| #[trigger] restore.requires((w,)),
        exists |project: Restore<T>| #[trigger] restores_as(restore, project),
    ensures forall |project: Restore<T>| #[trigger] restores_as(restore, project) ==> {
        &&& (out is Ok) == (readable(data@, project) && bounded(data@))
        &&& (out == Err(Issue::Entry)) == !readable(data@, project)
        &&& (out == Err(Issue::Compression)) == (readable(data@, project) && !bounded(data@))
        &&& out matches Ok((masking, epoch, items, frame)) ==> {
            &&& data@.len() >= 17
            &&& data@[4] == mask_byte(masking)
            &&& epoch == big_endian::value(data@.subrange(5, 13))
            &&& items@.len() == count(data@)
            &&& forall |i: int| 0 <= i < items@.len() ==> project(row(data@, i)) == Some(#[trigger] items@[i])
            &&& describes(data@, frame)
        }
    },
))]
fn split<'a, T, F: Fn(Witness) -> Option<T>>(
    data: &'a [u8], restore: F,
) -> Result<(bool, u64, Vec<T>, Frame<'a>), Issue> {
    if data.len() < 17 { return Err(Issue::Entry); }
    let plain = data.starts_with(RAW);
    if !plain && !data.starts_with(PACKED) { return Err(Issue::Entry); }
    let masking = match data[4] {
        0 => false,
        1 => true,
        _ => return Err(Issue::Entry),
    };
    let Some((epoch, rest)) = big_endian::split(&data[5..]) else { return Err(Issue::Entry) };
    let Some((declared, mut rest)) = split_length(rest) else { return Err(Issue::Entry) };
    #[cfg(verus_keep_ghost)]
    proof! {
        field(data@, 5, epoch);
        assert(data@.skip(5).skip(8) =~= data@.skip(13));
        big_endian::bytes_value32(data@.skip(13));
        big_endian::value_bytes32(declared);
        assert(data@.skip(13).take(4) =~= data@.subrange(13, 17));
        assert(rest@ =~= data@.skip(17));
        if plain { assert(data@.take(4) =~= RAW@); }
        else { assert(data@.take(4) =~= PACKED@); assert(PACKED@[2] != RAW@[2]); }
    };
    let n = declared as usize;
    let width = std::mem::size_of::<T>();
    if n > rest.len() / 24 || (width != 0 && n > isize::MAX as usize / width) { return Err(Issue::Entry); }
    let mut items = Vec::with_capacity(n);
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            data@.len() >= 17,
            data@[4] == mask_byte(masking),
            data@.take(4) == RAW@ || data@.take(4) == PACKED@,
            items@.len() <= n == count(data@),
            start(n as int) <= data@.len(),
            rest@ == data@.skip(start(items@.len() as int)),
            forall |w: Witness| #[trigger] restore.requires((w,)),
            forall |project: Restore<T>| #[trigger] restores_as(restore, project) ==>
                forall |i: int| 0 <= i < items@.len() ==> project(row(data@, i)) == Some(#[trigger] items@[i]),
        decreases n - items@.len(),
    ))]
    while items.len() < n {
        let Some((at, lo_bytes)) = big_endian::split(rest) else { return Err(Issue::Entry) };
        let Some((lo, hi_bytes)) = big_endian::split(lo_bytes) else { return Err(Issue::Entry) };
        let Some((hi, next)) = big_endian::split(hi_bytes) else { return Err(Issue::Entry) };
        let item = restore((at, lo as i64, hi as i64));
        #[cfg(verus_keep_ghost)]
        proof! {
            let i = items@.len() as int;
            let p = start(i);
            assert(next@ =~= data@.skip(p + 24));
            assert(row(data@, i) == (at, lo as i64, hi as i64)) by {
                assert(lo_bytes@ =~= data@.skip(p + 8));
                assert(hi_bytes@ =~= data@.skip(p + 16));
                field(data@, p, at);
                field(data@, p + 8, lo);
                field(data@, p + 16, hi);
            }
            assert(restore.ensures((row(data@, i),), item));
            assert forall |project: Restore<T>| #[trigger] restores_as(restore, project) implies
                item == project(row(data@, i)) by {}
        };
        let Some(item) = item else { return Err(Issue::Entry) };
        items.push(item);
        rest = next;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall |project: Restore<T>| #[trigger] restores_as(restore, project) implies readable(data@, project) by {
            assert forall |i: int| 0 <= i < n implies #[trigger] project(row(data@, i)) is Some by {
                assert(project(row(data@, i)) == Some(items@[i]));
            }
        }
    };
    let Some(frame) = select_frame(plain, rest) else { return Err(Issue::Compression) };
    Ok((masking, epoch, items, frame))
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) type Inflate = spec_fn(Seq<u8>, usize) -> Option<Vec<u8>>;

pub(super) open spec fn inflates_as<F: Fn(&[u8], usize) -> Option<Vec<u8>>>(inflate: F, expand: Inflate) -> bool {
    forall |bytes: &[u8], n: usize, v: Option<Vec<u8>>|
        #[trigger] inflate.ensures((bytes, n), v) ==> v == expand(bytes@, n)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall |bytes: &[u8], n: usize| #[trigger] inflate.requires((bytes, n)),
        exists |project: Inflate| #[trigger] inflates_as(inflate, project),
    ensures forall |project: Inflate| #[trigger] inflates_as(inflate, project) ==> match frame {
        Frame::Plain(bytes) => out matches Some(body) && body@ == bytes@,
        Frame::Compressed { bytes, length } => out == match project(bytes@, length) {
            Some(body) => if body@.len() == length { Some(body) } else { None },
            None => None,
        },
    },
))]
fn unpack<F: Fn(&[u8], usize) -> Option<Vec<u8>>>(frame: Frame<'_>, inflate: F) -> Option<Vec<u8>> {
    match frame {
        Frame::Plain(bytes) => {
            let mut body = Vec::with_capacity(bytes.len());
            body.extend_from_slice(bytes);
            Some(body)
        }
        Frame::Compressed { bytes, length } => {
            let body = inflate(bytes, length)?;
            if body.len() != length { return None; }
            Some(body)
        }
    }
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn record(data: Seq<u8>, expand: Inflate) -> Option<Seq<u8>> {
    let payload = data.skip(start(count(data)));
    if data.take(4) == RAW@ {
        Some(payload)
    } else if bounded(data) {
        let n = big_endian::value32(payload) as usize;
        match expand(payload.skip(4), n) {
            Some(bytes) => if bytes@.len() == n { Some(bytes@) } else { None },
            None => None,
        }
    } else {
        None
    }
}
}

/// An entry error precedes any body error. Return the original wire order of the restored witnesses.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall |w: Witness| #[trigger] restore.requires((w,)),
        exists |project: Restore<T>| #[trigger] restores_as(restore, project),
        forall |bytes: &[u8], n: usize| #[trigger] inflate.requires((bytes, n)),
        exists |expand: Inflate| #[trigger] inflates_as(inflate, expand),
    ensures forall |project: Restore<T>, expand: Inflate|
        #![trigger restores_as(restore, project), inflates_as(inflate, expand)]
        restores_as(restore, project) && inflates_as(inflate, expand) ==> {
            &&& (out is Ok) == (readable(data@, project) && record(data@, expand) is Some)
            &&& (out == Err(Issue::Entry)) == !readable(data@, project)
            &&& (out == Err(Issue::Compression)) == (readable(data@, project) && record(data@, expand) is None)
            &&& out matches Ok((masking, epoch, items, bytes)) ==> {
                &&& data@[4] == mask_byte(masking)
                &&& epoch == big_endian::value(data@.subrange(5, 13))
                &&& items@.len() == count(data@)
                &&& forall |i: int| 0 <= i < items@.len() ==> project(row(data@, i)) == Some(#[trigger] items@[i])
                &&& record(data@, expand) == Some(bytes@)
            }
        },
))]
pub(super) fn decode<T, F: Fn(Witness) -> Option<T>, G: Fn(&[u8], usize) -> Option<Vec<u8>>>(
    data: &[u8], restore: F, inflate: G,
) -> Result<(bool, u64, Vec<T>, Vec<u8>), Issue> {
    let (masking, epoch, items, frame) = split(data, restore)?;
    let body = unpack(frame, inflate);
    let Some(bytes) = body else { return Err(Issue::Compression); };
    Ok((masking, epoch, items, bytes))
}
