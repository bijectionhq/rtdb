//! A claim stores its parked base once. Only a private edit adds
//! a second head. The discriminator and exact base length keep a
//! truncated edit from being interpreted as an untouched claim.

#![allow(unexpected_cfgs)]

use super::revision;
use crate::head_word as big_endian;
use logkeeper_contract::BatchSeal;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) const RESTORE_TAG: &[u8; revision::PREFIX - 1] = b"rtdb/head-pending/v1";
pub(super) const CLAIM: u8 = 0;
pub(super) const EDIT: u8 = 1;
const HEADER_SIZE: usize = 16;
// Metadata preceding the base and working byte strings.
const FIXED: usize = 21 + HEADER_SIZE + 32 + 8 + 4;

#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) struct PendingRestore<'a> {
    pub(super) retry: [u8; 32],
    pub(super) predecessor_epoch: u64,
    pub(super) base: &'a [u8],
    pub(super) working: &'a [u8],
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

proof fn length_width(n: u32)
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

pub(super) open spec fn size(base: Seq<u8>, working: Seq<u8>) -> int {
    81 + base.len() + (if working == base { 0int } else { working.len() as int })
}

pub(super) open spec fn representable(base: Seq<u8>, working: Seq<u8>) -> bool {
    0 < base.len() <= u32::MAX && 0 < working.len() && size(base, working) <= isize::MAX
}

#[verifier::opaque]
pub(super) open spec fn frame(
    write: Seq<u8>, retry: Seq<u8>, epoch: u64, base: Seq<u8>, working: Seq<u8>,
) -> Seq<u8> {
    let tag = RESTORE_TAG@ + seq![if working == base { CLAIM } else { EDIT }];
    let tail = if working == base { Seq::empty() } else { working };
    tag + write + retry + big_endian::bytes(epoch) + width(base.len() as u32) + base + tail
}

pub(super) open spec fn claimed(raw: Seq<u8>) -> bool {
    raw.len() >= 21 && raw[20] == CLAIM
}

pub(super) open spec fn wrapped(raw: Seq<u8>) -> bool {
    raw.len() >= 20 && raw.take(20) == RESTORE_TAG@
}

pub(super) open spec fn original(raw: Seq<u8>) -> Seq<u8> {
    raw.skip(81).take(length(raw.skip(77)) as int)
}

pub(super) open spec fn current(raw: Seq<u8>) -> Seq<u8> {
    if claimed(raw) { original(raw) } else { raw.skip(81).skip(length(raw.skip(77)) as int) }
}

pub(super) open spec fn fits(raw: Seq<u8>) -> bool {
    &&& raw.len() >= 81 && wrapped(raw)
    &&& length(raw.skip(77)) > 0
    &&& if claimed(raw) {
        81 + length(raw.skip(77)) == raw.len()
    } else {
        raw[20] == EDIT && 81 + length(raw.skip(77)) < raw.len() && original(raw) != current(raw)
    }
}

pub(super) proof fn same_prefix(x: Seq<u8>, y: Seq<u8>)
    requires x.len() >= 21, y.len() >= 21, x.take(21) == y.take(21),
    ensures wrapped(x) == wrapped(y), claimed(x) == claimed(y),
{
    assert(x.take(21).take(20) =~= x.take(20));
    assert(y.take(21).take(20) =~= y.take(20));
    assert(x.take(21)[20] == x[20] && y.take(21)[20] == y[20]);
}

pub(super) proof fn recover(
    write: Seq<u8>, retry: Seq<u8>, epoch: u64, base: Seq<u8>, working: Seq<u8>,
)
    requires write.len() == 16, retry.len() == 32, 0 < base.len() <= u32::MAX, 0 < working.len(),
    ensures ({
        let raw = frame(write, retry, epoch, base, working);
        &&& wrapped(raw)
        &&& fits(raw)
        &&& raw.len() == size(base, working)
        &&& claimed(raw) == (base == working)
        &&& base == working ==> raw.skip(81) == base
        &&& raw.subrange(21, 37) == write
        &&& raw.subrange(37, 69) == retry
        &&& big_endian::value(raw.skip(69)) == epoch
        &&& original(raw) == base
        &&& current(raw) == working
    }),
{
    reveal(frame);
    let raw = frame(write, retry, epoch, base, working);
    big_endian::value_bytes(epoch);
    length_width(base.len() as u32);
    assert(raw.take(20) =~= RESTORE_TAG@);
    assert(raw[20] == if base == working { CLAIM } else { EDIT });
    assert(raw.subrange(21, 37) =~= write);
    assert(raw.subrange(37, 69) =~= retry);
    assert(raw.skip(69).take(8) =~= big_endian::bytes(epoch));
    assert(raw.skip(77).take(4) =~= width(base.len() as u32));
    assert(length(raw.skip(77)) == base.len());
    assert(raw.skip(81).take(base.len() as int) =~= base);
    if base != working {
        assert(raw.skip(81).skip(base.len() as int) =~= working);
    } else {
        assert(raw.skip(81) =~= base);
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == wrapped(bytes@),
))]
pub(super) fn marked(bytes: &[u8]) -> bool {
    let yes = bytes.starts_with(RESTORE_TAG);
    #[cfg(verus_keep_ghost)]
    proof! {
        if yes { assert(bytes@.take(20) =~= RESTORE_TAG@); }
        if wrapped(bytes@) {
            assert forall|i: int| 0 <= i < RESTORE_TAG@.len() implies bytes@[i] == RESTORE_TAG@[i] by {
                assert(bytes@.take(20)[i] == bytes@[i]);
            };
        }
    }
    yes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> bytes@.len() >= 4,
        out matches Some((n, rest)) ==> n == length(bytes@) && rest@ == bytes@.skip(4)
            && bytes@ == width(n) + rest@,
))]
fn split_length(bytes: &[u8]) -> Option<(u32, &[u8])> {
    if bytes.len() < 4 { return None; }
    let n = (bytes[0] as u32) << 24 | (bytes[1] as u32) << 16
        | (bytes[2] as u32) << 8 | bytes[3] as u32;
    #[cfg(verus_keep_ghost)]
    proof! { width_length(bytes@); };
    Some((n, &bytes[4..]))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> representable(pending.base@, pending.working@),
        out matches Some(bytes) ==> bytes@ == frame(
            write@, pending.retry@, pending.predecessor_epoch, pending.base@, pending.working@,
        ) && bytes@.len() == size(pending.base@, pending.working@),
))]
pub(super) fn encode(write: [u8; HEADER_SIZE], pending: &PendingRestore<'_>) -> Option<Vec<u8>> {
    if pending.base.is_empty() || pending.working.is_empty() || pending.base.len() > u32::MAX as usize {
        return None;
    }
    let claim = untouched(pending);
    let extra = if claim { 0 } else { pending.working.len() };
    let size = FIXED.checked_add(pending.base.len())?.checked_add(extra)?;
    if size > isize::MAX as usize { return None; }
    let n = pending.base.len() as u32;
    let length = [(n >> 24) as u8, (n >> 16) as u8, (n >> 8) as u8, n as u8];
    #[cfg(verus_keep_ghost)]
    proof! { reveal(frame); assert(length@ =~= width(n)); };
    let mut bytes = Vec::with_capacity(size);
    bytes.extend_from_slice(RESTORE_TAG);
    bytes.push(if claim { CLAIM } else { EDIT });
    bytes.extend_from_slice(&write);
    bytes.extend_from_slice(&pending.retry);
    bytes.extend_from_slice(&big_endian::encode(pending.predecessor_epoch));
    bytes.extend_from_slice(&length);
    bytes.extend_from_slice(pending.base);
    if !claim { bytes.extend_from_slice(pending.working); }
    Some(bytes)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> fits(bytes@),
        out matches Some(pending) ==> bytes@ == frame(bytes@.subrange(21, 37),
            pending.retry@, pending.predecessor_epoch, pending.base@, pending.working@),
        out matches Some(pending) ==> pending.retry@ == bytes@.subrange(37, 69)
            && pending.predecessor_epoch == big_endian::value(bytes@.skip(69))
            && pending.base@ == original(bytes@)
            && pending.working@ == current(bytes@)
            && claimed(bytes@) == (pending.base@ == pending.working@),
))]
pub(super) fn decode(bytes: &[u8]) -> Option<PendingRestore<'_>> {
    if !marked(bytes) || bytes.len() < FIXED { return None; }
    let offset = RESTORE_TAG.len() + 1 + HEADER_SIZE;
    let mut retry = [0u8; 32];
    retry.copy_from_slice(&bytes[offset..offset + 32]);
    let (predecessor_epoch, rest) = big_endian::split(&bytes[offset + 32..])?;
    let (length, rest) = split_length(rest)?;
    let (base, tail) = rest.split_at_checked(length as usize)?;
    if base.is_empty() { return None; }
    let working = if bytes[20] == CLAIM {
        if !tail.is_empty() { return None; }
        base
    } else {
        if bytes[20] != EDIT || tail.is_empty() { return None; }
        tail
    };
    let pending = PendingRestore { retry, predecessor_epoch, base, working };
    #[cfg(verus_keep_ghost)]
    proof! {
        reveal(frame);
        assert(rest@ =~= bytes@.skip(81));
        assert(length == self::length(bytes@.skip(77)));
        assert(base@ == original(bytes@));
        assert(working@ == current(bytes@));
        assert(claimed(bytes@) == (bytes[20] == CLAIM));
    }
    if bytes[20] == EDIT && untouched(&pending) { return None; }
    Some(pending)
}

/// A private object has two evidence views. Neither is the public
/// value matched by the tag. A malformed wrapper is never public.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> !wrapped(bytes@) || fits(bytes@),
        out matches Some((_, None)) <==> !wrapped(bytes@),
        out matches Some((selected, None)) ==> selected@ == bytes@,
        out matches Some((selected, Some(pending))) ==> fits(bytes@)
            && bytes@.subrange(37, 69) == pending.retry@
            && big_endian::value(bytes@.skip(69)) == pending.predecessor_epoch
            && pending.base@ == original(bytes@)
            && pending.working@ == current(bytes@)
            && selected@ == if base { pending.base@ } else { pending.working@ },
))]
pub(super) fn select(bytes: &[u8], base: bool) -> Option<(&[u8], Option<PendingRestore<'_>>)> {
    if !marked(bytes) { return Some((bytes, None)); }
    let pending = decode(bytes)?;
    let selected = if base { pending.base } else { pending.working };
    Some((selected, Some(pending)))
}

pub(super) const TURN: usize = 32 + 8 + HEADER_SIZE;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn ticket(retry: Seq<u8>, epoch: u64, base: Seq<u8>) -> Seq<u8>
    recommends base.len() >= 37,
{
    retry + big_endian::bytes(epoch) + base.subrange(21, 37)
}

pub(super) open spec fn matches_turn(held: PendingRestore<'_>, input: Seq<u8>) -> bool {
    held.base@.len() >= 37
        && input == ticket(held.retry@, held.predecessor_epoch, held.base@)
}
}

/// The base revision identifies this reservation across recovery and
/// private rolls. The outer revision changes on each working edit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> pending.base@.len() >= 37,
        out matches Some(input) ==> matches_turn(*pending, input@),
))]
pub(super) fn issue(pending: &PendingRestore<'_>) -> Option<[u8; TURN]> {
    let start = RESTORE_TAG.len() + 1;
    let end = start + HEADER_SIZE;
    if pending.base.len() < end { return None; }
    let mut input = [0u8; TURN];
    input[..32].copy_from_slice(&pending.retry);
    input[32..40].copy_from_slice(&big_endian::encode(pending.predecessor_epoch));
    input[40..].copy_from_slice(&pending.base[start..end]);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(input@ =~= ticket(pending.retry@, pending.predecessor_epoch, pending.base@));
    }
    Some(input)
}

/// Public reads have no turn. A private seal or read must hold the
/// exact captured turn. Cancellation closes access in both directions.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match (held, requested) {
        (None, None) => true,
        (Some(pending), Some(input)) => same_database && matches_turn(*pending, input@),
        _ => false,
    },
))]
pub(super) fn owns(
    held: Option<&PendingRestore<'_>>, requested: Option<&[u8]>, same_database: bool,
) -> bool {
    match (held, requested) {
        (None, None) => true,
        (Some(pending), Some(input)) if same_database => {
            let Some(turn) = issue(pending) else { return false; };
            let equal = input == &turn[..];
            #[cfg(verus_keep_ghost)]
            proof! {
                if equal { assert(input@ =~= turn@); }
                if input@ == turn@ { assert(equal); }
            }
            equal
        }
        _ => false,
    }
}

/// A private append is either an ordinary dependency stamp or a
/// masking restore. Both add exactly one physical position. The
/// parked image determines which evidence is required.
#[derive(Clone, Copy)]
pub(super) struct Parked {
    pub version: u64,
    pub through: u64,
    pub masking: u64,
    pub chain: [u8; 32],
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn singleton_at(
    through: u64, chain: [u8; 32], first: u64, batch: BatchSeal,
) -> bool {
    &&& first == through && through < u64::MAX
    &&& batch.previous_last.0 + 1 == through && batch.last.0 == through
    &&& batch.chain@ == chain@
}

pub(super) open spec fn publishable(
    base: Parked, next: Parked, predecessor: u64, writer: u64, seal: u64, marker: Option<(u64, u64, &BatchSeal)>,
) -> bool {
    &&& 0 < predecessor <= base.version
    &&& writer == base.version + 1
    &&& writer < next.version && next.version == seal
    &&& base.masking <= base.through
    &&& next.through == base.through + 1 && next.through < u64::MAX
    &&& match marker {
        None => next.masking == base.masking,
        Some((at, first, batch)) => {
            &&& next.masking == next.through && at == next.through
            &&& singleton_at(next.through, next.chain, first, *batch)
        },
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (0 < epoch <= version),
))]
fn bounded_epoch(epoch: u64, version: u64) -> bool {
    epoch > 0 && epoch <= version
}

/// A fresh claim needs four comparisons with the outer register.
/// Claim and exposure keep the working version, wake and Park advance it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (
        raw@.len() >= 37 && revision::number(raw@) + 4 <= u128::MAX
            && version + 2 <= u64::MAX && through + 1 < u64::MAX
    ),
))]
pub(super) fn claim_room(raw: &[u8], version: u64, through: u64) -> bool {
    wake_room(version, through) && revision::room(raw, 4)
}

/// Every writer, including a replacement, leaves space for Park and
/// exposure. A Park itself only needs one further comparison.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (
        raw@.len() >= 37
            && revision::number(raw@) + (if park is Some { 2int } else { 3int }) <= u128::MAX
    ),
))]
pub(super) fn seal_room(raw: &[u8], park: Option<(u64, u64)>) -> bool {
    revision::room(raw, if park.is_some() { 2 } else { 3 })
}

/// A new segment must start strictly below Logkeeper's final position.
/// A hot version and a later parking version must still be available.
/// The final representable head version may be parked.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (version + 2 <= u64::MAX && through + 1 < u64::MAX),
))]
pub(super) fn wake_room(version: u64, through: u64) -> bool {
    version.checked_add(2).is_some() && through < u64::MAX - 1
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn can_stage(
    pending: PendingRestore<'_>, base: Parked, version: u64, epoch: u64,
    hot: Option<(u64, u64)>, park: Option<(u64, u64)>,
) -> bool {
    &&& 0 < pending.predecessor_epoch <= base.version
    &&& base.masking <= base.through && base.through + 1 < u64::MAX
    &&& version < u64::MAX
    &&& match hot {
        None => {
            &&& pending.base@ == pending.working@
            &&& version == base.version && epoch == pending.predecessor_epoch
        },
        Some((first, masking)) => {
            &&& base.version < version && epoch == base.version + 1
            &&& first == base.through + 1 && masking == base.masking
        },
    }
    &&& match park {
        None => version + 2 <= u64::MAX,
        Some((through, masking)) => {
            &&& hot is Some
            &&& through == base.through + 1
            &&& masking == base.masking || masking == through
        },
    }
}
}

/// A private working head can wake, replace an empty writer, or
/// park the singleton. The first cold image must still be the entire
/// claimed base. A later cold image is ready for publication only.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> can_stage(*pending, base, version, epoch, hot, park),
        out matches Some(writer) ==> writer == base.version + 1 && writer <= version + 1,
))]
pub(super) fn staging_epoch(
    pending: &PendingRestore<'_>, base: Parked, version: u64, epoch: u64,
    hot: Option<(u64, u64)>, park: Option<(u64, u64)>,
) -> Option<u64> {
    let writer = base.version.checked_add(1)?;
    let at = base.through.checked_add(1)?;
    if !bounded_epoch(pending.predecessor_epoch, base.version)
        || base.masking > base.through || version == u64::MAX || at == u64::MAX
    {
        return None;
    }
    match hot {
        None => {
            if version != base.version || epoch != pending.predecessor_epoch || !untouched(pending) {
                return None;
            }
        }
        Some((first, masking)) => {
            if version < writer || epoch != writer || first != at || masking != base.masking {
                return None;
            }
        }
    }
    match park {
        None if wake_room(version, base.through) => Some(writer),
        Some((through, masking)) if hot.is_some() && through == at
            && (masking == base.masking || masking == at) => Some(writer),
        _ => None,
    }
}

/// A replacement hot writer must still begin at the same position.
/// A writer that has already appended can therefore only park.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (
        first_or_through == base.through + 1 && first_or_through < u64::MAX
        && match park {
            None => hot && masking == base.masking,
            Some((end, mask)) => !hot && end == first_or_through && mask == masking,
        }
    ),
))]
pub(super) fn installed(
    base: Parked, park: Option<(u64, u64)>, hot: bool, first_or_through: u64, masking: u64,
) -> bool {
    if base.through.checked_add(1) != Some(first_or_through) || first_or_through == u64::MAX { return false; }
    match park {
        None => hot && masking == base.masking,
        Some((end, mask)) => !hot && end == first_or_through && mask == masking,
    }
}

/// A birth and a rewind use the same one-position batch check.
/// The batch starts a new segment, so its initial chain is specific
/// to the segment rather than the previous parked image.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == singleton_at(through, chain, first, *batch),
))]
fn singleton(through: u64, chain: [u8; 32], first: u64, batch: &BatchSeal) -> bool {
    if first != through || through == u64::MAX || batch.previous_last.0.checked_add(1) != Some(through)
        || batch.last.0 != through || batch.chain != chain
    {
        return false;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(batch.chain@ =~= chain@); }
    true
}

/// Only a stamp can also be the database's first frame.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (
        masking == inherited && masking < through && cut_digest == Some(frame)
        && singleton_at(through, chain, first, *batch)
    ),
))]
pub(super) fn birth_stamp(
    through: u64, chain: [u8; 32], masking: u64, cut_digest: Option<[u8; 32]>,
    first: u64, inherited: u64, frame: [u8; 32], batch: &BatchSeal,
) -> bool {
    if masking != inherited || masking >= through { return false; }
    let Some(digest) = cut_digest else { return false; };
    if digest != frame { return false; }
    #[cfg(verus_keep_ghost)]
    proof! { assert(digest@ =~= frame@); assert(digest =~= frame); }
    singleton(through, chain, first, batch)
}

/// A dependency stamp retains the old serving epoch. A restore
/// installs the writer epoch of its first private seal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> publishable(base, next, predecessor, writer, seal, marker),
        out matches Some(epoch) ==> {
            &&& (epoch == predecessor) == (next.masking == base.masking)
            &&& (epoch == writer) == (next.masking == next.through)
            &&& epoch == if marker is Some { writer } else { predecessor }
        },
))]
pub(super) fn serving_epoch(
    base: Parked, next: Parked, predecessor: u64, writer: u64, seal: u64, marker: Option<(u64, u64, &BatchSeal)>,
) -> Option<u64> {
    if !bounded_epoch(predecessor, base.version)
        || base.version.checked_add(1) != Some(writer) || next.version <= writer || next.version != seal
        || base.masking > base.through || base.through.checked_add(1) != Some(next.through) || next.through == u64::MAX
    {
        return None;
    }
    match marker {
        None if next.masking == base.masking => Some(predecessor),
        Some((at, first, batch)) if next.masking == next.through && at == next.through
            && singleton(next.through, next.chain, first, batch) => Some(writer),
        _ => None,
    }
}

/// The parked base bounds the recorded predecessor epoch. Admission
/// separately checks which turn selected it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_owner && cold && 0 < epoch <= version),
))]
pub(super) fn basis(same_owner: bool, cold: bool, epoch: u64, version: u64) -> bool {
    same_owner && cold && bounded_epoch(epoch, version)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (end as int + 1 == base),
))]
pub(crate) fn empty(base: u64, end: u64) -> bool {
    end.checked_add(1) == Some(base)
}

/// A retry can install a different private segment at exactly the
/// same base. A fence covers only the segment its quorum named.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (
        held.0 == fenced.0 && held.1 == fenced.1 && end as int + 1 == held.1
        && same_genesis && same_writer
    ),
))]
pub(super) fn cancels(
    held: (u128, u64), fenced: (u128, u64), end: u64,
    same_genesis: bool, same_writer: bool,
) -> bool {
    held.0 == fenced.0 && held.1 == fenced.1 && empty(fenced.1, end) && same_genesis && same_writer
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (pending.base@ == pending.working@),
))]
pub(super) fn untouched(pending: &PendingRestore<'_>) -> bool {
    let unchanged = pending.base == pending.working;
    #[cfg(verus_keep_ghost)]
    proof! {
        if unchanged { assert(pending.base@ =~= pending.working@); }
        if pending.base@ == pending.working@ {
            assert(unchanged);
        }
    }
    unchanged
}

/// Releasing without a fence is permitted only while the working head
/// is byte-for-byte identical to its parked base.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> fits(bytes@) && original(bytes@) == current(bytes@),
        out matches Some(base) ==> base@ == original(bytes@),
))]
pub(super) fn unstarted(bytes: &[u8]) -> Option<&[u8]> {
    let pending = decode(bytes)?;
    let unchanged = bytes[20] == CLAIM;
    if unchanged { Some(pending.base) } else { None }
}

/// A parked head has no appender. A hot head is usable for capture
/// only after the eraser has itself checked a quorum fence.
#[derive(Clone, Copy)]
pub(crate) enum RestoreObservation {
    Parked(u64),
    Fenced { first: u64, end: u64 },
}

/// Both possible singleton outcomes retain precisely the original base
/// as the source of the eraser's history.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (match seen {
            RestoreObservation::Parked(at) => if unchanged {
                at == through
            } else {
                at == through + 1 && at < u64::MAX
            },
            RestoreObservation::Fenced { first, end } => {
                !unchanged && first == through + 1 && first < u64::MAX
                    && (end == through || end == first)
            },
        }),
        out matches Some(selected) ==> selected == base,
))]
pub(crate) fn capture<T>(
    base: T, through: u64, unchanged: bool, seen: RestoreObservation,
) -> Option<T> {
    let at = match seen {
        RestoreObservation::Parked(at) if unchanged => {
            return if at == through { Some(base) } else { None };
        }
        RestoreObservation::Parked(at) => at,
        RestoreObservation::Fenced { first, end } => {
            if unchanged || !(empty(first, end) || end == first) { return None; }
            first
        }
    };
    if at == u64::MAX || through.checked_add(1) != Some(at) { return None; }
    Some(base)
}
