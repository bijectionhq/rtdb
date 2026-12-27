//! A claim stores its parked base once. Only a private edit adds
//! a second head. The discriminator and exact base length keep a
//! truncated edit from being interpreted as an untouched claim.

#![allow(unexpected_cfgs)]

use super::{evidence::{append_field, split_epoch, split_length}, revision};
#[cfg(verus_keep_ghost)]
use super::evidence::encoded_epoch;
#[cfg(verus_keep_ghost)]
use crate::head_word as big_endian;
use logkeeper_contract::BatchSeal;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) const RESTORE_TAG: &[u8; revision::PREFIX - 1] = b"rtdb/head-pending/v2";
pub(super) const CLAIM: u8 = 0;
pub(super) const EDIT: u8 = 1;
const HEADER_SIZE: usize = 16;
// Metadata preceding the base and working byte strings.
const FIXED: usize = 21 + HEADER_SIZE + 32 + 4;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct PendingRestore<'a> {
    pub(super) retry: [u8; 32],
    pub(super) base: &'a [u8],
    pub(super) working: &'a [u8],
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn size(base: Seq<u8>, working: Seq<u8>) -> int {
    73 + base.len() + (if working == base { 0int } else { working.len() as int })
}

pub(super) open spec fn representable(base: Seq<u8>, working: Seq<u8>) -> bool {
    0 < base.len() <= u32::MAX && 0 < working.len() && size(base, working) <= isize::MAX
}

#[verifier::opaque]
pub(super) open spec fn frame(
    write: Seq<u8>, retry: Seq<u8>, base: Seq<u8>, working: Seq<u8>,
) -> Seq<u8> {
    let tag = RESTORE_TAG@ + seq![if working == base { CLAIM } else { EDIT }];
    let tail = if working == base { Seq::empty() } else { working };
    tag + write + retry + big_endian::bytes32(base.len() as u32) + base + tail
}

pub(super) open spec fn claimed(raw: Seq<u8>) -> bool {
    raw.len() >= 21 && raw[20] == CLAIM
}

pub(super) open spec fn wrapped(raw: Seq<u8>) -> bool {
    raw.len() >= 20 && raw.take(20) == RESTORE_TAG@
}

pub(super) open spec fn original(raw: Seq<u8>) -> Seq<u8> {
    raw.skip(73).take(big_endian::value32(raw.skip(69)) as int)
}

pub(super) open spec fn current(raw: Seq<u8>) -> Seq<u8> {
    if claimed(raw) { original(raw) } else { raw.skip(73).skip(big_endian::value32(raw.skip(69)) as int) }
}

pub(super) open spec fn fits(raw: Seq<u8>) -> bool {
    &&& raw.len() >= 73 && wrapped(raw)
    &&& big_endian::value32(raw.skip(69)) > 0
    &&& if claimed(raw) {
        73 + big_endian::value32(raw.skip(69)) == raw.len()
    } else {
        raw[20] == EDIT && 73 + big_endian::value32(raw.skip(69)) < raw.len() && original(raw) != current(raw)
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
    write: Seq<u8>, retry: Seq<u8>, base: Seq<u8>, working: Seq<u8>,
)
    requires write.len() == 16, retry.len() == 32, 0 < base.len() <= u32::MAX, 0 < working.len(),
    ensures ({
        let raw = frame(write, retry, base, working);
        &&& wrapped(raw)
        &&& fits(raw)
        &&& raw.len() == size(base, working)
        &&& claimed(raw) == (base == working)
        &&& base == working ==> raw.skip(73) == base
        &&& raw.subrange(21, 37) == write
        &&& raw.subrange(37, 69) == retry
        &&& original(raw) == base
        &&& current(raw) == working
    }),
{
    reveal(frame);
    let raw = frame(write, retry, base, working);
    big_endian::value_bytes32(base.len() as u32);
    assert(raw.take(20) =~= RESTORE_TAG@);
    assert(raw[20] == if base == working { CLAIM } else { EDIT });
    assert(raw.subrange(21, 37) =~= write);
    assert(raw.subrange(37, 69) =~= retry);
    assert(raw.skip(69).take(4) =~= big_endian::bytes32(base.len() as u32));
    assert(big_endian::value32(raw.skip(69)) == base.len());
    assert(raw.skip(73).take(base.len() as int) =~= base);
    if base != working {
        assert(raw.skip(73).skip(base.len() as int) =~= working);
    } else {
        assert(raw.skip(73) =~= base);
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == wrapped(bytes@),
))]
pub(super) fn marked(bytes: &[u8]) -> bool {
    super::evidence::starts(bytes, RESTORE_TAG)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> representable(pending.base@, pending.working@),
        out matches Some(bytes) ==> bytes@ == frame(
            write@, pending.retry@, pending.base@, pending.working@,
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
    #[cfg(verus_keep_ghost)]
    proof! { reveal(frame); };
    let mut bytes = Vec::with_capacity(size);
    bytes.extend_from_slice(RESTORE_TAG);
    bytes.push(if claim { CLAIM } else { EDIT });
    bytes.extend_from_slice(&write);
    bytes.extend_from_slice(&pending.retry);
    append_field(&mut bytes, pending.base);
    if !claim { bytes.extend_from_slice(pending.working); }
    Some(bytes)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> fits(bytes@),
        out matches Some(pending) ==> bytes@ == frame(bytes@.subrange(21, 37),
            pending.retry@, pending.base@, pending.working@),
        out matches Some(pending) ==> pending.retry@ == bytes@.subrange(37, 69)
            && pending.base@ == original(bytes@)
            && pending.working@ == current(bytes@)
            && claimed(bytes@) == (pending.base@ == pending.working@),
))]
pub(super) fn decode(bytes: &[u8]) -> Option<PendingRestore<'_>> {
    if !marked(bytes) || bytes.len() < FIXED { return None; }
    let offset = RESTORE_TAG.len() + 1 + HEADER_SIZE;
    let mut retry = [0u8; 32];
    retry.copy_from_slice(&bytes[offset..offset + 32]);
    let (length, rest) = split_length(&bytes[offset + 32..])?;
    let (base, tail) = rest.split_at_checked(length as usize)?;
    if base.is_empty() { return None; }
    let working = if bytes[20] == CLAIM {
        if !tail.is_empty() { return None; }
        base
    } else {
        if bytes[20] != EDIT || tail.is_empty() { return None; }
        tail
    };
    let pending = PendingRestore { retry, base, working };
    #[cfg(verus_keep_ghost)]
    proof! {
        reveal(frame);
        assert(rest@ =~= bytes@.skip(73));
        assert(length == big_endian::value32(bytes@.skip(69)));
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
pub(super) open spec fn prior(base: Seq<u8>) -> u64 {
    if base.len() < 45 { 0u64 } else { encoded_epoch(base) }
}

pub(super) open spec fn ticket(retry: Seq<u8>, base: Seq<u8>) -> Seq<u8>
    recommends base.len() >= 45,
{
    retry + base.subrange(37, 45) + base.subrange(21, 37)
}

pub(super) open spec fn matches_turn(held: PendingRestore<'_>, input: Seq<u8>) -> bool {
    prior(held.base@) != 0
        && input == ticket(held.retry@, held.base@)
}
}

/// The parked base is the only stored source of the predecessor epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> prior(pending.base@) != 0,
        out matches Some(epoch) ==> epoch == prior(pending.base@),
))]
pub(super) fn predecessor(pending: &PendingRestore<'_>) -> Option<u64> {
    let (epoch, _) = split_epoch(pending.base)?;
    Some(epoch)
}

/// A retry must match the epoch in the same bytes from which its
/// turn will be issued. An invalid base cannot match even epoch zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (pending.retry@ == retry@ && epoch > 0 && prior(pending.base@) == epoch),
))]
pub(super) fn resumes(pending: &PendingRestore<'_>, retry: &[u8], epoch: u64) -> bool {
    let same_retry = retry == &pending.retry[..];
    #[cfg(verus_keep_ghost)]
    proof! {
        if same_retry { assert(pending.retry@ =~= retry@); }
        if pending.retry@ == retry@ { assert(same_retry); }
    }
    if !same_retry { return false; }
    let Some(prior) = predecessor(pending) else { return false; };
    prior == epoch
}

/// The base revision identifies this reservation across recovery and
/// private rolls. The outer revision changes on each working edit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> prior(pending.base@) != 0,
        out matches Some(input) ==> matches_turn(*pending, input@),
))]
pub(super) fn issue(pending: &PendingRestore<'_>) -> Option<[u8; TURN]> {
    let start = RESTORE_TAG.len() + 1;
    let end = start + HEADER_SIZE;
    predecessor(pending)?;
    let mut input = [0u8; TURN];
    input[..32].copy_from_slice(&pending.retry);
    input[32..40].copy_from_slice(&pending.base[end..end + 8]);
    input[40..].copy_from_slice(&pending.base[start..end]);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(input@ =~= ticket(pending.retry@, pending.base@));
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

/// A park on a fence must carry the private input of this handle.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match supplied {
        Some(bytes) => same_database && issued@ == bytes@,
        None => false,
    },
))]
pub(super) fn park_input(same_database: bool, issued: &[u8], supplied: Option<&[u8]>) -> bool {
    let Some(bytes) = supplied else { return false; };
    let equal = issued == bytes;
    #[cfg(verus_keep_ghost)]
    proof! {
        if equal { assert(issued@ =~= bytes@); }
        if issued@ == bytes@ { assert(equal); }
    }
    same_database && equal
}

/// Validate a private seal before fencing only on the predecessor it names.
/// A later head must remain readable for settlement after a lost comparison.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (ending == Some(false) && observed == expected),
))]
// lean-link: seat_ownership = RTDB.System.PrivateRestore.checksSeal
pub(super) fn checks_seal(ending: Option<bool>, observed: u64, expected: u64) -> bool {
    matches!(ending, Some(false)) && observed == expected
}

/// After the ticket is checked, the caller must still name this precise working image.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (held@ == retry@ && working == expected && same_pool && same_head && same_annex),
))]
// lean-link: seat_ownership = RTDB.System.PrivateRestore.selectedImage
pub(super) fn selected_image(
    held: [u8; 32], retry: [u8; 32], working: u64, expected: u64,
    same_pool: bool, same_head: bool, same_annex: bool,
) -> bool {
    let (a, b) = (held.as_slice(), retry.as_slice());
    let same_retry = a == b;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(a@ =~= held@ && b@ =~= retry@);
        if same_retry { assert(held@ =~= retry@); }
        if held@ == retry@ { assert(same_retry); }
    }
    same_retry && working == expected && same_pool && same_head && same_annex
}

/// The input of a turn that ends the database at the parked base. It is the revision of the marked object that the turn was
/// read from, which no later object repeats. A [`TURN`] has another length, so neither passes for the other.
pub(super) const ENDING: usize = HEADER_SIZE;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> fits(bytes@),
        out matches Some(input) ==> input@ == bytes@.subrange(21, 37),
))]
pub(super) fn issue_end(bytes: &[u8]) -> Option<&[u8]> {
    decode(bytes)?;
    let start = RESTORE_TAG.len() + 1;
    Some(&bytes[start..start + ENDING])
}

/// Whether `bytes` is the marked object that `input` was issued for. The restore may have moved since then, and its next
/// step raised the revision.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (fits(bytes@) && input@ == bytes@.subrange(21, 37)),
))]
pub(super) fn ends(bytes: &[u8], input: &[u8]) -> bool {
    let Some(revision) = issue_end(bytes) else { return false; };
    let equal = input == revision;
    #[cfg(verus_keep_ghost)]
    proof! {
        if equal { assert(input@ =~= revision@); }
        if input@ == revision@ { assert(equal); }
    }
    equal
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
            && version + 3 <= u64::MAX && through + 1 < u64::MAX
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
/// The hot version, its Park and the database's End must still be
/// available: Logkeeper refuses a wake or a Park that leaves the head
/// open without the versions to end it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (version + 3 <= u64::MAX && through + 1 < u64::MAX),
))]
pub(super) fn wake_room(version: u64, through: u64) -> bool {
    version.checked_add(3).is_some() && through < u64::MAX - 1
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn can_stage(
    pending: PendingRestore<'_>, base: Parked, version: u64, epoch: u64,
    hot: Option<(u64, u64)>, park: Option<(u64, u64)>,
) -> bool {
    &&& 0 < prior(pending.base@) <= base.version
    &&& base.masking <= base.through && base.through + 1 < u64::MAX
    &&& version + 2 <= u64::MAX
    &&& match hot {
        None => {
            &&& pending.base@ == pending.working@
            &&& version == base.version && epoch == prior(pending.base@)
        },
        Some((first, masking)) => {
            &&& base.version < version && epoch == base.version + 1
            &&& first == base.through + 1 && masking == base.masking
        },
    }
    &&& match park {
        None => version + 3 <= u64::MAX,
        Some((through, masking)) => {
            &&& hot is Some
            &&& through == base.through + 1
            &&& masking == base.masking || masking == through
        },
    }
}
}

/// Every writer of one private restore uses the first version after its parked base.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if base < u64::MAX { Some((base as int + 1) as u64) } else { None },
))]
// lean-link: seat_ownership = RTDB.Log.RecordedEpochs.nextWriter
pub(crate) fn next_writer(base: u64) -> Option<u64> {
    base.checked_add(1)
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
    let writer = next_writer(base.version)?;
    let at = base.through.checked_add(1)?;
    let prior = predecessor(pending)?;
    if !bounded_epoch(prior, base.version)
        || base.masking > base.through || version > u64::MAX - 2 || at == u64::MAX
    {
        return None;
    }
    match hot {
        None => {
            if version != base.version || epoch != prior || !untouched(pending) {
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
        || next_writer(base.version) != Some(writer) || next.version <= writer || next.version != seal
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

/// What a quorum fence of a restore's private segment decides about the
/// attempt that reserved it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RestoreEnd {
    /// No record is there, and the fence lets none in later.
    Empty,
    /// The segment holds the one restore record.
    Recorded,
}

/// The rule for every attempt that may have stopped before its append,
/// in this writer or in one that crashed. The pending mark has the same
/// bytes on both sides of the append, so only a fence can answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Some(RestoreEnd::Empty) <==> end as int + 1 == first,
        out == Some(RestoreEnd::Recorded) <==> end == first,
))]
pub(crate) fn settled(first: u64, end: u64) -> Option<RestoreEnd> {
    if empty(first, end) { return Some(RestoreEnd::Empty); }
    if end == first { Some(RestoreEnd::Recorded) } else { None }
}

/// A retry can install a different private segment at exactly the
/// same base. A fence covers only the segment its quorum named.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (
        held.0 == fenced.0 && held.1 == fenced.1 && end as int + 1 == held.1
        && same_genesis && same_writer
    ),
))]
// lean-link: seat_ownership = RTDB.System.PrivateRestore.cancels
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
