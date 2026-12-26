#![allow(unexpected_cfgs)]

//! The top-page subspace uses two tag bits. The name alone loses those
//! bits of an oversized cut, so readers must check the inverse as well.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) const TOP_PAGE_SEQ: u64 = 0xc000_0000_0000_0000;
pub const LEAF_PAGE_SEQ: u64 = 0x8000_0000_0000_0000;
const PAGE_CAPACITY: u64 = TOP_PAGE_SEQ - LEAF_PAGE_SEQ;

/// The high-water mark counts allocated names. A full namespace is
/// still a legal image even though its next allocation must fail.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (next <= 0x4000_0000_0000_0000u64),
))]
pub(super) fn valid_count(next: u64) -> bool {
    next <= PAGE_CAPACITY
}

/// Issue the next local ordinal, keeping a full catalog readable.
/// No invalid input can wrap the counter or enter the top-page range.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == (*old(next) < 0x4000_0000_0000_0000u64),
        match out {
            Some(seq) => seq as int == 0x8000_0000_0000_0000u64 + *old(next) as int &&
                *final(next) as int == *old(next) as int + 1,
            None => *final(next) == *old(next),
        },
))]
pub(super) fn issue(next: &mut u64) -> Option<u64> {
    if !representable(*next) { return None; }
    let seq = LEAF_PAGE_SEQ + *next;
    *next += 1;
    Some(seq)
}

/// Only the top subspace requires a digest suffix. Every other
/// sequence keeps its direct spelling, including noncatalog tags.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (seq >= 0xc000_0000_0000_0000u64),
))]
pub(super) fn top(seq: u64) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert((seq & TOP_PAGE_SEQ == TOP_PAGE_SEQ) == (seq >= TOP_PAGE_SEQ)) by (bit_vector);
    }
    seq & TOP_PAGE_SEQ == TOP_PAGE_SEQ
}

/// Every referenced catalog child uses a leaf name. Only a name in
/// this database's own space is bounded by the local high-water mark.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (0x8000_0000_0000_0000u64 <= seq < 0xc000_0000_0000_0000u64
        && (!local || (seq as int) < 0x8000_0000_0000_0000u64 + next as int)),
))]
pub(super) fn child(seq: u64, local: bool, next: u64) -> bool {
    seq >= LEAF_PAGE_SEQ && !top(seq) && (!local || seq - LEAF_PAGE_SEQ < next)
}

/// Extend the cursor past one admitted child, including a failed upload
/// or a retired key. Top slots and other tags consume no child numbers.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        next <= out,
        next <= 0x4000_0000_0000_0000u64 ==> out <= 0x4000_0000_0000_0000u64,
        out as int == if 0x8000_0000_0000_0000u64 + next as int <= seq as int
                            && seq < 0xc000_0000_0000_0000u64 {
            seq as int - 0x8000_0000_0000_0000u64 + 1
        } else { next as int },
))]
pub(super) fn include(next: u64, seq: u64) -> u64 {
    if child(seq, true, PAGE_CAPACITY) {
        let spent = seq - LEAF_PAGE_SEQ + 1;
        if spent > next { return spent; }
    }
    next
}

/// A directory is issued after its same-space children. A reference
/// inherited from a fork still needs a leaf name in its own space.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (0x8000_0000_0000_0000u64 <= parent < 0xc000_0000_0000_0000u64
        && 0x8000_0000_0000_0000u64 <= seq < 0xc000_0000_0000_0000u64
        && (!same || seq < parent)),
))]
pub(super) fn nested(parent: u64, same: bool, seq: u64) -> bool {
    child(parent, false, 0) && child(seq, false, 0) && (!same || seq < parent)
}

/// Names written in the delta are the local ordinals in [base, next).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (local && seq < 0xc000_0000_0000_0000u64 &&
        0x8000_0000_0000_0000u64 + (base as int) <= (seq as int) < 0x8000_0000_0000_0000u64 + next as int),
))]
pub(super) fn fresh(seq: u64, local: bool, base: u64, next: u64) -> bool {
    local && child(seq, true, next) && seq - LEAF_PAGE_SEQ >= base
}

/// The counter is one past the last child. A shift may consume all
/// remaining slots while the resulting catalog remains readable.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == (next as int + shift as int <= 0x4000_0000_0000_0000u64),
        out matches Some(end) ==> end as int == next as int + shift as int,
))]
pub(super) fn shifted(next: u64, shift: u64) -> Option<u64> {
    let end = next.checked_add(shift)?;
    if valid_count(end) { Some(end) } else { None }
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn restart(base: u64, next: u64, after: u64, observed: u64) -> int {
        let minimum = if next == base { after as int + 1 } else { after as int };
        if observed as int > minimum { observed as int } else { minimum }
    }

    pub(super) open spec fn fits(base: u64, next: u64, after: u64, observed: u64) -> bool {
        base <= next <= after &&
            next as int + restart(base, next, after, observed) - base as int <= 0x4000_0000_0000_0000u64
    }
}

/// Choose the first interval disjoint from the previous preparation
/// and every observed child. Even a top-only move must advance the count
/// so its top page commits to a different image.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == fits(base, next, after, observed),
        out matches Some(shift) ==> shift as int == restart(base, next, after, observed) - base as int,
))]
pub(super) fn replacement(base: u64, next: u64, after: u64, observed: u64) -> Option<u64> {
    if base > next || next > after { return None; }
    let floor = if next == base { after.checked_add(1)? } else { after };
    let start = if observed > floor { observed } else { floor };
    let shift = start - base;
    shifted(next, shift)?;
    Some(shift)
}

/// A move spends one observed row. Exhaustion of the namespace takes
/// priority. A refusal beyond the budget returns the original error
/// and never authorizes another upload.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        final(inventory).0 == old(inventory).0,
        out == Ok(None) <==> !fits(base, next, after, old(inventory).0),
        out.is_err() == (fits(base, next, after, old(inventory).0) && old(inventory).1 == 0),
        out matches Err(e) ==> e == refusal,
        match out {
            Ok(Some(shift)) =>
                shift as int == restart(base, next, after, old(inventory).0) - base as int &&
                final(inventory).1 as int + 1 == old(inventory).1 as int,
            _ => *final(inventory) == *old(inventory),
        },
))]
pub(super) fn retry<E>(
    base: u64, next: u64, after: u64, inventory: &mut (u64, u64), refusal: E,
) -> Result<Option<u64>, E> {
    let Some(shift) = replacement(base, next, after, inventory.0) else { return Ok(None); };
    let Some(left) = inventory.1.checked_sub(1) else { return Err(refusal); };
    inventory.1 = left;
    Ok(Some(shift))
}

/// Recover the writer's exact translation. An unchanged image is legal.
/// Every moved interval must clear the entire original preparation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == (base <= next <= published <= 0x4000_0000_0000_0000u64 &&
            (next == published || next as int - base as int <= published as int - next as int)),
        out matches Some(shift) ==> published as int == next as int + shift as int,
))]
pub(super) fn published_shift(base: u64, next: u64, published: u64) -> Option<u64> {
    if !valid_count(published) { return None; }
    let width = next.checked_sub(base)?;
    let shift = published.checked_sub(next)?;
    if shift != 0 && shift < width { return None; }
    Some(shift)
}

/// Only a child in the local delta changes its address. Check the
/// whole interval before translating any member of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == (next as int + shift as int <= 0x4000_0000_0000_0000u64),
        out matches Some(moved) ==> moved as int ==
            if local && 0x8000_0000_0000_0000u64 + base as int <= (seq as int)
                    < 0x8000_0000_0000_0000u64 + next as int {
                seq as int + shift as int
            } else { seq as int },
))]
pub(super) fn relocate(seq: u64, local: bool, base: u64, next: u64, shift: u64) -> Option<u64> {
    shifted(next, shift)?;
    if fresh(seq, local, base, next) { Some(seq + shift) } else { Some(seq) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 0xc000_0000_0000_0000u64,
        through < 0x4000_0000_0000_0000u64 ==> out as int == 0xc000_0000_0000_0000u64 + through,
))]
pub(super) fn sequence(through: u64) -> u64 {
    let seq = TOP_PAGE_SEQ | through;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(seq >= TOP_PAGE_SEQ) by (bit_vector)
            requires seq == (TOP_PAGE_SEQ | through);
        assert(through < 0x4000_0000_0000_0000u64 ==> seq == TOP_PAGE_SEQ + through) by (bit_vector)
            requires seq == (TOP_PAGE_SEQ | through);
    }
    seq
}

/// A top cut and a child ordinal both have exactly 62 available bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (through < 0x4000_0000_0000_0000u64),
))]
pub(crate) fn representable(through: u64) -> bool {
    TOP_PAGE_SEQ.checked_add(through).is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (left@ == right@),
))]
pub(super) fn same_digest(left: &[u8; 32], right: &[u8; 32]) -> bool {
    let equal = *left == *right;
    #[cfg(verus_keep_ghost)]
    proof! {
        if equal { assert(left@ =~= right@); }
    }
    equal
}

/// A digest-checked top page must also belong to the space named by the root.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (seq >= 13_835_058_055_282_163_712u64 && database@ == space@),
))]
// lean-link: checkpoint_readback = RTDB.Recovery.CheckpointReadback.topInSpace
pub(super) fn top_in_space(seq: u64, database: &[u8; 32], space: &[u8; 32]) -> bool {
    top(seq) && same_digest(database, space)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (seq as int == 13_835_058_055_282_163_712u64 + through && stored@ == expected@),
))]
// lean-link: checkpoint_readback = RTDB.Recovery.CheckpointReadback.namesPublication
pub(super) fn names_publication(seq: u64, through: u64, stored: &[u8; 32], expected: &[u8; 32]) -> bool {
    seq.checked_sub(TOP_PAGE_SEQ) == Some(through) && same_digest(stored, expected)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (observed_top@ == top@ && observed_fold@ == fold@),
))]
// lean-link: checkpoint_readback = RTDB.Recovery.CheckpointReadback.sameImage
pub(super) fn same_image(
    observed_top: &[u8; 32], observed_fold: &[u8; 32], top: &[u8; 32], fold: &[u8; 32],
) -> bool {
    same_digest(observed_top, top) && same_digest(observed_fold, fold)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (applied <= frontier && recorded == published),
))]
// lean-link: checkpoint_readback = RTDB.Recovery.CheckpointReadback.coveredHead
pub(super) fn covered_head(applied: u64, frontier: u64, recorded: i64, published: i64) -> bool {
    applied <= frontier && recorded == published
}

/// Whether a root whose own bytes record masking position `own` may stand at a checkpoint naming masking position
/// `named` through `through`. The checkpoint never names less than the root records, nor a position past its cut, and it
/// names more (a raise) only on sealed evidence, never on a committed batch seal. `durable_roots::ColdImage` decides
/// every owned root with it, on the writer's encoding and on recovery's decoding alike; the `checkpoint_readback` link
/// area proves it equal to Lean `RTDB.Recovery.CheckpointReadback.admitsMasking`, from which
/// `RTDB.System.Multi.NativeOpening.Completion` derives `Opened.raised` and `Opened.sealedRaise`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (own <= named && named <= through && (named == own || !committed)),
))]
// lean-link: checkpoint_readback = RTDB.Recovery.CheckpointReadback.admitsMasking
pub(crate) fn admits_masking(own: u64, named: u64, through: u64, committed: bool) -> bool {
    own <= named && named <= through && (named == own || !committed)
}

/// Whether an owned root's checkpoint is the reference of the root the writer wrote: the checkpoint names the root's
/// bytes (`names_root`, `Checkpoint::names`), the root's own cut, the image's cut and the checkpoint's cut are one
/// position, and the checkpoint's masking position is the image's. `durable_roots::ColdImage` decides every owned root
/// with it (`check_reference`), on the writer's encoding and on recovery's decoding alike; the `cold_image_reference`
/// link area proves it equal to Lean `RTDB.System.Multi.NativeOpening.referenceAgrees`, from which
/// `ColdImageReference.ofAgrees` builds the reference `Protected.emitted` rests on.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (names_root && own_through == through && cp_through == through && cp_masking == masking),
))]
// lean-link: cold_image_reference = RTDB.System.Multi.NativeOpening.referenceAgrees
pub(crate) fn reference_agrees(
    names_root: bool, own_through: u64, through: u64, cp_through: u64, cp_masking: u64, masking: u64,
) -> bool {
    names_root && own_through == through && cp_through == through && cp_masking == masking
}
