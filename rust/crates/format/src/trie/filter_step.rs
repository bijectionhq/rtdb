//! The marks that an IID leaves in a page's filter. `verification/verus/packed_bits` mounts this file.
//!
//! An IID marks `PROBES` places. The filter admits an IID where all its places are marked, so it admits each IID that it was
//! built from, whatever was marked after it (`mark_entry`). It may also admit an IID that no one put there.

#![allow(unexpected_cfgs)]

use rtdb_value::packed_bits::PackedBits;
#[cfg(verus_keep_ghost)]
use vstd::{bytes::spec_u64_from_le_bytes, prelude::*};

/// How many places each IID marks.
#[cfg_attr(verus_keep_ghost, verus_verify)]
const PROBES: u64 = 5;

#[cfg(verus_keep_ghost)]
verus! {

#[verifier::opaque]
pub closed spec fn mixed(value: u64) -> u64 {
    let a = value.wrapping_add(0x9e37_79b9_7f4a_7c15u64);
    let b = (a ^ (a >> 30u64)).wrapping_mul(0xbf58_476d_1ce4_e5b9u64);
    let c = (b ^ (b >> 27u64)).wrapping_mul(0x94d0_49bb_1331_11ebu64);
    c ^ (c >> 31u64)
}

#[verifier::opaque]
pub closed spec fn probed(low: u64, high: u64) -> (u64, u64) {
    let first = mixed(low ^ mixed(high));
    (first, mixed(first ^ high) | 1u64)
}

#[verifier::opaque]
pub closed spec fn placed(probe: (u64, u64), size: int, i: u64) -> int {
    (probe.0.wrapping_add(i.wrapping_mul(probe.1)) as int) % size
}

#[verifier::opaque]
pub closed spec fn marks_first(marks: PackedBits, probe: (u64, u64), count: u64) -> bool {
    forall|i: u64| i < count ==>
        0 <= placed(probe, marks.size(), i) < marks.size() && marks.bits()[#[trigger] placed(probe, marks.size(), i)]
}

proof fn marks_first_init(marks: PackedBits, probe: (u64, u64))
    ensures marks_first(marks, probe, 0),
{
    reveal(marks_first);
}

proof fn marks_first_step(before: PackedBits, after: PackedBits, probe: (u64, u64), count: u64)
    requires
        before.size() == after.size(),
        forall|at: int| 0 <= at < before.size() && before.bits()[at] ==> #[trigger] after.bits()[at],
        marks_first(before, probe, count),
        0 <= placed(probe, after.size(), count) < after.size(),
        after.bits()[placed(probe, after.size(), count)],
    ensures marks_first(after, probe, (count + 1) as u64),
{
    reveal(marks_first);
    assert forall|j: u64| j < count + 1 implies
        0 <= placed(probe, after.size(), j) < after.size() && after.bits()[#[trigger] placed(probe, after.size(), j)] by {
        if j < count {
            let at = placed(probe, before.size(), j);
            assert(0 <= at < before.size() && before.bits()[at]);
        }
    }
}

proof fn marks_first_mono(before: PackedBits, after: PackedBits, probe: (u64, u64), count: u64)
    requires
        before.size() == after.size(),
        forall|at: int| 0 <= at < before.size() && before.bits()[at] ==> #[trigger] after.bits()[at],
        marks_first(before, probe, count),
    ensures marks_first(after, probe, count),
{
    reveal(marks_first);
    assert forall|j: u64| j < count implies
        0 <= placed(probe, after.size(), j) < after.size() && after.bits()[#[trigger] placed(probe, after.size(), j)] by {
        let at = placed(probe, before.size(), j);
        assert(0 <= at < before.size() && before.bits()[at]);
    }
}

proof fn marks_first_at(marks: PackedBits, probe: (u64, u64), count: u64, i: u64)
    requires marks_first(marks, probe, count), i < count,
    ensures 0 <= placed(probe, marks.size(), i) < marks.size() && marks.bits()[placed(probe, marks.size(), i)],
{
    reveal(marks_first);
}

/// Every place of the IID with these two halves is marked.
pub closed spec fn admits(marks: PackedBits, low: u64, high: u64) -> bool {
    marks_first(marks, probed(low, high), PROBES)
}

pub open spec fn holds_iid(marks: PackedBits, id: Seq<u8>) -> bool {
    admits(marks, spec_u64_from_le_bytes(id.take(8)), spec_u64_from_le_bytes(id.skip(8)))
}

/// Reading the same words with the same bit count preserves every successful probe.
pub proof fn same_filter(before: PackedBits, after: PackedBits, low: u64, high: u64)
    requires
        before.size() == after.size(), before.packed() == after.packed(),
        admits(before, low, high),
    ensures admits(after, low, high),
{
    before.its_bits_stand_in_its_words();
    after.its_bits_stand_in_its_words();
    assert forall|i: int| 0 <= i < before.size() && before.bits()[i] implies #[trigger] after.bits()[i] by {
        assert(before.bits()[i] == after.bits()[i]);
    }
    marks_first_mono(before, after, probed(low, high), PROBES);
}

}

/// Stored IID filters interpret each eight-byte word in little-endian order.
#[allow(clippy::indexing_slicing, reason = "The IID has exactly sixteen bytes.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == spec_u64_from_le_bytes(id@.take(8)),
    out.1 == spec_u64_from_le_bytes(id@.skip(8)),
))]
pub(super) fn halves(id: &[u8; 16]) -> (u64, u64) {
    let low = [id[0], id[1], id[2], id[3], id[4], id[5], id[6], id[7]];
    let high = [id[8], id[9], id[10], id[11], id[12], id[13], id[14], id[15]];
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(low@ =~= id@.take(8));
        assert(high@ =~= id@.skip(8));
    }
    (u64::from_le_bytes(low), u64::from_le_bytes(high))
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    requires old(marks).well(), old(marks).size() > 0,
    ensures
        final(marks).well(), final(marks).size() == old(marks).size(),
        holds_iid(*final(marks), id@),
        forall|l: u64, h: u64| admits(*old(marks), l, h) ==> #[trigger] admits(*final(marks), l, h),
))]
pub(super) fn mark_iid(marks: &mut PackedBits, id: &[u8; 16]) {
    let (low, high) = halves(id);
    mark_entry(marks, low, high);
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires marks.well(), marks.size() > 0,
    ensures out == holds_iid(*marks, id@),
))]
pub(super) fn admits_iid(marks: &PackedBits, id: &[u8; 16]) -> bool {
    let (low, high) = halves(id);
    admits_entry(marks, low, high)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == mixed(value)))]
fn mix(value: u64) -> u64 {
    #[cfg(verus_keep_ghost)]
    proof! { reveal(mixed); }
    let a = value.wrapping_add(0x9e37_79b9_7f4a_7c15u64);
    let b = (a ^ (a >> 30u64)).wrapping_mul(0xbf58_476d_1ce4_e5b9u64);
    let c = (b ^ (b >> 27u64)).wrapping_mul(0x94d0_49bb_1331_11ebu64);
    c ^ (c >> 31u64)
}

/// Where an IID's places start and how far apart they are. A locality prefix leaves the leading bytes of an IID far from
/// uniform, so both halves are mixed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == probed(low, high)))]
fn probe(low: u64, high: u64) -> (u64, u64) {
    #[cfg(verus_keep_ghost)]
    proof! { reveal(probed); }
    let first = mix(low ^ mix(high));
    (first, mix(first ^ high) | 1u64)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires size > 0,
    ensures out == placed(probe, size as int, i), out < size,
))]
fn place(probe: (u64, u64), size: usize, i: u64) -> usize {
    let hash = probe.0.wrapping_add(i.wrapping_mul(probe.1));
    #[cfg(verus_keep_ghost)]
    proof! {
        reveal(placed);
        vstd::arithmetic::div_mod::lemma_mod_pos_bound(hash as int, size as int);
    }
    (hash % (size as u64)) as usize
}

/// Puts an IID in the filter. The filter then admits it, and still admits every IID that it admitted before.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires old(marks).well(), old(marks).size() > 0,
    ensures
        final(marks).well(),
        final(marks).size() == old(marks).size(),
        admits(*final(marks), low, high),
        forall|l: u64, h: u64| admits(*old(marks), l, h) ==> #[trigger] admits(*final(marks), l, h),
))]
#[cfg_attr(verus_keep_ghost, verifier::spinoff_prover)]
pub fn mark_entry(marks: &mut PackedBits, low: u64, high: u64) {
    let size = marks.len();
    let probe = probe(low, high);
    let mut i = 0u64;
    #[cfg(verus_keep_ghost)]
    proof! { marks_first_init(*marks, probe); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            size > 0,
            i <= PROBES,
            probe == probed(low, high),
            marks.well(),
            marks.size() == size,
            old(marks).size() == size,
            marks_first(*marks, probe, i),
            forall|at: int| 0 <= at < size && old(marks).bits()[at] ==> #[trigger] marks.bits()[at],
        decreases PROBES - i,
    ))]
    while i < PROBES {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = *marks; }
        marks.mark(place(probe, size, i));
        #[cfg(verus_keep_ghost)]
        proof! { marks_first_step(before, *marks, probe, i); }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|l: u64, h: u64| admits(*old(marks), l, h) implies #[trigger] admits(*marks, l, h) by {
            marks_first_mono(*old(marks), *marks, probed(l, h), PROBES);
        }
    }
}

/// Whether the filter admits an IID.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires marks.well(), marks.size() > 0,
    ensures out == admits(*marks, low, high),
))]
pub fn admits_entry(marks: &PackedBits, low: u64, high: u64) -> bool {
    let size = marks.len();
    let probe = probe(low, high);
    let mut i = 0u64;
    #[cfg(verus_keep_ghost)]
    proof! { marks_first_init(*marks, probe); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            size > 0,
            i <= PROBES,
            probe == probed(low, high),
            marks.well(),
            marks.size() == size,
            marks_first(*marks, probe, i),
        decreases PROBES - i,
    ))]
    while i < PROBES {
        let at = place(probe, size, i);
        if !marks.holds(at) {
            #[cfg(verus_keep_ghost)]
            proof! {
                if admits(*marks, low, high) {
                    marks_first_at(*marks, probe, PROBES, i);
                }
            }
            return false;
        }
        #[cfg(verus_keep_ghost)]
        proof! { marks_first_step(*marks, *marks, probe, i); }
        i += 1;
    }
    true
}
