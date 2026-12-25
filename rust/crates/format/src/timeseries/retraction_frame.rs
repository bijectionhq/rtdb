//! The stored frame of a block's retractions: taken from bytes that are not trusted yet, and written.
//!
//! A bitmap stands behind its length as a varint. The retractions of a block are the bitmap at its base, empty where no row is
//! retracted there, a count, and each delta as its version in eight bytes and its bitmap. Versions ascend strictly. One delta
//! can also be stored alone, behind the identity of its block. A frame is read whole or not at all, and each has one stored
//! form. What a bitmap's own bytes say is not decided here.
//! `verification/verus/retraction_cut` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::{coord::Version, varint};
#[cfg(verus_keep_ghost)]
use rtdb_value::varint::{bytes, parse};
#[cfg(verus_keep_ghost)]
use vstd::{bytes::*, prelude::*};

use super::retraction_cut;
use rtdb_value::field;
#[cfg(verus_keep_ghost)]
use rtdb_value::field::taken;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_BITMAP_BYTES: u64 = 0x400_0000;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_DELTAS: u64 = 0x10_0000;
/// A version and the length of a bitmap.
#[cfg_attr(verus_keep_ghost, verus_verify)]
const MIN_DELTA_BYTES: usize = 9;

/// The rows that one version retracted.
pub struct DeltaFrame<'a> {
    pub version: Version,
    pub bitmap: &'a [u8],
}

/// All that a block's retractions store.
pub struct RetractionFrames<'a> {
    pub base: &'a [u8],
    pub deltas: Vec<DeltaFrame<'a>>,
}

/// Why bytes are no frame.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Misread {
    Number(varint::Issue),
    BitmapLimit,
    Bitmap,
    DeltaLimit,
    Version,
    Order,
    BlockId,
    Trailing,
}

#[cfg(verus_keep_ghost)]
verus! {

pub ghost struct Delta {
    pub version: u64,
    pub bitmap: Seq<u8>,
}

pub open spec fn proper_bitmap(bitmap: Seq<u8>) -> bool { bitmap.len() <= MAX_BITMAP_BYTES }

/// The stored form of `bitmap` in front of `tail`.
pub open spec fn written_bitmap(bitmap: Seq<u8>, tail: Seq<u8>) -> Seq<u8> {
    bytes(bitmap.len() as u64) + (bitmap + tail)
}

/// The bitmap in front of `input` and the bytes after it.
pub open spec fn bitmap_in(input: Seq<u8>) -> Option<(Seq<u8>, Seq<u8>)> {
    match parse(input, u64::MAX) {
        Ok((length, rest)) => if length > MAX_BITMAP_BYTES { None } else { taken(rest, length as int) },
        Err(_) => None,
    }
}

pub open spec fn written_delta(delta: Delta, tail: Seq<u8>) -> Seq<u8> {
    spec_u64_to_le_bytes(delta.version) + written_bitmap(delta.bitmap, tail)
}

pub open spec fn delta_in(input: Seq<u8>) -> Option<(Delta, Seq<u8>)> {
    match taken(input, 8) {
        Some((version, at_bitmap)) => match bitmap_in(at_bitmap) {
            Some((bitmap, rest)) => Some((Delta { version: spec_u64_from_le_bytes(version), bitmap }, rest)),
            None => None,
        },
        None => None,
    }
}

pub open spec fn later(after: Option<u64>, version: u64) -> bool { after is None || after->Some_0 < version }

/// The next `count` deltas of `input`, whose versions ascend from `after`, and the bytes after them.
pub open spec fn deltas_in(input: Seq<u8>, count: nat, after: Option<u64>) -> Option<(Seq<Delta>, Seq<u8>)>
    decreases count,
{
    if count == 0 {
        Some((Seq::empty(), input))
    } else {
        match delta_in(input) {
            Some((delta, rest)) => if later(after, delta.version) {
                match deltas_in(rest, (count - 1) as nat, Some(delta.version)) {
                    Some((more, tail)) => Some((seq![delta] + more, tail)),
                    None => None,
                }
            } else {
                None
            },
            None => None,
        }
    }
}

pub open spec fn written_deltas(deltas: Seq<Delta>, tail: Seq<u8>) -> Seq<u8>
    decreases deltas.len(),
{
    if deltas.len() == 0 { tail } else { written_delta(deltas[0], written_deltas(deltas.skip(1), tail)) }
}

/// Deltas that can be stored behind the version `after`.
pub open spec fn proper_deltas(deltas: Seq<Delta>, after: Option<u64>) -> bool
    decreases deltas.len(),
{
    deltas.len() == 0 || {
        &&& later(after, deltas[0].version)
        &&& proper_bitmap(deltas[0].bitmap)
        &&& proper_deltas(deltas.skip(1), Some(deltas[0].version))
    }
}

pub open spec fn written_retractions(base: Seq<u8>, deltas: Seq<Delta>) -> Seq<u8> {
    written_bitmap(base, bytes(deltas.len() as u64) + written_deltas(deltas, Seq::empty()))
}

/// The base and the deltas that `input` is, or nothing where it is none.
pub open spec fn retractions_in(input: Seq<u8>) -> Option<(Seq<u8>, Seq<Delta>)> {
    match bitmap_in(input) {
        Some((base, at_count)) => match parse(at_count, u64::MAX) {
            Ok((count, at_deltas)) => if count > MAX_DELTAS {
                None
            } else {
                match deltas_in(at_deltas, count as nat, None) {
                    Some((deltas, rest)) => if rest.len() == 0 { Some((base, deltas)) } else { None },
                    None => None,
                }
            },
            Err(_) => None,
        },
        None => None,
    }
}

pub open spec fn deltas_of(frames: Seq<DeltaFrame<'_>>) -> Seq<Delta> {
    Seq::new(frames.len(), |i: int| frames[i].delta())
}

impl DeltaFrame<'_> {
    pub open spec fn delta(self) -> Delta { Delta { version: self.version.0, bitmap: self.bitmap@ } }
}

}

/// Takes the next bitmap. A refusal leaves the cursor where it was.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(bitmap) ==> bitmap_in((*old(input))@) == Some((bitmap@, (*final(input))@)),
    out is Err ==> bitmap_in((*old(input))@) is None && *final(input) == *old(input),
))]
pub fn read_bitmap<'a>(input: &mut &'a [u8]) -> Result<&'a [u8], Misread> {
    let mut rest: &'a [u8] = *input;
    let length = match varint::consume(&mut rest) {
        Ok(length) => length,
        Err(why) => return Err(Misread::Number(why)),
    };
    if length > MAX_BITMAP_BYTES { return Err(Misread::BitmapLimit); }
    let bitmap = match field::take(&mut rest, length as usize) {
        Some(bitmap) => bitmap,
        None => return Err(Misread::Bitmap),
    };
    *input = rest;
    Ok(bitmap)
}

/// Writes `bitmap` behind its length. Where it is too long the answer is no and nothing is written.
#[must_use]
#[cfg_attr(verus_keep_ghost, verus_spec(stored => ensures
    stored == proper_bitmap(bitmap@),
    stored ==> final(out)@ == old(out)@ + written_bitmap(bitmap@, Seq::empty()),
    !stored ==> *final(out) == *old(out),
))]
pub fn write_bitmap(out: &mut Vec<u8>, bitmap: &[u8]) -> bool {
    if bitmap.len() as u64 > MAX_BITMAP_BYTES { return false; }
    varint::append(out, bitmap.len() as u64);
    field::put(out, bitmap);
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= old(out)@ + written_bitmap(bitmap@, Seq::empty())); }
    true
}

/// Takes the next delta. A refusal leaves the cursor where it was.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(frame) ==> delta_in((*old(input))@) == Some((frame.delta(), (*final(input))@)),
    out is Err ==> delta_in((*old(input))@) is None && *final(input) == *old(input),
))]
fn read_delta<'a>(input: &mut &'a [u8]) -> Result<DeltaFrame<'a>, Misread> {
    let mut rest: &'a [u8] = *input;
    let version = match field::u64_le(&mut rest) {
        Some(version) => Version(version),
        None => return Err(Misread::Version),
    };
    let bitmap = match read_bitmap(&mut rest) {
        Ok(bitmap) => bitmap,
        Err(why) => return Err(why),
    };
    *input = rest;
    Ok(DeltaFrame { version, bitmap })
}

/// Writes `frame`. Where its bitmap is too long the answer is no and nothing is written.
#[must_use]
#[cfg_attr(verus_keep_ghost, verus_spec(stored => ensures
    stored == proper_bitmap(frame.bitmap@),
    stored ==> final(out)@ == old(out)@ + written_delta(frame.delta(), Seq::empty()),
    !stored ==> *final(out) == *old(out),
))]
pub fn write_delta(out: &mut Vec<u8>, frame: &DeltaFrame<'_>) -> bool {
    if frame.bitmap.len() as u64 > MAX_BITMAP_BYTES { return false; }
    field::put_u64(out, frame.version.0);
    let stored = write_bitmap(out, frame.bitmap);
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= old(out)@ + written_delta(frame.delta(), Seq::empty())); }
    stored
}

/// The delta that `input` is, and the block that it stands for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok((block, frame)) ==> input@ == block@ + written_delta(frame.delta(), Seq::empty()) && proper_bitmap(frame.bitmap@),
    out is Err ==> forall|block: [u8; 32], delta: Delta| proper_bitmap(delta.bitmap) ==>
        input@ != #[trigger] (block@ + written_delta(delta, Seq::empty())),
))]
pub fn read_block_delta<'a>(input: &'a [u8]) -> Result<([u8; 32], DeltaFrame<'a>), Misread> {
    let mut rest: &'a [u8] = input;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|block: [u8; 32], delta: Delta| proper_bitmap(delta.bitmap)
            && input@ == #[trigger] (block@ + written_delta(delta, Seq::empty())) implies
            taken(input@, 32) == Some((block@, written_delta(delta, Seq::empty())))
                && delta_in(written_delta(delta, Seq::empty())) == Some((delta, Seq::<u8>::empty())) by {
            field::a_part_is_taken(block@, written_delta(delta, Seq::empty()));
            a_stored_delta_reads_back(delta, Seq::empty());
        }
        field::a_take_splits(input@, 32);
    }
    let block = match field::array::<32>(&mut rest) {
        Some(block) => block,
        None => return Err(Misread::BlockId),
    };
    #[cfg(verus_keep_ghost)]
    proof! { a_delta_has_one_stored_form(rest@); }
    let frame = match read_delta(&mut rest) {
        Ok(frame) => frame,
        Err(why) => return Err(why),
    };
    if rest.len() != 0 { return Err(Misread::Trailing); }
    #[cfg(verus_keep_ghost)]
    proof! { assert(rest@ =~= Seq::empty()); }
    Ok((block, frame))
}

/// The retractions that `input` is.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(frames) ==> retractions_in(input@) == Some((frames.base@, deltas_of(frames.deltas@))),
    out is Err ==> retractions_in(input@) is None,
))]
pub fn read_retractions<'a>(input: &'a [u8]) -> Result<RetractionFrames<'a>, Misread> {
    let mut rest: &'a [u8] = input;
    let base = match read_bitmap(&mut rest) {
        Ok(base) => base,
        Err(why) => return Err(why),
    };
    let count = match varint::consume(&mut rest) {
        Ok(count) => count,
        Err(why) => return Err(Misread::Number(why)),
    };
    if count > MAX_DELTAS { return Err(Misread::DeltaLimit); }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost whole = deltas_in(rest@, count as nat, None); }
    // The bytes at hand, not the declared count, bound what is set aside.
    let room = rest.len() / MIN_DELTA_BYTES;
    let mut deltas: Vec<DeltaFrame<'a>> = Vec::with_capacity(if count < room as u64 { count as usize } else { room });
    let mut newest: Option<Version> = None;
    let mut left = count;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(deltas_of(deltas@) =~= Seq::empty());
        if let Some((all, _)) = whole { assert(deltas_of(deltas@) + all =~= all); }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            whole is None ==> retractions_in(input@) is None,
            whole == match deltas_in(rest@, left as nat, match newest { Some(version) => Some(version.0), None => None }) {
                Some((more, tail)) => Some((deltas_of(deltas@) + more, tail)),
                None => None,
            },
        decreases left,
    ))]
    while left > 0 {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = deltas_of(deltas@); }
        let frame = match read_delta(&mut rest) {
            Ok(frame) => frame,
            Err(why) => return Err(why),
        };
        if !retraction_cut::follows(newest, frame.version) { return Err(Misread::Order); }
        newest = Some(frame.version);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost next = frame.delta(); }
        deltas.push(frame);
        left -= 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(deltas_of(deltas@) =~= before.push(next));
            if let Some((more, _)) = deltas_in(rest@, left as nat, Some(next.version)) {
                assert(before + (seq![next] + more) =~= before.push(next) + more);
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(deltas_of(deltas@) + Seq::empty() =~= deltas_of(deltas@)); }
    if rest.len() != 0 { return Err(Misread::Trailing); }
    Ok(RetractionFrames { base, deltas })
}

#[cfg(verus_keep_ghost)]
verus! {

pub proof fn a_stored_bitmap_reads_back(bitmap: Seq<u8>, tail: Seq<u8>)
    requires proper_bitmap(bitmap),
    ensures bitmap_in(written_bitmap(bitmap, tail)) == Some((bitmap, tail)),
{
    varint::prepend(bitmap.len() as u64, bitmap + tail, u64::MAX);
    field::a_part_is_taken(bitmap, tail);
}

pub proof fn a_bitmap_has_one_stored_form(input: Seq<u8>)
    ensures bitmap_in(input) matches Some((bitmap, tail)) ==> proper_bitmap(bitmap) && written_bitmap(bitmap, tail) == input,
{
    varint::canonical(input, u64::MAX);
    if let Ok((length, rest)) = parse(input, u64::MAX) { field::a_take_splits(rest, length as int); }
}

pub proof fn a_stored_delta_reads_back(delta: Delta, tail: Seq<u8>)
    requires proper_bitmap(delta.bitmap),
    ensures delta_in(written_delta(delta, tail)) == Some((delta, tail)),
{
    lemma_auto_spec_u64_to_from_le_bytes();
    let version = spec_u64_to_le_bytes(delta.version);
    field::a_part_is_taken(version, written_bitmap(delta.bitmap, tail));
    a_stored_bitmap_reads_back(delta.bitmap, tail);
}

pub proof fn a_delta_has_one_stored_form(input: Seq<u8>)
    ensures delta_in(input) matches Some((delta, tail)) ==> proper_bitmap(delta.bitmap) && written_delta(delta, tail) == input,
{
    lemma_auto_spec_u64_to_from_le_bytes();
    field::a_take_splits(input, 8);
    if let Some((version, rest)) = taken(input, 8) {
        assert(spec_u64_to_le_bytes(spec_u64_from_le_bytes(version)) == version);
        a_bitmap_has_one_stored_form(rest);
    }
}

}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    /// A base of two bytes and the deltas at `versions`, each with one byte of bitmap.
    fn stored(versions: &[u64]) -> Vec<u8> {
        let mut out = Vec::new();
        assert!(write_bitmap(&mut out, &[7, 8]));
        varint::append(&mut out, versions.len() as u64);
        for &version in versions { assert!(write_delta(&mut out, &DeltaFrame { version: Version(version), bitmap: &[9] })); }
        out
    }

    fn refusal(bytes: &[u8]) -> Misread { read_retractions(bytes).err().unwrap() }

    #[test]
    fn retractions_are_read_whole_or_not_at_all() {
        let mut bytes = stored(&[3, 5]);
        assert_eq!(bytes[..13], [2, 7, 8, 2, 3, 0, 0, 0, 0, 0, 0, 0, 1]);
        let read = read_retractions(&bytes).unwrap();
        let deltas: Vec<_> = read.deltas.iter().map(|delta| (delta.version.0, delta.bitmap)).collect();
        assert_eq!((read.base, deltas), (&[7, 8][..], vec![(3, &[9][..]), (5, &[9][..])]));
        for cut in 0..bytes.len() { refusal(&bytes[..cut]); }
        bytes.push(0);
        assert_eq!(refusal(&bytes), Misread::Trailing);
        assert_eq!((refusal(&stored(&[5, 5])), refusal(&stored(&[5, 3]))), (Misread::Order, Misread::Order));
    }

    #[test]
    fn a_delta_of_a_block_is_read_whole_or_not_at_all() {
        let mut bytes = vec![4; 32];
        assert!(write_delta(&mut bytes, &DeltaFrame { version: Version(6), bitmap: &[1, 2] }));
        let (block, delta) = read_block_delta(&bytes).unwrap();
        assert_eq!((block, delta.version, delta.bitmap), ([4; 32], Version(6), &[1, 2][..]));
        for cut in 0..bytes.len() { assert!(read_block_delta(&bytes[..cut]).is_err(), "{cut}"); }
        bytes.push(0);
        assert_eq!(read_block_delta(&bytes).err(), Some(Misread::Trailing));
    }
}
