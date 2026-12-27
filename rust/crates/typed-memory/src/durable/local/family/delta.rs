//! A record copies exact spans of the prior authenticated image or writes
//! literal bytes. A moved member therefore costs one copy, even when an
//! earlier member grew. Lookup hints never participate in recovery.
#[path = "delta_run_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod delta_run_step;

use std::{collections::BTreeMap, io};

use rtdb_value::{codec::{CanonicalCodec, Committed}, framing::Framing};

use crate::durable::stored::{FamilyDeltaRun, FamilyDeltaSize};
use delta_run_step::ANCHOR;
use super::{family_step::{self, DeltaSpan}, invalid};

fn run(bytes: &mut Framing, at: u32, length: usize) {
    // All images are admitted below u32::MAX by the publication owner.
    FamilyDeltaRun { source: at.to_le_bytes(), count: (length as u32).to_le_bytes() }.commit(bytes);
}

fn literal(bytes: &mut Framing, data: &[u8]) {
    if let Some(marker) = family_step::literal_marker(data.len()) {
        run(bytes, marker, data.len());
        bytes.fixed(data);
    }
}

/// Index one anchor per block, then find exact matches of arbitrary length.
/// Include a common prefix and suffix even for small metadata-only turns.
pub(in crate::durable) fn encode(old: &[u8], new: &[u8]) -> Vec<u8> {
    let mut bytes = Framing::new(&[]);
    FamilyDeltaSize { decoded: (new.len() as u32).to_le_bytes() }.commit(&mut bytes);
    let prefix = delta_run_step::common_prefix(old, new);
    let suffix = delta_run_step::common_suffix(&old[prefix..], &new[prefix..]);
    if delta_run_step::is_written(prefix) { run(&mut bytes, 0, prefix); }
    let end = delta_run_step::end_before(new.len(), suffix);
    let index = anchors(&old[..delta_run_step::end_before(old.len(), suffix)], prefix, delta_run_step::has_anchor(prefix, end));
    moved(&mut bytes, old, &new[..end], prefix, &index);
    if delta_run_step::is_written(suffix) { run(&mut bytes, delta_run_step::copy_at(old.len(), suffix), suffix); }
    bytes.into_bytes()
}

/// The first place of each anchor of the predecessor, one per block from `from` on, or none if no match is wanted.
fn anchors(old: &[u8], from: usize, wanted: bool) -> BTreeMap<&[u8], usize> {
    let mut index = BTreeMap::new();
    let mut block = (wanted && delta_run_step::has_anchor(from, old.len())).then_some(from);
    while let Some(at) = block {
        index.entry(&old[at..at + ANCHOR]).or_insert(at);
        block = delta_run_step::next_block(at, old.len());
    }
    index
}

/// Write the bytes of `new` from `pending` on: a copy for each match in the predecessor, and a literal for each gap.
fn moved(bytes: &mut Framing, old: &[u8], new: &[u8], mut pending: usize, index: &BTreeMap<&[u8], usize>) {
    let mut offset = pending;
    while delta_run_step::has_anchor(offset, new.len()) {
        let Some(&source) = index.get(&new[offset..offset + ANCHOR]) else {
            offset += 1;
            continue;
        };
        // Include the unmatched bytes immediately preceding a moved block.
        let back = delta_run_step::common_suffix(&old[..source], &new[pending..offset]);
        let same = delta_run_step::common_prefix(&old[source..], &new[offset..]);
        literal(bytes, &new[pending..offset - back]);
        run(bytes, delta_run_step::copy_at(source, back), delta_run_step::copy_length(same, back));
        offset += same;
        pending = offset;
    }
    literal(bytes, &new[pending..]);
}

/// Validate every span before copying. The output cap is independent of
/// compression ratio, and neither input nor output may have a trailing gap.
pub(in crate::durable) fn apply(old: &[u8], bytes: &[u8], limit: usize) -> io::Result<Vec<u8>> {
    let (size, mut bytes) = FamilyDeltaSize::restore(bytes).map_err(|_| invalid("short family delta"))?;
    let length = u32::from_le_bytes(size.decoded) as usize;
    require!(length <= limit, "oversize family image");
    let mut new = Vec::new();
    new.try_reserve_exact(length).map_err(|_| invalid("family image allocation failed"))?;
    while !bytes.is_empty() {
        let (header, rest) = FamilyDeltaRun::restore(bytes).map_err(|_| invalid("short family delta"))?;
        bytes = rest;
        let at = u32::from_le_bytes(header.source);
        let count = u32::from_le_bytes(header.count) as usize;
        require!(family_step::delta_extent(new.len(), count, length), "invalid family delta extent");
        let span = match family_step::delta_span(at, count, old.len(), bytes.len()) {
            DeltaSpan::Literal(width) => {
                let (literal, rest) = bytes.split_at(width);
                bytes = rest;
                literal
            }
            DeltaSpan::Copy(start, end) => &old[start..end],
            DeltaSpan::ShortLiteral => return Err(invalid("short family literal")),
            DeltaSpan::BadCopy => return Err(invalid("family copy outside predecessor")),
        };
        new.extend_from_slice(span);
    }
    require!(delta_run_step::is_whole(new.len(), length), "incomplete family image");
    Ok(new)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_run_cannot_borrow_room_from_the_other_source() {
        let copy = [2, 0, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0];
        let literal = [2, 0, 0, 0, 255, 255, 255, 255, 2, 0, 0, 0];
        assert_eq!(apply(b"abc", &copy, 2).unwrap(), b"bc");
        assert!(apply(b"ab", &[&copy[..], b"xx"].concat(), 2).is_err());
        assert!(apply(b"abc", &literal, 2).is_err());
        assert_eq!(apply(b"", &[&literal[..], b"yz"].concat(), 2).unwrap(), b"yz");
        assert_eq!(family_step::literal_marker(0), None);
        assert!(matches!(family_step::delta_span(1, usize::MAX, usize::MAX, 0), DeltaSpan::BadCopy));
    }

    #[test]
    fn copy_and_literal_headers_end_exactly_at_the_next_field() {
        let bytes = encode(b"ac", b"abc");
        assert_eq!(bytes, [
            3, 0, 0, 0,
            0, 0, 0, 0, 1, 0, 0, 0,
            255, 255, 255, 255, 1, 0, 0, 0, b'b',
            1, 0, 0, 0, 1, 0, 0, 0,
        ]);
        assert_eq!(apply(b"ac", &bytes, 3).unwrap(), b"abc");
        for end in 0..bytes.len() {
            assert!(apply(b"ac", &bytes[..end], 3).is_err());
        }
        assert_eq!(encode(b"ac", b""), [0; 4]);
    }

    #[test]
    fn shifted_members_reuse_the_predecessor_and_bound_their_output() {
        let old: Vec<_> = (0..4096u32).flat_map(u32::to_le_bytes).collect();
        let mut new = old.clone();
        new.splice(493..512, [17; 79]);
        new.truncate(new.len() - 13);
        new.extend_from_slice(b"replacement");
        let bytes = encode(&old, &new);
        assert!(bytes.len() < 512);
        assert_eq!(apply(&old, &bytes, new.len()).unwrap(), new);
        assert!(apply(&old, &bytes, new.len() - 1).is_err());
        assert!(apply(&[], &bytes, new.len()).is_err());
        assert!(apply(&old, &bytes[..bytes.len() - 1], new.len()).is_err());
        for a in [&[][..], b"a", &old] {
            for b in [&[][..], b"abc", &new] {
                assert_eq!(apply(a, &encode(a, b), b.len()).unwrap(), b);
            }
        }
    }
}
