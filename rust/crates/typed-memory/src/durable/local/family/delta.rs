//! A record copies exact spans of the prior authenticated image or writes
//! literal bytes. A moved member therefore costs one copy, even when an
//! earlier member grew. Lookup hints never participate in recovery.
use std::{collections::BTreeMap, io};

use super::{family_step, invalid};

const BLOCK: usize = 512;
const ANCHOR: usize = 32;
const LITERAL: u32 = u32::MAX;

fn run(bytes: &mut Vec<u8>, at: u32, length: usize) {
    // All images are admitted below u32::MAX by the publication owner.
    bytes.extend_from_slice(&at.to_le_bytes());
    bytes.extend_from_slice(&(length as u32).to_le_bytes());
}

fn literal(bytes: &mut Vec<u8>, data: &[u8]) {
    if !data.is_empty() {
        run(bytes, LITERAL, data.len());
        bytes.extend_from_slice(data);
    }
}

/// Index one anchor per block, then find exact matches of arbitrary length.
/// Include a common prefix and suffix even for small metadata-only turns.
pub(super) fn encode(old: &[u8], new: &[u8]) -> Vec<u8> {
    let mut bytes = (new.len() as u32).to_le_bytes().to_vec();
    let prefix = old.iter().zip(new).take_while(|(a, b)| a == b).count();
    let suffix = old[prefix..].iter().rev().zip(new[prefix..].iter().rev())
        .take_while(|(a, b)| a == b).count();
    if prefix != 0 { run(&mut bytes, 0, prefix); }
    let end = new.len() - suffix;
    let mut index = BTreeMap::new();
    if end - prefix >= ANCHOR {
        for (block, key) in old[prefix..old.len() - suffix].windows(ANCHOR).step_by(BLOCK).enumerate() {
            index.entry(key).or_insert(prefix + block * BLOCK);
        }
    }
    let mut pending = prefix;
    let mut offset = prefix;
    while end - offset >= ANCHOR {
        let Some(&source) = index.get(&new[offset..offset + ANCHOR]) else {
            offset += 1;
            continue;
        };
        // Include the unmatched bytes immediately preceding a moved block.
        let back = old[..source].iter().rev().zip(new[pending..offset].iter().rev())
            .take_while(|(a, b)| a == b).count();
        let same = old[source..].iter().zip(&new[offset..end]).take_while(|(a, b)| a == b).count();
        literal(&mut bytes, &new[pending..offset - back]);
        run(&mut bytes, (source - back) as u32, same + back);
        offset += same;
        pending = offset;
    }
    literal(&mut bytes, &new[pending..end]);
    if suffix != 0 { run(&mut bytes, (old.len() - suffix) as u32, suffix); }
    bytes
}

fn word(bytes: &mut &[u8]) -> io::Result<u32> {
    let (value, rest) = bytes.split_first_chunk().ok_or_else(|| invalid("short family delta"))?;
    *bytes = rest;
    Ok(u32::from_le_bytes(*value))
}

/// Validate every span before copying. The output cap is independent of
/// compression ratio, and neither input nor output may have a trailing gap.
pub(super) fn apply(old: &[u8], mut bytes: &[u8], limit: usize) -> io::Result<Vec<u8>> {
    let length = word(&mut bytes)? as usize;
    require!(length <= limit, "oversize family image");
    let mut new = Vec::new();
    new.try_reserve_exact(length).map_err(|_| invalid("family image allocation failed"))?;
    while !bytes.is_empty() {
        let at = word(&mut bytes)?;
        let count = word(&mut bytes)? as usize;
        require!(family_step::delta_extent(new.len(), count, length), "invalid family delta extent");
        let span = if at == LITERAL {
            let (literal, rest) = bytes.split_at_checked(count).ok_or_else(|| invalid("short family literal"))?;
            bytes = rest;
            literal
        } else {
            old.get(at as usize..).and_then(|tail| tail.get(..count))
                .ok_or_else(|| invalid("family copy outside predecessor"))?
        };
        new.extend_from_slice(span);
    }
    require!(new.len() == length, "incomplete family image");
    Ok(new)
}

#[cfg(test)]
mod tests {
    use super::*;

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
