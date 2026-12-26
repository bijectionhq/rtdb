//! Prefix-compressed data blocks with an in-place restart directory.

use std::cmp::Ordering;

use sha2::{Digest, Sha256};

use crate::{verify_checksum, Result, SstError, DIGEST_SIZE};

pub const BLOCK_SIZE: usize = 4096;
pub const RESTART_INTERVAL: usize = 16;

// All three lengths are bounded by the block size, so canonical unsigned
// LEB128 takes at most two bytes per field.
fn varint_size(n: usize) -> usize {
    1 + usize::from(n >= 128)
}

fn put_length(out: &mut Vec<u8>, n: usize) {
    if n < 128 {
        out.push(n as u8);
    } else {
        out.push((n as u8) | 0x80);
        out.push((n >> 7) as u8);
    }
}

fn read_length(input: &mut &[u8]) -> Result<usize> {
    let (&low, rest) = input.split_first().ok_or(SstError::InvalidBlock)?;
    if low < 128 {
        *input = rest;
        return Ok(usize::from(low));
    }
    let (&high, rest) = rest.split_first().ok_or(SstError::InvalidBlock)?;
    if !(1..128).contains(&high) {
        return Err(SstError::InvalidBlock);
    }
    *input = rest;
    Ok(usize::from(low & 0x7f) | (usize::from(high) << 7))
}

/// Accumulates one block. Failed additions leave the previous entries intact.
#[derive(Default)]
pub struct BlockBuilder {
    data: Vec<u8>,
    restarts: Vec<u32>,
    last_key: Vec<u8>,
    count: usize,
}

impl BlockBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn len(&self) -> usize {
        self.count
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    pub(crate) fn last_key(&self) -> &[u8] {
        &self.last_key
    }

    /// Includes the restart offsets, their count and the SHA-256 trailer.
    pub fn encoded_len(&self) -> usize {
        self.data.len() + (self.restarts.len() + 1) * 4 + DIGEST_SIZE
    }

    pub fn add(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        if !self.is_empty() && key <= self.last_key.as_slice() {
            return Err(SstError::KeyOrder);
        }
        if key.len() > BLOCK_SIZE || value.len() > BLOCK_SIZE {
            return Err(SstError::BlockFull);
        }
        let restart = self.count.is_multiple_of(RESTART_INTERVAL);
        let shared = if restart {
            0
        } else {
            key.iter()
                .zip(&self.last_key)
                .take_while(|(a, b)| a == b)
                .count()
        };
        let suffix = key.get(shared..).ok_or(SstError::InvalidBlock)?;
        let header = varint_size(shared) + varint_size(suffix.len()) + varint_size(value.len());
        let added = 4 * usize::from(restart) + header + suffix.len() + value.len();
        if self.encoded_len() + added > BLOCK_SIZE {
            return Err(SstError::BlockFull);
        }

        if restart {
            self.restarts.push(self.data.len() as u32);
        }
        put_length(&mut self.data, shared);
        put_length(&mut self.data, suffix.len());
        put_length(&mut self.data, value.len());
        self.data.extend_from_slice(suffix);
        self.data.extend_from_slice(value);
        self.last_key.truncate(shared);
        self.last_key.extend_from_slice(suffix);
        self.count += 1;
        Ok(())
    }

    pub fn finish(mut self) -> Vec<u8> {
        for offset in &self.restarts {
            self.data.extend_from_slice(&offset.to_le_bytes());
        }
        self.data
            .extend_from_slice(&(self.restarts.len() as u32).to_le_bytes());
        let digest = Sha256::digest(&self.data);
        self.data.extend_from_slice(&digest);
        self.data
    }
}

struct Entry<'a> {
    shared: usize,
    suffix: &'a [u8],
    value: &'a [u8],
}

fn read_entry<'a>(input: &mut &'a [u8]) -> Result<Entry<'a>> {
    let shared = read_length(input)?;
    let unshared = read_length(input)?;
    let value_len = read_length(input)?;
    let (suffix, rest) = input
        .split_at_checked(unshared)
        .ok_or(SstError::InvalidBlock)?;
    let (value, rest) = rest
        .split_at_checked(value_len)
        .ok_or(SstError::InvalidBlock)?;
    *input = rest;
    Ok(Entry {
        shared,
        suffix,
        value,
    })
}

/// A validated block. Only the current search key needs scratch space.
#[derive(Clone, Copy, Debug)]
pub struct BlockReader<'a> {
    data: &'a [u8],
    restarts: &'a [[u8; 4]],
    count: usize,
}

impl<'a> BlockReader<'a> {
    pub fn open(bytes: &'a [u8]) -> Result<Self> {
        Self::decode(bytes).map(|(reader, _)| reader)
    }

    // Return the final key from validation so the table can check its index
    // without another walk or retaining decompressed keys in the reader.
    pub(crate) fn decode(bytes: &'a [u8]) -> Result<(Self, Vec<u8>)> {
        if bytes.len() > BLOCK_SIZE {
            return Err(SstError::InvalidBlock);
        }
        let (body, count) = verify_checksum(bytes)?
            .split_last_chunk::<4>()
            .ok_or(SstError::InvalidBlock)?;
        let restart_count = u32::from_le_bytes(*count) as usize;
        if restart_count > body.len() / 4 {
            return Err(SstError::InvalidBlock);
        }
        let (data, directory) = body.split_at(body.len() - restart_count * 4);
        let (restarts, _) = directory.as_chunks::<4>();
        let mut offsets = restarts.iter();
        let mut cursor = Cursor::new(data);
        while !cursor.rest.is_empty() {
            if cursor.count.is_multiple_of(RESTART_INTERVAL) {
                let offset = offsets.next().ok_or(SstError::InvalidBlock)?;
                if u32::from_le_bytes(*offset) as usize != data.len() - cursor.rest.len() {
                    return Err(SstError::InvalidBlock);
                }
            }
            let _ = cursor.advance()?;
        }
        if offsets.next().is_some() {
            return Err(SstError::InvalidBlock);
        }
        Ok((
            Self {
                data,
                restarts,
                count: cursor.count,
            },
            cursor.key,
        ))
    }

    pub fn len(&self) -> usize {
        self.count
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    fn restart(&self, slot: usize) -> Result<&'a [u8]> {
        let offset = self.restarts.get(slot).ok_or(SstError::InvalidBlock)?;
        self.data
            .get(u32::from_le_bytes(*offset) as usize..)
            .ok_or(SstError::InvalidBlock)
    }

    pub(crate) fn first_key(&self) -> Result<&'a [u8]> {
        let mut input = self.restart(0)?;
        Ok(read_entry(&mut input)?.suffix)
    }

    pub(crate) fn cursor(&self) -> Cursor<'a> {
        Cursor::new(self.data)
    }

    // Find the last restart at or below the target. Each probe reads a full
    // borrowed key, independent of the preceding compression chain.
    pub(crate) fn seek(&self, target: &[u8]) -> Result<Cursor<'a>> {
        let mut lo = 0;
        let mut hi = self.restarts.len();
        let mut start = self.data;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let restart = self.restart(mid)?;
            let mut input = restart;
            if read_entry(&mut input)?.suffix <= target {
                start = restart;
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        Ok(Cursor::new(start))
    }

    /// Search one restart interval and borrow the matching value in place.
    pub fn get(&self, key: &[u8]) -> Result<Option<&'a [u8]>> {
        let mut cursor = self.seek(key)?;
        for _ in 0..RESTART_INTERVAL {
            let Some(value) = cursor.advance()? else {
                break;
            };
            match cursor.key.as_slice().cmp(key) {
                Ordering::Less => continue,
                Ordering::Equal => return Ok(Some(value)),
                Ordering::Greater => break,
            }
        }
        Ok(None)
    }
}

pub(crate) struct Cursor<'a> {
    rest: &'a [u8],
    pub(crate) key: Vec<u8>,
    count: usize,
}

impl<'a> Cursor<'a> {
    fn new(rest: &'a [u8]) -> Self {
        Self {
            rest,
            key: Vec::new(),
            count: 0,
        }
    }

    pub(crate) fn advance(&mut self) -> Result<Option<&'a [u8]>> {
        if self.rest.is_empty() {
            return Ok(None);
        }
        let entry = read_entry(&mut self.rest)?;
        if self.count.is_multiple_of(RESTART_INTERVAL) && entry.shared != 0 {
            return Err(SstError::InvalidBlock);
        }
        // Bytes before shared are identical, so only the tails determine order.
        let previous = self.key.get(entry.shared..).ok_or(SstError::InvalidBlock)?;
        if self.count != 0 && entry.suffix <= previous {
            return Err(SstError::InvalidBlock);
        }
        self.key.truncate(entry.shared);
        self.key.extend_from_slice(entry.suffix);
        self.count += 1;
        Ok(Some(entry.value))
    }
}
