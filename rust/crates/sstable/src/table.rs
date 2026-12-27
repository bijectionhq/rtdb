//! Data blocks, a blocked Bloom filter, a sparse last-key index and a fixed footer.

use std::{mem, ops::Range, slice, sync::OnceLock};

use sha2::{Digest, Sha256};

use crate::{
    block::Cursor,
    bloom::{self, Bloom, BloomHash},
    verify_checksum, BlockBuilder, BlockReader, Result, SstError, BLOCK_SIZE, DIGEST_SIZE,
    RESTART_INTERVAL,
};

const MAGIC: &[u8; 8] = b"BIJSST01";
const FOOTER_SIZE: usize = 64;

mod table_step;

use table_step::Place;

// `table_step::least_bytes` counts with these two.
const _: () = assert!(DIGEST_SIZE == 32 && RESTART_INTERVAL == 16);

fn read_u32(input: &mut &[u8]) -> Option<u32> {
    let (word, rest) = input.split_first_chunk::<4>()?;
    *input = rest;
    Some(u32::from_le_bytes(*word))
}

#[derive(Clone, Copy)]
struct BlockHandle {
    offset: u32,
    len: u32,
}

impl BlockHandle {
    fn new(offset: usize, len: usize) -> Result<Self> {
        let (offset, len) = table_step::part(offset, len).ok_or(SstError::TableTooLarge)?;
        Ok(Self { offset, len })
    }

    fn write(self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.offset.to_le_bytes());
        out.extend_from_slice(&self.len.to_le_bytes());
    }

    fn read(input: &mut &[u8]) -> Option<Self> {
        Some(Self {
            offset: read_u32(input)?,
            len: read_u32(input)?,
        })
    }

    // Peel off the metadata in reverse file order, ruling out gaps, overlap
    // and references into the footer before following any data handles.
    fn split_tail(self, bytes: &[u8]) -> Result<(&[u8], &[u8])> {
        let (prefix, tail) = bytes
            .split_at_checked(self.offset as usize)
            .ok_or(SstError::InvalidFooter)?;
        if !table_step::fills(tail.len(), self.len) {
            return Err(SstError::InvalidFooter);
        }
        Ok((prefix, verify_checksum(tail)?))
    }
}

fn append_metadata(file: &mut Vec<u8>, body: &[u8]) -> Result<BlockHandle> {
    let handle = BlockHandle::new(file.len(), body.len() + DIGEST_SIZE)?;
    file.extend_from_slice(body);
    file.extend_from_slice(&Sha256::digest(body));
    Ok(handle)
}

/// Builds a table in strictly increasing byte order.
#[derive(Default)]
pub struct SstBuilder {
    file: Vec<u8>,
    block: BlockBuilder,
    index: Vec<u8>,
    hashes: Vec<BloomHash>,
}

impl SstBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        match self.block.add(key, value) {
            Ok(()) => {},
            Err(error)
                if table_step::starts_block(
                    error == SstError::BlockFull,
                    self.block.is_empty(),
                ) =>
            {
                // Check the standalone size before committing the old block.
                let mut next = BlockBuilder::new();
                next.add(key, value)?;
                self.flush(next)?;
            },
            Err(error) => return Err(error),
        }
        self.hashes.push(BloomHash::new(key));
        Ok(())
    }

    fn flush(&mut self, next: BlockBuilder) -> Result<()> {
        let handle = BlockHandle::new(self.file.len(), self.block.encoded_len())?;
        let block = mem::replace(&mut self.block, next);
        self.index
            .extend_from_slice(&(block.last_key().len() as u32).to_le_bytes());
        self.index.extend_from_slice(block.last_key());
        handle.write(&mut self.index);
        self.index
            .extend_from_slice(&(block.len() as u32).to_le_bytes());
        self.file.extend_from_slice(&block.finish());
        Ok(())
    }

    pub fn finish(mut self) -> Result<Vec<u8>> {
        if !self.block.is_empty() {
            self.flush(BlockBuilder::new())?;
        }
        let filter = append_metadata(&mut self.file, &bloom::build(&self.hashes)?)?;
        let index = append_metadata(&mut self.file, &self.index)?;
        let mut footer = Vec::with_capacity(FOOTER_SIZE - DIGEST_SIZE);
        footer.extend_from_slice(MAGIC);
        index.write(&mut footer);
        filter.write(&mut footer);
        footer.extend_from_slice(&(self.hashes.len() as u64).to_le_bytes());
        append_metadata(&mut self.file, &footer)?;
        Ok(self.file)
    }
}

struct IndexEntry<'a> {
    previous_last: Option<&'a [u8]>,
    last_key: &'a [u8],
    bytes: &'a [u8],
    count: u32,
    verified: OnceLock<Result<BlockReader<'a>>>,
}

impl<'a> IndexEntry<'a> {
    fn block(&self) -> Result<BlockReader<'a>> {
        *self.verified.get_or_init(|| {
            let (block, last) = BlockReader::decode(self.bytes)?;
            let same_last = last.as_slice() == self.last_key;
            if !table_step::is_as_indexed(block.len(), self.count, same_last) {
                return Err(SstError::InvalidIndex);
            }
            let above = match self.previous_last {
                Some(lower) => Some(block.first_key()? > lower),
                None => None,
            };
            if !table_step::keeps_order(above) {
                return Err(SstError::InvalidIndex);
            }
            Ok(block)
        })
    }
}

/// Takes the next entry off `index` and its block, which starts at `start` in the data, off `remaining`.
fn read_entry<'a>(
    index: &mut &'a [u8],
    remaining: &mut &'a [u8],
    start: usize,
    previous_last: Option<&'a [u8]>,
) -> Result<IndexEntry<'a>> {
    let len = read_u32(index).ok_or(SstError::InvalidIndex)?;
    let (last_key, rest) = index
        .split_at_checked(len as usize)
        .ok_or(SstError::InvalidIndex)?;
    *index = rest;
    let handle = BlockHandle::read(index).ok_or(SstError::InvalidIndex)?;
    let count = read_u32(index).ok_or(SstError::InvalidIndex)?;
    let least = table_step::least_bytes(count, len);
    if !table_step::names_block(handle.offset, start, handle.len, least, BLOCK_SIZE, count)
        || !table_step::keeps_order(previous_last.map(|lower| last_key > lower))
    {
        return Err(SstError::InvalidIndex);
    }
    let (bytes, tail) = remaining
        .split_at_checked(handle.len as usize)
        .ok_or(SstError::InvalidIndex)?;
    *remaining = tail;
    Ok(IndexEntry {
        previous_last,
        last_key,
        bytes,
        count,
        verified: OnceLock::new(),
    })
}

fn read_index<'a>(
    mut index: &'a [u8],
    data: &'a [u8],
    entries: u64,
) -> Result<Vec<IndexEntry<'a>>> {
    let mut blocks = Vec::new();
    let mut previous_last = None;
    let mut total = 0;
    let mut remaining = data;
    while !index.is_empty() {
        let start = data.len() - remaining.len();
        let entry = read_entry(&mut index, &mut remaining, start, previous_last)?;
        total = table_step::counted(total, entry.count).ok_or(SstError::InvalidIndex)?;
        previous_last = Some(entry.last_key);
        blocks.push(entry);
    }
    if !table_step::is_covered(remaining.len(), total, entries) {
        return Err(SstError::InvalidIndex);
    }
    Ok(blocks)
}

/// A borrowing reader. Metadata is verified on open, data on first access.
pub struct SstReader<'a> {
    index: Vec<IndexEntry<'a>>,
    filter: Bloom<'a>,
    count: u64,
}

impl<'a> SstReader<'a> {
    pub fn open(bytes: &'a [u8]) -> Result<Self> {
        if !table_step::is_addressable(bytes.len()) {
            return Err(SstError::TableTooLarge);
        }
        let (body, footer) = bytes
            .split_last_chunk::<FOOTER_SIZE>()
            .ok_or(SstError::InvalidFooter)?;
        let mut fields = verify_checksum(footer)?
            .strip_prefix(MAGIC)
            .ok_or(SstError::InvalidFooter)?;
        let index_handle = BlockHandle::read(&mut fields).ok_or(SstError::InvalidFooter)?;
        let filter_handle = BlockHandle::read(&mut fields).ok_or(SstError::InvalidFooter)?;
        let count = u64::from_le_bytes(fields.try_into().map_err(|_| SstError::InvalidFooter)?);
        let (prefix, index) = index_handle.split_tail(body)?;
        let (data, bits) = filter_handle.split_tail(prefix)?;
        let filter = Bloom::open(bits, count)?;
        let index = read_index(index, data, count)?;
        Ok(Self {
            index,
            filter,
            count,
        })
    }

    pub fn len(&self) -> u64 {
        self.count
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    pub fn block_count(&self) -> usize {
        self.index.len()
    }

    /// A positive hint still requires an exact lookup.
    pub fn may_contain(&self, key: &[u8]) -> bool {
        self.filter.may_contain(key)
    }

    fn lower_bound(&self, key: &[u8]) -> usize {
        self.index.partition_point(|entry| entry.last_key < key)
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<&'a [u8]>> {
        if !self.may_contain(key) {
            return Ok(None);
        }
        let Some(entry) = self.index.get(self.lower_bound(key)) else {
            return Ok(None);
        };
        entry.block()?.get(key)
    }

    /// Stream `[start, end)` in byte order. A corrupt block yields one error
    /// and terminates the scan. Empty or reversed bounds yield no entries.
    pub fn range<'r>(&'r self, bounds: Range<&'r [u8]>) -> SstRange<'r, 'a> {
        let (_, blocks) = self.index.split_at(self.lower_bound(bounds.start));
        SstRange {
            blocks: blocks.iter(),
            cursor: None,
            done: bounds.start >= bounds.end,
            bounds,
        }
    }
}

/// Keys are reconstructed as needed. Values borrow the original table.
pub struct SstRange<'r, 'a> {
    blocks: slice::Iter<'r, IndexEntry<'a>>,
    cursor: Option<Cursor<'a>>,
    bounds: Range<&'r [u8]>,
    done: bool,
}

impl<'a> SstRange<'_, 'a> {
    fn step(&mut self) -> Result<Option<(Vec<u8>, &'a [u8])>> {
        loop {
            if let Some(cursor) = &mut self.cursor {
                while let Some(value) = cursor.advance()? {
                    let key = cursor.key.as_slice();
                    match table_step::place(key >= self.bounds.start, key >= self.bounds.end) {
                        Place::Past => return Ok(None),
                        Place::Within => return Ok(Some((cursor.key.clone(), value))),
                        Place::Before => {},
                    }
                }
            }
            let Some(entry) = self.blocks.next() else {
                return Ok(None);
            };
            let block = entry.block()?;
            // Only the first block can straddle the lower bound.
            self.cursor = Some(if self.cursor.is_none() {
                block.seek(self.bounds.start)?
            } else {
                block.cursor()
            });
        }
    }
}

impl<'a> Iterator for SstRange<'_, 'a> {
    type Item = Result<(Vec<u8>, &'a [u8])>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let item = self.step().transpose();
        self.done = table_step::is_over(item.as_ref().map(Result::is_ok));
        item
    }
}
