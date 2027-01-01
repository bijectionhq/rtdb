use std::{io::{Read, Seek, SeekFrom}, sync::Arc};

use rtdb_budget::memory::MemoryReservation;
use rtdb_columnar::frame_digest::{FRAME_DIGEST_LEN, frame_digest};
use rtdb_storage_encoding::id::Iid;
use rtdb_value::error::{Anomaly, Result};

use crate::{
    iid_block,
    ipc::PageDecoder,
    trie::proto,
    page_directory::{DirectoryInventory, PageDirectory},
};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod one_parent;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod page_leaves;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod header;
use header::Header;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod prefix;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod run_index_step;
use run_index_step as step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod topology;
pub use topology::PointNode;
pub(crate) use topology::ABSENT_CHILD;

pub(crate) use header::start_header;

const _: () = assert!(u64::from_le_bytes(*b"RTDBIDX1") == header::FIRST);
const _: () = assert!(u64::from_le_bytes(*b"RTDBIDX2") == header::SECOND);

pub(crate) fn has_magic(bytes: &[u8]) -> bool { header::begins(bytes) }

/// The topology prefix length is all a catalog records of the meta file beyond its object.
/// The meta file is a sealed unit, and its object's catalog digest is over its sealed bytes, so the catalog, which
/// no erase punctures, holds no digest of the plaintext, whose column bounds a guess could otherwise confirm.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RunIndexRef {
    pub prefix_length: u32,
}

impl RunIndexRef {
    pub fn verify_prefix(&self, bytes: &[u8], length: u64) -> Result<()> {
        self.validate_length(length)?;
        if !step::prefix_matches(bytes.len(), self.prefix_length) {
            return Err(crate::errors::RUN_INDEX_PREFIX.because("Run index prefix differs from its publication"));
        }
        Ok(())
    }

    pub fn validate_length(&self, length: u64) -> Result<()> {
        if !prefix::fits(self.prefix_length, length) { return Err(damaged("Run index prefix is outside its published length")); }
        Ok(())
    }

    pub fn verify(&self, reader: &mut impl Seek, length: u64) -> Result<()> {
        self.validate_length(length)?;
        if reader.seek(SeekFrom::End(0)).map_err(unread)? != length {
            return Err(damaged("Run index differs from its published length"));
        }
        reader.seek(SeekFrom::Start(0)).map_err(unread)?;
        Ok(())
    }
}

impl From<&proto::RunIndex> for RunIndexRef {
    fn from(index: &proto::RunIndex) -> Self {
        Self { prefix_length: index.prefix_length.unwrap_or_default() }
    }
}

impl From<RunIndexRef> for proto::RunIndex {
    fn from(index: RunIndexRef) -> Self {
        Self { prefix_length: Some(index.prefix_length) }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Source<'a> {
    Pages,
    Slots(&'a PointDirectory, &'a [u8]),
}

/// The v2 topology commits to one independently readable sorted block per leaf.
/// Blocks follow the aligned prefix in leaf order, with exactly sixteen bytes per physical row.
/// Their lengths and offsets are derived from the checked topology, never from a second row count.
pub struct IidBlock {
    range: std::ops::Range<u64>,
    digest: [u8; FRAME_DIGEST_LEN],
}

impl IidBlock {
    pub fn range(&self) -> std::ops::Range<u64> { self.range.clone() }

    pub fn verify<'a>(&self, bytes: &'a [u8]) -> Result<Membership<'a>> {
        let (keys, tail) = bytes.as_chunks::<16>();
        if !step::whole_block(self.range.start, self.range.end, bytes.len(), tail.len())
            || frame_digest([bytes]) != self.digest || !iid_block::in_order(keys)
        {
            return Err(damaged("Invalid physical IID block"));
        }
        Ok(Membership(keys))
    }

    /// An overlay can carry the digest forward only with the original block that passes verification.
    pub(crate) fn original_block<'a>(&self, bytes: &'a [u8]) -> Result<(&'a [u8], [u8; FRAME_DIGEST_LEN])> {
        let block = step::block_place(self.range.start, self.range.end, bytes.len())
            .and_then(|(start, end)| bytes.get(start..end)).ok_or_else(|| damaged("Missing original physical IID block"))?;
        self.verify(block)?;
        Ok((block, self.digest))
    }
}

/// A verified block borrows its funded read lease and exposes no list of identities.
pub struct Membership<'a>(&'a [[u8; 16]]);

impl Membership<'_> {
    pub fn contains(&self, iid: Iid) -> bool { iid_block::contains(self.0, &iid.0) }

    pub fn meets(&self, lower: Iid, upper: Iid) -> bool {
        iid_block::meets(self.0, &lower.0, &upper.0)
    }

    /// The caller's sorted selection can span many leaves. Search only candidates in this block's bounds.
    pub fn intersects(&self, keys: &[Iid]) -> bool {
        iid_block::intersects(self.0, keys)
    }

    pub fn fingerprints(&self) -> impl Iterator<Item = u32> + '_ {
        self.0.iter().map(|key| route_fingerprint(Iid(*key)))
    }
}

/// Only a miss is evidence. Collisions must still consult the sealed directory.
#[inline]
pub fn route_fingerprint(iid: Iid) -> u32 {
    let [a, b, c, d, ..] = iid.0;
    u32::from_be_bytes([a, b, c, d]).rotate_left(13) ^ u128::from_be_bytes(iid.0) as u32
}

pub struct PointDirectory {
    blocks: Option<Vec<IidBlock>>,
    statistics: u64,
    nodes: Vec<PointNode>,
    pub pages: Arc<PageDirectory>,
    pub decoder: Arc<PageDecoder>,
}

impl PointDirectory {
    pub fn has_membership(&self) -> bool { self.blocks.is_some() }

    pub fn iid_block(&self, page: usize) -> Result<Option<&IidBlock>> {
        self.blocks.as_ref().map(|blocks| blocks.get(page).ok_or_else(|| invalid("Page outside physical IID directory"))).transpose()
    }

    pub fn statistics_offset(&self, length: u64) -> Result<u64> {
        if !step::leaves_suffix(self.statistics, length) { return Err(damaged("Run index leaves no statistics suffix")); }
        Ok(self.statistics)
    }

    pub fn nodes(&self) -> &[PointNode] { &self.nodes }
    pub fn root_index(&self) -> Option<usize> { step::root_of(self.nodes.len()) }
    pub fn reservation(&self) -> &Arc<MemoryReservation> { self.pages.reservation() }

    /// Charge the directory at its standalone rate and the topology by its actual inventories.
    pub fn allocation_bound(bytes: &[u8]) -> Result<usize> {
        Ok(PointPrefix::read(bytes)?.allocation_bound())
    }

    pub fn decode(bytes: &[u8], charge: Arc<MemoryReservation>) -> Result<Self> {
        PointPrefix::read(bytes)?.decode(charge)
    }
}

/// The immutable prefix borrowed across admission. Only a funded decode materializes its inventories.
pub(crate) struct PointPrefix<'a> {
    header: Header<'a>,
    inventory: DirectoryInventory<'a>,
    length: u64,
    bound: usize,
}

impl<'a> PointPrefix<'a> {
    pub(crate) fn read(bytes: &'a [u8]) -> Result<Self> {
        let header = header::read(bytes).map_err(misread)?;
        let inventory = DirectoryInventory::read(header.directory)?;
        // Every node has a tag. The topology reader rejects a larger count before allocating.
        // The extra byte per node and per page covers the parent and leaf marks.
        let nodes = (header.nodes as usize).min(header.topology.len());
        let node_size = size_of::<PointNode>() + 1;
        let page_size = size_of::<topology::BlockPlace>() + size_of::<IidBlock>() + 1;
        let bound = step::allocation_room(header.directory.len(), header.topology.len(), nodes, node_size, inventory.page_count(), page_size)
            .ok_or_else(|| invalid("Run index prefix allocation exceeds addressable memory"))?;
        Ok(Self { header, inventory, length: bytes.len() as u64, bound })
    }

    pub(crate) fn allocation_bound(&self) -> usize { self.bound }

    pub(crate) fn decode(self, charge: Arc<MemoryReservation>) -> Result<PointDirectory> {
        if !step::covers(charge.bytes(), self.bound) {
            return Err(invalid("Run index reservation does not cover its prefix"));
        }
        let Header { exact, nodes, topology, .. } = self.header;
        let (pages, decoder) = self.inventory.decode(charge)?;
        let read = topology::read(topology, nodes as usize, decoder.page_count(), exact, self.length)
            .map_err(|why| damaged(why.reason()))?;
        let mut blocks = read.blocks;
        blocks.sort_unstable_by_key(|block| block.page);
        let blocks = exact.then(|| {
            blocks.into_iter().map(|block| IidBlock { range: block.start..block.end, digest: block.digest }).collect()
        });
        Ok(PointDirectory { blocks, statistics: read.end, nodes: read.nodes, pages: Arc::new(pages), decoder: Arc::new(decoder) })
    }
}

pub(crate) fn prefix_length(header: &[u8]) -> Result<usize> { Ok(header::length(header).map_err(misread)? as usize) }

fn misread(why: header::Misread) -> Anomaly { damaged(why.reason()) }

pub(crate) struct StatisticsReader<R> {
    inner: R,
    offset: u64,
}

impl<R: Read + Seek> StatisticsReader<R> {
    pub(crate) fn new(mut inner: R, offset: u64) -> std::io::Result<Self> {
        inner.seek(SeekFrom::Start(offset))?;
        Ok(Self { inner, offset })
    }
}

impl<R: Read> Read for StatisticsReader<R> {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> { self.inner.read(buffer) }
}

impl<R: Seek> Seek for StatisticsReader<R> {
    fn seek(&mut self, pos: SeekFrom) -> std::io::Result<u64> {
        let pos = match pos {
            SeekFrom::Start(position) => SeekFrom::Start(step::file_place(self.offset, position).ok_or_else(seek_error)?),
            pos => pos,
        };
        step::statistics_place(self.inner.seek(pos)?, self.offset).ok_or_else(seek_error)
    }
}

fn seek_error() -> std::io::Error { std::io::Error::from(std::io::ErrorKind::InvalidInput) }

fn unread(error: std::io::Error) -> Anomaly { crate::errors::CORRUPT_RUN_INDEX.unread(error) }

fn damaged(message: impl rtdb_value::error::Wording) -> Anomaly { crate::errors::CORRUPT_RUN_INDEX.says(message) }

pub(crate) fn invalid(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::RUN_INDEX, error.to_string())
}
