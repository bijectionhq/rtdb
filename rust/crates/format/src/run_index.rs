use std::{io::{Read, Seek, SeekFrom}, sync::Arc};

use rtdb_budget::memory::MemoryReservation;
use rtdb_columnar::frame_digest::{FRAME_DIGEST_LEN, frame_digest};
use rtdb_value::{error::{Anomaly, Result}, id::Iid};

use crate::{
    field, iid_block,
    ipc::PageDecoder,
    trie::proto,
    metadata::MetadataNode,
    page_directory::PageDirectory,
};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(crate) mod one_parent;
use one_parent::OneParent;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(crate) mod page_leaves;
use page_leaves::PageLeaves;
mod prefix;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod topology;
pub use topology::PointNode;
use topology::ABSENT_CHILD;

const LEGACY: &[u8; 8] = b"RTDBIDX1";
const MAGIC: &[u8; 8] = b"RTDBIDX2";

const HEADER_LENGTH: usize = prefix::HEADER as usize;

pub(crate) fn has_magic(bytes: &[u8]) -> bool { bytes.starts_with(MAGIC) || bytes.starts_with(LEGACY) }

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
        if bytes.len() != self.prefix_length as usize {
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
        if bytes.len() as u64 != self.range.end - self.range.start || !tail.is_empty()
            || frame_digest([bytes]) != self.digest || !iid_block::in_order(keys)
        {
            return Err(damaged("Invalid physical IID block"));
        }
        Ok(Membership(keys))
    }

    fn original_bytes<'a>(&self, bytes: &'a [u8]) -> Result<&'a [u8]> {
        let start = usize::try_from(self.range.start).map_err(|error| damaged(error.to_string()))?;
        let end = usize::try_from(self.range.end).map_err(|error| damaged(error.to_string()))?;
        let block = bytes.get(start..end).ok_or_else(|| damaged("Missing original physical IID block"))?;
        self.verify(block)?;
        Ok(block)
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
        if self.statistics >= length { return Err(damaged("Run index leaves no statistics suffix")); }
        Ok(self.statistics)
    }

    pub fn nodes(&self) -> &[PointNode] { &self.nodes }
    pub fn root_index(&self) -> Option<usize> { self.nodes.len().checked_sub(1) }
    pub fn reservation(&self) -> &Arc<MemoryReservation> { self.pages.reservation() }

    pub fn allocation_bound(length: usize) -> Result<usize> {
        length.checked_mul(52).and_then(|bytes| bytes.checked_add(65_536))
            .ok_or_else(|| invalid("Run index prefix allocation exceeds addressable memory"))
    }

    pub(crate) fn metadata_inventory_bound(&self) -> Result<usize> {
        self.nodes.iter().try_fold(0usize, |bytes, node| {
            let extra = match node {
                PointNode::Nil => 0,
                PointNode::IidBranch(_) => std::mem::size_of::<[Option<usize>; 4]>(),
                PointNode::RecencyBranch(children) => std::mem::size_of_val(children.as_slice()),
                PointNode::Leaf { .. } => 256,
            };
            bytes.checked_add(std::mem::size_of::<MetadataNode>() + extra)
                .ok_or_else(|| invalid("Run index statistics inventory exceeds addressable memory"))
        })
    }

    pub(crate) fn encode<'a>(
        nodes: &'a [MetadataNode], pages: &PageDirectory, source: Source<'a>,
    ) -> Result<(Vec<u8>, Vec<&'a [u8]>)> {
        let legacy = matches!(source, Source::Slots(point, _) if point.blocks.is_none());
        let mut blocks = Vec::with_capacity(if legacy { 0 } else { pages.page_count() });
        let mut leaves = PageLeaves::of(pages.page_count());
        let mut bytes = Vec::new();
        bytes.extend_from_slice(if legacy { LEGACY } else { MAGIC });
        bytes.extend_from_slice(&[0; 4]);
        put_u32(&mut bytes, nodes.len())?;
        put_u32(&mut bytes, pages.encoded_len()?)?;
        pages.encode_into(&mut bytes)?;
        let mut parents = OneParent::of(nodes.len());
        for (parent, node) in nodes.iter().enumerate() {
            let mut adopt = |child: usize| {
                if parents.adopt(child, parent) { Ok(child) } else { Err(invalid(NOT_ONE_PARENT)) }
            };
            match node {
                MetadataNode::Nil => bytes.push(0),
                MetadataNode::IidBranch(children) => {
                    bytes.push(1);
                    for child in children {
                        match child {
                            Some(child) => put_u32(&mut bytes, adopt(*child)?)?,
                            None => bytes.extend_from_slice(&ABSENT_CHILD.to_le_bytes()),
                        }
                    }
                }
                MetadataNode::RecencyBranch(children) => {
                    bytes.push(2);
                    put_u32(&mut bytes, children.len())?;
                    for (upper, child) in children {
                        bytes.extend_from_slice(&upper.0.to_le_bytes());
                        put_u32(&mut bytes, adopt(*child)?)?;
                    }
                }
                MetadataNode::Leaf { data_page_index, columns } => {
                    bytes.push(3);
                    put_u32(&mut bytes, *data_page_index)?;
                    let rows = columns.statistics()?.rows()
                        .ok_or_else(|| invalid("Run leaf has no physical IID count"))?;
                    let rows = usize::try_from(rows).map_err(invalid)?;
                    put_u32(&mut bytes, rows)?;
                    let page = *data_page_index;
                    if !leaves.take(page) { return Err(invalid(NOT_ONE_LEAF)); }
                    let block = match source {
                        Source::Pages => Some(columns.physical_iids()?.as_flattened()),
                        Source::Slots(point, original) => point.iid_block(page)?
                            .map(|block| block.original_bytes(original)).transpose()?,
                    };
                    if let Some(block) = block {
                        if rows.checked_mul(16) != Some(block.len()) {
                            return Err(invalid("Physical IID block differs from the leaf row count"));
                        }
                        bytes.extend_from_slice(&frame_digest([block]));
                        blocks.push(block);
                    }
                }
            }
        }
        if leaves.missing().is_some() { return Err(invalid("Run index omits a data page")); }
        if parents.orphan().is_some() { return Err(invalid("Run index has a node that its root does not reach")); }
        let length = prefix::padded(bytes.len()).ok_or_else(|| invalid("Run prefix too large"))?;
        bytes.resize(length as usize, 0);
        bytes.get_mut(8..12).ok_or_else(|| invalid("Run prefix has no header"))?.copy_from_slice(&length.to_le_bytes());
        Ok((bytes, blocks))
    }

    pub fn decode(bytes: &[u8], charge: Arc<MemoryReservation>) -> Result<Self> {
        if charge.bytes() < Self::allocation_bound(bytes.len())? {
            return Err(invalid("Run index reservation does not cover its prefix"));
        }
        let (header, body) = bytes.split_first_chunk::<HEADER_LENGTH>().ok_or_else(|| damaged("Run index header is truncated"))?;
        if !has_magic(header) || prefix_length(header)? != bytes.len() {
            return Err(damaged("Invalid run index prefix header"));
        }
        let exact = header.starts_with(MAGIC);
        let mut header = header.get(12..).unwrap_or_default();
        let node_count = take_u32(&mut header)? as usize;
        let directory_length = take_u32(&mut header)? as usize;
        let (directory, topology) = body.split_at_checked(directory_length)
            .ok_or_else(|| damaged("Run index directory is truncated"))?;
        let (pages, decoder) = PageDirectory::decode_bytes(directory, charge)?;
        let read = topology::read(topology, node_count, decoder.page_count(), exact, bytes.len() as u64)
            .map_err(|why| damaged(why.reason()))?;
        let mut blocks = read.blocks;
        blocks.sort_unstable_by_key(|block| block.page);
        let blocks = exact.then(|| {
            blocks.into_iter().map(|block| IidBlock { range: block.start..block.end, digest: block.digest }).collect()
        });
        Ok(Self { blocks, statistics: read.end, nodes: read.nodes, pages: Arc::new(pages), decoder: Arc::new(decoder) })
    }
}

pub(crate) fn prefix_length(header: &[u8]) -> Result<usize> {
    let mut after_magic = header.get(MAGIC.len()..).unwrap_or_default();
    let length = field::u32_le(&mut after_magic).ok_or_else(|| damaged("Run index header is truncated"))?;
    if !prefix::is_formed(length) { return Err(damaged("Run index prefix has an invalid length")); }
    Ok(length as usize)
}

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
            SeekFrom::Start(position) => SeekFrom::Start(self.offset.checked_add(position).ok_or_else(seek_error)?),
            pos => pos,
        };
        self.inner.seek(pos)?.checked_sub(self.offset).ok_or_else(seek_error)
    }
}

fn seek_error() -> std::io::Error { std::io::Error::from(std::io::ErrorKind::InvalidInput) }

fn put_u32(bytes: &mut Vec<u8>, value: usize) -> Result<()> {
    bytes.extend_from_slice(&u32::try_from(value).map_err(invalid)?.to_le_bytes());
    Ok(())
}

fn take_u32(bytes: &mut &[u8]) -> Result<u32> { field::u32_le(bytes).ok_or_else(|| damaged("Run index topology is truncated")) }

const NOT_ONE_PARENT: &str = "Run index child must precede its parent and have one parent";
const NOT_ONE_LEAF: &str = "Run index leaf must name a page of the file that has no other leaf";

fn unread(error: std::io::Error) -> Anomaly { crate::errors::CORRUPT_RUN_INDEX.unread(error) }

fn damaged(message: impl rtdb_value::error::Wording) -> Anomaly { crate::errors::CORRUPT_RUN_INDEX.says(message) }

fn invalid(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::RUN_INDEX, error.to_string())
}
