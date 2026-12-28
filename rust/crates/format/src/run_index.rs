use std::{io::{Read, Seek, SeekFrom}, sync::Arc};

use rtdb_budget::memory::MemoryReservation;
use rtdb_columnar::frame_digest::{FRAME_DIGEST_LEN, frame_digest};
use rtdb_storage_encoding::id::Iid;
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};

use crate::{
    iid_block,
    ipc::PageDecoder,
    trie::proto,
    metadata::{LeafColumns, MetadataNode},
    page_directory::PageDirectory,
};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod one_parent;
use one_parent::OneParent;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod page_leaves;
use page_leaves::PageLeaves;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod header;
use header::Header;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod prefix;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod run_index_step;
use run_index_step as step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod topology;
pub use topology::PointNode;
use topology::ABSENT_CHILD;

const LEGACY: &[u8; 8] = b"RTDBIDX1";
const MAGIC: &[u8; 8] = b"RTDBIDX2";

const _: () = assert!(u64::from_le_bytes(*LEGACY) == header::FIRST && u64::from_le_bytes(*MAGIC) == header::SECOND);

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

    fn original_bytes<'a>(&self, bytes: &'a [u8]) -> Result<&'a [u8]> {
        let block = step::block_place(self.range.start, self.range.end, bytes.len())
            .and_then(|(start, end)| bytes.get(start..end)).ok_or_else(|| damaged("Missing original physical IID block"))?;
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
        if !step::leaves_suffix(self.statistics, length) { return Err(damaged("Run index leaves no statistics suffix")); }
        Ok(self.statistics)
    }

    pub fn nodes(&self) -> &[PointNode] { &self.nodes }
    pub fn root_index(&self) -> Option<usize> { step::root_of(self.nodes.len()) }
    pub fn reservation(&self) -> &Arc<MemoryReservation> { self.pages.reservation() }

    /// Charge the directory at its standalone rate and the topology by its actual inventories.
    pub fn allocation_bound(bytes: &[u8]) -> Result<usize> {
        let Header { nodes, directory, topology, .. } = header::read(bytes).map_err(misread)?;
        let pages = crate::page_directory::encoded_page_count(directory)?;
        // Every node has a tag. The topology reader rejects a larger count before allocating.
        // The extra byte per node and per page covers the parent and leaf marks.
        let nodes = (nodes as usize).min(topology.len());
        let node_size = size_of::<PointNode>() + 1;
        let page_size = size_of::<topology::BlockPlace>() + size_of::<IidBlock>() + 1;
        step::allocation_room(directory.len(), topology.len(), nodes, node_size, pages, page_size)
            .ok_or_else(|| invalid("Run index prefix allocation exceeds addressable memory"))
    }

    pub(crate) fn metadata_inventory_bound(&self) -> Result<usize> {
        self.nodes.iter().try_fold(0usize, |bytes, node| {
            step::count_node(bytes, std::mem::size_of::<MetadataNode>(), inventory_extra(node))
                .ok_or_else(|| invalid("Run index statistics inventory exceeds addressable memory"))
        })
    }

    pub(crate) fn encode<'a>(
        nodes: &'a [MetadataNode], pages: &PageDirectory, source: Source<'a>,
    ) -> Result<(Vec<u8>, Vec<&'a [u8]>)> {
        let mut written = Encoding::begin(nodes.len(), pages, source)?;
        for (at, node) in nodes.iter().enumerate() { written.node(at, node, source)?; }
        written.finish()
    }

    pub fn decode(bytes: &[u8], charge: Arc<MemoryReservation>) -> Result<Self> {
        if !step::covers(charge.bytes(), Self::allocation_bound(bytes)?) {
            return Err(invalid("Run index reservation does not cover its prefix"));
        }
        let Header { exact, nodes, directory, topology } = header::read(bytes).map_err(misread)?;
        let (pages, decoder) = PageDirectory::decode_bytes(directory, charge)?;
        let read = topology::read(topology, nodes as usize, decoder.page_count(), exact, bytes.len() as u64)
            .map_err(|why| damaged(why.reason()))?;
        let mut blocks = read.blocks;
        blocks.sort_unstable_by_key(|block| block.page);
        let blocks = exact.then(|| {
            blocks.into_iter().map(|block| IidBlock { range: block.start..block.end, digest: block.digest }).collect()
        });
        Ok(Self { blocks, statistics: read.end, nodes: read.nodes, pages: Arc::new(pages), decoder: Arc::new(decoder) })
    }
}

/// What a decoded node takes in the inventory of the statistics, beside the node itself.
fn inventory_extra(node: &PointNode) -> usize {
    match node {
        PointNode::Nil => 0,
        PointNode::IidBranch(_) => std::mem::size_of::<[Option<usize>; 4]>(),
        PointNode::RecencyBranch(children) => std::mem::size_of_val(children.as_slice()),
        PointNode::Leaf { .. } => 256,
    }
}

/// The prefix of a run index while its nodes are written, and the blocks that follow it.
struct Encoding<'a> {
    bytes: Vec<u8>,
    blocks: Vec<&'a [u8]>,
    leaves: PageLeaves,
    parents: OneParent,
}

impl<'a> Encoding<'a> {
    fn begin(nodes: usize, pages: &PageDirectory, source: Source<'_>) -> Result<Self> {
        let (rewrites, membership) = match source {
            Source::Pages => (false, true),
            Source::Slots(point, _) => (true, point.has_membership()),
        };
        let first = step::keeps_first_format(rewrites, membership);
        let mut bytes = Vec::new();
        bytes.extend_from_slice(if first { LEGACY } else { MAGIC });
        bytes.extend_from_slice(&[0; 4]);
        put_u32(&mut bytes, nodes)?;
        put_u32(&mut bytes, pages.encoded_len()?)?;
        pages.encode_into(&mut bytes)?;
        Ok(Self {
            bytes,
            blocks: Vec::with_capacity(step::block_count(first, pages.page_count())),
            leaves: PageLeaves::of(pages.page_count()),
            parents: OneParent::of(nodes),
        })
    }

    fn node(&mut self, at: usize, node: &'a MetadataNode, source: Source<'a>) -> Result<()> {
        match node {
            MetadataNode::Nil => {
                self.bytes.push(0);
                Ok(())
            }
            MetadataNode::IidBranch(children) => self.iid_branch(at, children),
            MetadataNode::RecencyBranch(children) => self.recency_branch(at, children),
            MetadataNode::Leaf { data_page_index, columns } => self.leaf(*data_page_index, columns, source),
        }
    }

    fn child(&mut self, child: usize, parent: usize) -> Result<()> {
        if !self.parents.adopt(child, parent) { return Err(invalid(NOT_ONE_PARENT)); }
        put_u32(&mut self.bytes, child)
    }

    fn iid_branch(&mut self, at: usize, children: &[Option<usize>]) -> Result<()> {
        self.bytes.push(1);
        for child in children {
            match child {
                Some(child) => self.child(*child, at)?,
                None => self.bytes.extend_from_slice(&ABSENT_CHILD.to_le_bytes()),
            }
        }
        Ok(())
    }

    fn recency_branch(&mut self, at: usize, children: &[(Timestamp, usize)]) -> Result<()> {
        self.bytes.push(2);
        put_u32(&mut self.bytes, children.len())?;
        for (upper, child) in children {
            self.bytes.extend_from_slice(&upper.0.to_le_bytes());
            self.child(*child, at)?;
        }
        Ok(())
    }

    fn leaf(&mut self, page: usize, columns: &'a LeafColumns, source: Source<'a>) -> Result<()> {
        self.bytes.push(3);
        put_u32(&mut self.bytes, page)?;
        let rows = columns.statistics()?.rows().ok_or_else(|| invalid("Run leaf has no physical IID count"))?;
        let rows = usize::try_from(rows).map_err(invalid)?;
        put_u32(&mut self.bytes, rows)?;
        if !self.leaves.take(page) { return Err(invalid(NOT_ONE_LEAF)); }
        match leaf_block(page, columns, source)? {
            Some(block) => self.block(rows, block),
            None => Ok(()),
        }
    }

    fn block(&mut self, rows: usize, block: &'a [u8]) -> Result<()> {
        if !step::rows_fill(rows, block.len()) {
            return Err(invalid("Physical IID block differs from the leaf row count"));
        }
        self.bytes.extend_from_slice(&frame_digest([block]));
        self.blocks.push(block);
        Ok(())
    }

    fn finish(self) -> Result<(Vec<u8>, Vec<&'a [u8]>)> {
        let Self { mut bytes, blocks, leaves, parents } = self;
        if leaves.missing().is_some() { return Err(invalid("Run index omits a data page")); }
        if parents.orphan().is_some() { return Err(invalid("Run index has a node that its root does not reach")); }
        let length = prefix::padded(bytes.len()).ok_or_else(|| invalid("Run prefix too large"))?;
        bytes.resize(length as usize, 0);
        bytes.get_mut(8..12).ok_or_else(|| invalid("Run prefix has no header"))?.copy_from_slice(&length.to_le_bytes());
        Ok((bytes, blocks))
    }
}

/// The ids of the rows of a leaf. `None` where the file that is rewritten holds no block of them.
fn leaf_block<'a>(page: usize, columns: &'a LeafColumns, source: Source<'a>) -> Result<Option<&'a [u8]>> {
    match source {
        Source::Pages => Ok(Some(columns.physical_iids()?.as_flattened())),
        Source::Slots(point, original) => point.iid_block(page)?.map(|block| block.original_bytes(original)).transpose(),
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

fn put_u32(bytes: &mut Vec<u8>, value: usize) -> Result<()> {
    bytes.extend_from_slice(&u32::try_from(value).map_err(invalid)?.to_le_bytes());
    Ok(())
}

const NOT_ONE_PARENT: &str = "Run index child must precede its parent and have one parent";
const NOT_ONE_LEAF: &str = "Run index leaf must name a page of the file that has no other leaf";

fn unread(error: std::io::Error) -> Anomaly { crate::errors::CORRUPT_RUN_INDEX.unread(error) }

fn damaged(message: impl rtdb_value::error::Wording) -> Anomaly { crate::errors::CORRUPT_RUN_INDEX.says(message) }

fn invalid(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::RUN_INDEX, error.to_string())
}
