//! Write the point directory and physical IID blocks of a metadata tree.

use rtdb_columnar::frame_digest::frame_digest;
use rtdb_value::{error::Result, timestamp::Timestamp};

use crate::page_directory::PageDirectory;
use crate::run_index::{
    ABSENT_CHILD, LEGACY, MAGIC, PointDirectory, PointNode, Source, invalid, one_parent::OneParent,
    page_leaves::PageLeaves, prefix, run_index_step as step,
};
use super::{LeafColumns, MetadataNode};

impl PointDirectory {
    pub(crate) fn metadata_inventory_bound(&self) -> Result<usize> {
        self.nodes().iter().try_fold(0usize, |bytes, node| {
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

fn put_u32(bytes: &mut Vec<u8>, value: usize) -> Result<()> {
    bytes.extend_from_slice(&u32::try_from(value).map_err(invalid)?.to_le_bytes());
    Ok(())
}

const NOT_ONE_PARENT: &str = "Run index child must precede its parent and have one parent";
const NOT_ONE_LEAF: &str = "Run index leaf must name a page of the file that has no other leaf";
