//! Write the point directory and physical IID blocks of a metadata tree.

use rtdb_columnar::frame_digest::{FRAME_DIGEST_LEN, frame_digest};
use rtdb_value::{error::Result, timestamp::Timestamp};

use crate::page_directory::PageDirectory;
use crate::run_index::{
    ABSENT_CHILD, PointDirectory, Source, invalid, one_parent::OneParent,
    page_leaves::PageLeaves, prefix, run_index_step as step, start_header,
};
use super::{LeafColumns, MetadataNode};

impl PointDirectory {
    pub(crate) fn metadata_inventory_bound(&self) -> Result<usize> {
        self.nodes().iter().try_fold(0usize, |bytes, node| {
            node.inventory_extra(std::mem::size_of::<[Option<usize>; 4]>(), std::mem::size_of::<(Timestamp, usize)>())
                .and_then(|extra| step::count_node(bytes, std::mem::size_of::<MetadataNode>(), extra))
                .ok_or_else(|| invalid("Run index statistics inventory exceeds addressable memory"))
        })
    }

    pub(crate) fn encode<'a>(
        nodes: &'a [MetadataNode], pages: &PageDirectory, source: Source<'a>,
    ) -> Result<(Vec<u8>, Vec<&'a [u8]>)> {
        let mut written = Encoding::begin(nodes, pages, source)?;
        for (at, node) in nodes.iter().enumerate() { written.node(at, node, source)?; }
        written.finish()
    }
}

/// Count the stored widths before copying the directory. The physical IID blocks follow the prefix separately.
fn prefix_capacity(nodes: &[MetadataNode], directory: u32, first: bool) -> Option<usize> {
    let start = (prefix::HEADER as usize).checked_add(directory as usize)?;
    let length = nodes.iter().try_fold(start, |length, node| {
        let payload = match node {
            MetadataNode::Nil => 0,
            MetadataNode::IidBranch(children) => children.len().checked_mul(size_of::<u32>())?,
            MetadataNode::RecencyBranch(children) => children.len()
                .checked_mul(size_of::<i64>() + size_of::<u32>())?.checked_add(size_of::<u32>())?,
            MetadataNode::Leaf { .. } => 2 * size_of::<u32>() + if first { 0 } else { FRAME_DIGEST_LEN },
        };
        step::count_node(length, 1, payload)
    })?;
    let padded = prefix::padded(length)? as usize;
    (padded <= isize::MAX as usize).then_some(padded)
}

/// The prefix of a run index while its nodes are written, and the blocks that follow it.
struct Encoding<'a> {
    bytes: Vec<u8>,
    blocks: Vec<&'a [u8]>,
    leaves: PageLeaves,
    parents: OneParent,
}

impl<'a> Encoding<'a> {
    fn begin(nodes: &[MetadataNode], pages: &PageDirectory, source: Source<'_>) -> Result<Self> {
        let (rewrites, membership) = match source {
            Source::Pages => (false, true),
            Source::Slots(point, _) => (true, point.has_membership()),
        };
        let first = step::keeps_first_format(rewrites, membership);
        let nodes_field = u32::try_from(nodes.len()).map_err(invalid)?;
        let directory = u32::try_from(pages.encoded_len()?).map_err(invalid)?;
        let capacity = prefix_capacity(nodes, directory, first).ok_or_else(|| invalid("Run prefix too large"))?;
        let mut bytes = start_header(first, nodes_field, directory, capacity);
        pages.encode_into(&mut bytes)?;
        Ok(Self {
            bytes,
            blocks: Vec::with_capacity(step::block_count(first, pages.page_count())),
            leaves: PageLeaves::of(pages.page_count()),
            parents: OneParent::of(nodes.len()),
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
        let (block, digest) = match source {
            Source::Pages => {
                let block = columns.physical_iids()?.as_flattened();
                (block, frame_digest([block]))
            }
            Source::Slots(point, original) => {
                let Some(block) = point.iid_block(page)? else { return Ok(()); };
                block.original_block(original)?
            }
        };
        if !step::rows_fill(rows, block.len()) {
            return Err(invalid("Physical IID block differs from the leaf row count"));
        }
        self.bytes.extend_from_slice(&digest);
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

fn put_u32(bytes: &mut Vec<u8>, value: usize) -> Result<()> {
    bytes.extend_from_slice(&u32::try_from(value).map_err(invalid)?.to_le_bytes());
    Ok(())
}

const NOT_ONE_PARENT: &str = "Run index child must precede its parent and have one parent";
const NOT_ONE_LEAF: &str = "Run index leaf must name a page of the file that has no other leaf";

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_storage_encoding::id::{Iid, StatsSeed};
    use rtdb_value::time::Interval;
    use crate::{batch::build_event_batch, event::{StoredEvent, StoredOperation}, metadata::{MetadataBuilder, MetadataFile}};
    use super::*;

    fn two_pages(memory: &Arc<MemoryBudget>) -> (MetadataFile, PageDirectory) {
        let event = |iid| StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None, iid,
            system_from: Timestamp(10), valid_time: Interval::ALL, operation: StoredOperation::DELETE, recency: None,
        };
        let left = build_event_batch(&[event(Iid::MIN), event(Iid::MIN)], None, None).unwrap();
        let right = build_event_batch(&[event(Iid::MAX)], None, None).unwrap();
        let mut builder = MetadataBuilder::new(false, false, StatsSeed::from_subkey(&[4; 32]));
        let a = builder.write_leaf(&left).unwrap();
        let b = builder.write_leaf(&right).unwrap();
        builder.write_iid_branch([Some(a), None, None, Some(b)]).unwrap();
        let data = rtdb_ipc::write_file(&left.schema(), &[left, right], memory).unwrap();
        (builder.finish(1).unwrap().0, PageDirectory::capture_bytes(&data, memory).unwrap())
    }

    #[test]
    fn one_prefix_buffer_holds_the_complete_directory_topology_and_padding() {
        let memory = MemoryBudget::new(1 << 24);
        let (file, pages) = two_pages(&memory);
        let mut nodes = file.nodes().to_vec();
        nodes.push(MetadataNode::Nil);
        nodes.push(MetadataNode::RecencyBranch(vec![(Timestamp(100), 2), (Timestamp::MAX, 3)]));
        let directory = u32::try_from(pages.encoded_len().unwrap()).unwrap();
        let mut written = Encoding::begin(&nodes, &pages, Source::Pages).unwrap();
        let start = written.bytes.as_ptr();
        for (at, node) in nodes.iter().enumerate() { written.node(at, node, Source::Pages).unwrap(); }
        let (bytes, blocks) = written.finish().unwrap();
        assert_eq!(bytes.as_ptr(), start);
        assert_eq!(blocks.len(), 2);
        assert_eq!(prefix_capacity(&nodes, directory, false), Some(bytes.len()));
        assert_eq!(prefix_capacity(&nodes, directory, true), Some(bytes.len() - 2 * FRAME_DIGEST_LEN));
        assert_eq!(prefix_capacity(&nodes, u32::MAX, false), None);
        let bound = PointDirectory::allocation_bound(&bytes).unwrap();
        let point = PointDirectory::decode(&bytes, memory.reserve(bound).unwrap()).unwrap();
        assert_eq!(point.nodes().len(), nodes.len());
    }

    #[test]
    fn an_overlay_borrows_each_verified_block_and_preserves_its_committed_digest() {
        let memory = MemoryBudget::new(1 << 24);
        let (file, pages) = two_pages(&memory);
        let (index, publication) = file.write_run_index(&pages, Vec::new(), &memory).unwrap();
        let prefix = &index[..publication.prefix_length as usize];
        let bound = PointDirectory::allocation_bound(prefix).unwrap();
        let point = PointDirectory::decode(prefix, memory.reserve(bound).unwrap()).unwrap();
        let (written, blocks) = PointDirectory::encode(file.nodes(), &pages, Source::Slots(&point, &index)).unwrap();
        assert_eq!(written, prefix);
        assert_eq!(blocks.len(), 2);
        for (page, bytes) in blocks.into_iter().enumerate() {
            let range = point.iid_block(page).unwrap().unwrap().range();
            let (start, end) = (range.start as usize, range.end as usize);
            assert!(std::ptr::eq(bytes, &index[start..end]));
            let mut damaged = index.clone();
            damaged[end - 1] ^= 1;
            for input in [damaged.as_slice(), &index[..end - 1]] {
                assert!(PointDirectory::encode(file.nodes(), &pages, Source::Slots(&point, input)).is_err());
            }
        }
    }
}
