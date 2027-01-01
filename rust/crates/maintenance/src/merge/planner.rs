#[path = "planner_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod planner_step;
use planner_step::{self as step, Route};

use rtdb_format::event::EncodedEvent;
use rtdb_format::{LeafTimes, event::PageEvent, metadata::MetadataNode};
use rtdb_storage_encoding::id::Iid;
use rtdb_value::error::Result;
use super::{InputMetadata, row_heap};

/// A page of one input, with the bounds that its leaf keeps of the times of the rows below the task's path.
#[derive(Clone, Copy)]
pub(super) struct Page { pub segment: usize, pub page: usize, pub times: LeafTimes }

impl Page {
    /// How many of `events` lie outside the bounds of their leaf, so that a read can have passed over them.
    pub fn passed_over(&self, events: &[PageEvent]) -> usize {
        events.iter().filter(|event| !self.times.hold(event.valid_time.lower(), event.valid_time.upper(), event.system_from)).count()
    }
}

pub(super) struct Task { pub path: Vec<u8>, pub pages: Vec<Page> }

/// A node of the metadata of one input, which is at place `segment` in the job.
#[derive(Clone, Copy)]
struct Found<'a> { segment: usize, input: &'a InputMetadata, node: &'a MetadataNode }

fn expand<'a>(segment: usize, input: &'a InputMetadata, index: usize, output: &mut Vec<Found<'a>>) -> Result<()> {
    match input.file.nodes().get(index).ok_or_else(|| crate::invalid("A merge input's metadata has no such node"))? {
        MetadataNode::Nil => (),
        MetadataNode::RecencyBranch(children) => for (_, child) in children { expand(segment, input, *child, output)?; },
        node => output.push(Found { segment, input, node }),
    }
    Ok(())
}

pub(super) fn matches_path(iid: Iid, path: &[u8]) -> bool { path.iter().enumerate().all(|(depth, expected)| step::same_digit(bucket(iid, depth), *expected)) }

#[allow(clippy::expect_used, reason = "Every caller holds the depth below 64, and a row put in a made-up bucket would be lost.")]
pub(super) fn bucket(iid: Iid, depth: usize) -> u8 {
    rtdb_format::trie::base4_bucket(&iid.0, depth).expect("the compaction path fits in the IID")
}

pub(super) fn plan(inputs: &[InputMetadata], part: &[u8]) -> Result<Vec<Task>> {
    let mut stack = vec![(Vec::new(), roots(inputs, part)?)];
    let mut tasks = Vec::new();
    while let Some((path, nodes)) = stack.pop() {
        match step::route(nodes.len(), has_branches(&nodes), &path, part) {
            Route::Pass => {}
            Route::Branch => push_buckets(&mut stack, &path, &nodes)?,
            Route::Task => tasks.push(Task { path, pages: nodes.into_iter().map(leaf_page).collect::<Result<_>>()? }),
        }
    }
    Ok(tasks)
}

/// Puts the four buckets below `path` on `stack`, the first one on top.
fn push_buckets<'a>(stack: &mut Vec<(Vec<u8>, Vec<Found<'a>>)>, path: &[u8], nodes: &[Found<'a>]) -> Result<()> {
    if !step::can_branch(path.len()) { return Err(crate::invalid("Metadata trie exceeds IID width")); }
    for bucket in (0u8..4).rev() {
        let mut child_path = path.to_vec();
        child_path.push(bucket);
        stack.push((child_path, branch_children(nodes, bucket)?));
    }
    Ok(())
}

/// The root of every input, for a job at the valid path `part`.
fn roots<'a>(inputs: &'a [InputMetadata], part: &[u8]) -> Result<Vec<Found<'a>>> {
    if !step::valid_part(part) { return Err(crate::invalid("Compaction IID path is invalid")); }
    let mut initial = Vec::new();
    for (segment, input) in inputs.iter().enumerate() {
        expand(segment, input, input.file.root_index(), &mut initial)?;
    }
    Ok(initial)
}

fn has_branches(nodes: &[Found<'_>]) -> bool {
    nodes.iter().any(|found| matches!(found.node, MetadataNode::IidBranch(_)))
}

fn branch_children<'a>(nodes: &[Found<'a>], bucket: u8) -> Result<Vec<Found<'a>>> {
    let mut children = Vec::new();
    for found in nodes {
        match found.node {
            MetadataNode::IidBranch(branch) => {
                if let Some(child) = step::child_at(branch, bucket) {
                    expand(found.segment, found.input, child, &mut children)?;
                }
            }
            _ => children.push(*found),
        }
    }
    Ok(children)
}

fn leaf_page(found: Found<'_>) -> Result<Page> {
    let MetadataNode::Leaf { data_page_index, columns } = found.node else {
        return Err(crate::invalid("Merge task has a non-leaf node"));
    };
    Ok(Page { segment: found.segment, page: *data_page_index, times: columns.statistics()?.times() })
}

pub(super) struct PageRows {
    pub source_precedence: usize,
    pub events: Vec<PageEvent>,
}

pub(super) struct RowHeap<'a> {
    streams: &'a [PageRows],
    heads: Vec<row_heap::Head>,
}

#[allow(clippy::indexing_slicing, reason = "The area `compaction_heap` proves that a head names a stream and a row within the lengths given here.")]
impl<'a> RowHeap<'a> {
    pub fn new(streams: &'a [PageRows]) -> Result<Self> {
        let heads = row_heap::from_pages(streams.len(), |stream| streams[stream].events.len(), |head| Self::key(streams, head))
            .ok_or_else(|| crate::invalid("Compaction page is not IID ascending and system-position descending"))?;
        Ok(Self { streams, heads })
    }

    fn key(streams: &[PageRows], (stream, row): row_heap::Head) -> row_heap::Key {
        let page = &streams[stream];
        let event = &page.events[row];
        crate::compact::key::row_key(event.header(), page.source_precedence, event.page_ordinal(), stream)
    }

    pub fn next(&mut self) -> Option<row_heap::Head> {
        let streams = self.streams;
        let (stream, _) = *self.heads.first()?;
        Some(row_heap::take_minimum(&mut self.heads, streams[stream].events.len(), |head| Self::key(streams, head)))
    }
}
