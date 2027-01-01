#[path = "planner_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod planner_step;
use planner_step::{self as step, Route};

use std::collections::VecDeque;

use rtdb_format::event::EncodedEvent;
use rtdb_format::{LeafTimes, event::PageEvent, metadata::MetadataNode};
use rtdb_storage_encoding::{id::Iid, time::EventOp};
use rtdb_value::error::Result;
use crate::compact::key::same_time_key;
use super::{EraseTimes, InputMetadata, merge_w33_step, row_heap};

/// A page of one input, with the bounds that its leaf keeps of the times of the rows below the task's path.
#[derive(Clone, Copy)]
pub(super) struct Page { pub segment: usize, pub page: usize, pub times: LeafTimes }

impl Page {
    /// How many of `events` lie outside the bounds of their leaf, so that a read can have passed over them.
    pub fn passed_over(&self, events: &[PageEvent]) -> usize {
        events.iter().filter(|event| !self.times.hold(event.valid_time.lower(), event.valid_time.upper(), event.system_from)).count()
    }
}

/// An unsplit leaf occurs in a contiguous run of tasks in the depth-first walk.
/// Record the page once, in its slot in the first task, and carry it through the last.
pub(super) struct PageStart { slot: usize, through: usize, page: Page }

pub(super) struct Task { pub path: Vec<u8>, width: usize, starts: Box<[PageStart]> }

impl Task {
    /// Expanding a branch never reorders the leaves beside it.
    /// Interleave newly reached pages with the surviving ones in their previous order.
    pub(super) fn requests<'a>(&'a self, number: usize, carried: &mut VecDeque<&'a PageStart>) -> Result<Vec<Page>> {
        if !step::fills_task(carried.len(), self.starts.len(), self.width) { return Err(super::unplaced()); }
        let mut starts = self.starts.iter().peekable();
        let mut pages = Vec::with_capacity(self.width);
        for slot in 0..self.width {
            let entry = starts.next_if(|entry| step::starts_here(entry.slot, slot)).or_else(|| carried.pop_front()).ok_or_else(super::unplaced)?;
            pages.push(entry.page);
            if step::carry_forward(entry.through, number) { carried.push_back(entry); }
        }
        if starts.next().is_some() { return Err(super::unplaced()); }
        Ok(pages)
    }

    #[cfg(test)]
    pub(super) fn starting_pages(&self) -> usize { self.starts.len() }

    #[cfg(test)]
    pub(super) fn single(pages: Vec<Page>) -> Self {
        let starts = pages.into_iter().enumerate().map(|(slot, page)| PageStart { slot, through: 0, page }).collect::<Box<[_]>>();
        Self { path: Vec::new(), width: starts.len(), starts }
    }
}

/// A node of the metadata of one input, which is at place `segment` in the job.
#[derive(Clone, Copy)]
struct Found<'a> { segment: usize, input: &'a InputMetadata, node: &'a MetadataNode, shared: Option<usize> }

fn expand<'a>(segment: usize, input: &'a InputMetadata, index: usize, output: &mut Vec<Found<'a>>) -> Result<()> {
    match input.file.nodes().get(index).ok_or_else(|| crate::invalid("A merge input's metadata has no such node"))? {
        MetadataNode::Nil => (),
        MetadataNode::RecencyBranch(children) => for (_, child) in children { expand(segment, input, *child, output)?; },
        node => output.push(Found { segment, input, node, shared: None }),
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
    let mut shared = Vec::new();
    while let Some((path, mut nodes)) = stack.pop() {
        match step::route(nodes.len(), has_branches(&nodes), &path, part) {
            Route::Pass => {}
            Route::Branch => push_buckets(&mut stack, &path, &mut nodes, &mut shared)?,
            Route::Task => {
                let width = nodes.len();
                let mut starts = Vec::with_capacity(if shared.is_empty() { width } else { 0 });
                for (slot, found) in nodes.into_iter().enumerate() {
                    leaf_page(found, slot, &mut shared, &mut tasks, &mut starts)?;
                }
                tasks.push(Task { path, width, starts: starts.into_boxed_slice() });
            }
        }
    }
    Ok(tasks)
}

/// The first task and the index in its starts of a leaf carried across a split.
type FirstUse = Option<(usize, usize)>;

/// Puts the four buckets below `path` on `stack`, the first one on top.
fn push_buckets<'a>(
    stack: &mut Vec<(Vec<u8>, Vec<Found<'a>>)>, path: &[u8], nodes: &mut [Found<'a>], shared: &mut Vec<FirstUse>,
) -> Result<()> {
    if !step::can_branch(path.len()) { return Err(crate::invalid("Metadata trie exceeds IID width")); }
    for found in nodes.iter_mut() {
        if found.shared.is_none() && matches!(found.node, MetadataNode::Leaf { .. }) {
            found.shared = Some(shared.len());
            shared.push(None);
        }
    }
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

fn leaf_page(found: Found<'_>, slot: usize, shared: &mut [FirstUse], tasks: &mut [Task], starts: &mut Vec<PageStart>) -> Result<()> {
    let number = tasks.len();
    if let Some(index) = found.shared {
        let first = shared.get_mut(index).ok_or_else(super::unplaced)?;
        if let Some((at, entry)) = *first {
            let start = tasks.get_mut(at).and_then(|task| task.starts.get_mut(entry)).ok_or_else(super::unplaced)?;
            start.through = number;
            return Ok(());
        }
        *first = Some((number, starts.len()));
    }
    let MetadataNode::Leaf { data_page_index, columns } = found.node else {
        return Err(crate::invalid("Merge task has a non-leaf node"));
    };
    let page = Page { segment: found.segment, page: *data_page_index, times: columns.statistics()?.times() };
    starts.push(PageStart { slot, through: number, page });
    Ok(())
}

pub(super) struct PageRows {
    pub source_precedence: usize,
    pub events: Vec<PageEvent>,
}

pub(super) struct RowHeap<'a> {
    streams: &'a [PageRows],
    heads: Vec<row_heap::Head>,
    cohort: Option<Cohort>,
}

/// All events of one IID and system time are consecutive in row rank, even across pages.
#[derive(Clone, Copy, Default)]
struct Cohort { following: usize, shared_erase: bool }

#[allow(clippy::indexing_slicing, reason = "The area `compaction_heap` proves that a head names a stream and a row within the lengths given here.")]
impl<'a> RowHeap<'a> {
    pub fn new(streams: &'a [PageRows], erases: EraseTimes) -> Result<Self> {
        let heads = row_heap::from_pages(streams.len(), |stream| streams[stream].events.len(), |head| Self::key(streams, head))
            .ok_or_else(|| crate::invalid("Compaction page is not IID ascending and system-position descending"))?;
        let cohort = match erases { EraseTimes::Ignore => None, EraseTimes::Track => Some(Cohort::default()) };
        Ok(Self { streams, heads, cohort })
    }

    fn key(streams: &[PageRows], (stream, row): row_heap::Head) -> row_heap::Key {
        let page = &streams[stream];
        let event = &page.events[row];
        crate::compact::key::row_key(event.header(), page.source_precedence, event.page_ordinal(), stream)
    }

    /// The first event has just left the heap.
    /// A head beyond its cohort excludes the whole subtree by `row_heap::ordered_from`.
    /// Each tied head contributes exactly its tied page prefix.
    fn count_ties(&self, at: usize, first: &PageEvent, following: &mut usize, erased: &mut bool) {
        let Some(&(stream, row)) = self.heads.get(at) else { return };
        let events = &self.streams[stream].events;
        let time = same_time_key(first);
        if same_time_key(&events[row]) != time { return; }
        for event in events[row..].iter().take_while(|event| same_time_key(event) == time) {
            *following += 1;
            *erased |= event.op == EventOp::Erase;
        }
        if at < self.heads.len() / 2 {
            self.count_ties(2 * at + 1, first, following, erased);
            self.count_ties(2 * at + 2, first, following, erased);
        }
    }

    /// Look ahead once per cohort.
    /// The merge still takes every occurrence from the heap in rank order.
    fn keep_shared_times(&mut self, first: &PageEvent) {
        let Some(mut cohort) = self.cohort else { return; };
        if cohort.following == 0 {
            let mut erased = first.op == EventOp::Erase;
            self.count_ties(0, first, &mut cohort.following, &mut erased);
            cohort.shared_erase = erased && merge_w33_step::is_shared_time(1 + cohort.following);
        } else {
            cohort.following -= 1;
        }
        self.cohort = Some(cohort);
    }

    /// Whether a tracked erase shares the IID and time of the row just taken.
    pub fn shared_erase(&self) -> bool { self.cohort.is_some_and(|cohort| cohort.shared_erase) }

    pub fn next(&mut self) -> Option<row_heap::Head> {
        let streams = self.streams;
        let (stream, _) = *self.heads.first()?;
        let head = row_heap::take_minimum(&mut self.heads, streams[stream].events.len(), |head| Self::key(streams, head));
        self.keep_shared_times(&streams[head.0].events[head.1]);
        Some(head)
    }
}
