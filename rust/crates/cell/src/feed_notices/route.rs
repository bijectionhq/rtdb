use std::collections::{BTreeMap, BTreeSet};

use rtdb_log::feed_key::{FeedInterval, MAX_FEED_KEY};

pub(super) const MAX_SPLIT_DEPTH: usize = 32;

#[derive(Clone, Debug, Default)]
pub(super) struct RouteTree {
    roots: BTreeMap<u8, Node>,
}

#[derive(Clone, Debug)]
enum Node {
    Leaf,
    Split {
        mid: Vec<u8>,
        left: Box<Node>,
        right: Box<Node>,
    },
}

impl RouteTree {
    pub(super) fn leaf_for_key(&self, key: &[u8]) -> (FeedInterval, Option<FeedInterval>) {
        let root_byte = key.first().copied().unwrap_or_default();
        let mut current = FeedInterval::root(root_byte);
        let mut parent = None;
        let mut node = self.roots.get(&root_byte);
        while let Some(Node::Split { mid, left, right }) = node {
            let Some([low, high]) = current.split(mid) else { break };
            parent = Some(current);
            if key < mid.as_slice() {
                current = low;
                node = Some(left);
            } else {
                current = high;
                node = Some(right);
            }
        }
        (current, parent)
    }

    pub(super) fn leaves_for_interval(&self, range: &FeedInterval) -> Vec<(FeedInterval, Option<FeedInterval>)> {
        if !range.valid() { return Vec::new(); }
        let mut out = Vec::new();
        for root_byte in range.root_shards() {
            let root_byte = root_byte as u8;
            let root = FeedInterval::root(root_byte);
            if !root.intersects(range) { continue; }
            collect_leaves(self.roots.get(&root_byte), root, None, range, &mut out);
        }
        out
    }

    pub(super) fn record_split(&mut self, target: &FeedInterval, mid: Vec<u8>) -> bool {
        let Some(root_byte) = target.root_byte() else { return false };
        if target.split(&mid).is_none() { return false; }
        let root = FeedInterval::root(root_byte);
        let entry = self.roots.entry(root_byte).or_insert(Node::Leaf);
        insert_split(entry, &root, target, mid, 0)
    }

    pub(super) fn reset_interval(&mut self, interval: &FeedInterval) -> Option<FeedInterval> {
        let root_byte = interval.root_byte()?;
        let root = FeedInterval::root(root_byte);
        if *interval == root { return None; }
        if let Some(node) = self.roots.get_mut(&root_byte)
            && let Some(collapsed) = collapse_parent(node, &root, interval)
        {
            if matches!(self.roots.get(&root_byte), Some(Node::Leaf)) {
                self.roots.remove(&root_byte);
            }
            return Some(collapsed);
        }
        self.roots.remove(&root_byte).map(|_| root)
    }
}

fn collect_leaves(
    node: Option<&Node>,
    current: FeedInterval,
    parent: Option<FeedInterval>,
    range: &FeedInterval,
    out: &mut Vec<(FeedInterval, Option<FeedInterval>)>,
) {
    if let Some(Node::Split { mid, left, right }) = node
        && let Some([low, high]) = current.split(mid)
    {
        if low.intersects(range) {
            collect_leaves(Some(left), low, Some(current.clone()), range, out);
        }
        if high.intersects(range) {
            collect_leaves(Some(right), high, Some(current), range, out);
        }
        return;
    }
    out.push((current, parent));
}

fn insert_split(
    node: &mut Node,
    current: &FeedInterval,
    target: &FeedInterval,
    mid: Vec<u8>,
    depth: usize,
) -> bool {
    if depth >= MAX_SPLIT_DEPTH { return false; }
    if current == target {
        if matches!(node, Node::Split { mid: existing, .. } if *existing == mid) {
            return false;
        }
        *node = Node::Split { mid, left: Box::new(Node::Leaf), right: Box::new(Node::Leaf) };
        return true;
    }
    let Node::Split { mid: split_mid, left, right } = node else { return false };
    let Some([low, high]) = current.split(split_mid) else { return false };
    if low.covers(target) {
        insert_split(left, &low, target, mid, depth + 1)
    } else if high.covers(target) {
        insert_split(right, &high, target, mid, depth + 1)
    } else {
        false
    }
}

fn collapse_parent(node: &mut Node, current: &FeedInterval, target: &FeedInterval) -> Option<FeedInterval> {
    let Node::Split { mid, left, right } = node else { return None };
    let [low, high] = current.split(mid)?;
    if low == *target || high == *target {
        *node = Node::Leaf;
        return Some(current.clone());
    }
    if low.covers(target) {
        collapse_parent(left, &low, target)
    } else if high.covers(target) {
        collapse_parent(right, &high, target)
    } else {
        None
    }
}

pub(super) fn is_root_interval(interval: &FeedInterval) -> bool {
    interval.root_byte().is_some_and(|root| FeedInterval::root(root) == *interval)
}

pub(super) fn valid_parent(parent: &FeedInterval, child: &FeedInterval) -> Option<Vec<u8>> {
    if parent.root_byte().is_none() || child.root_byte().is_none() { return None; }
    if parent.start == child.start {
        let mid = child.end.as_ref()?;
        return parent.split(mid).map(|_| mid.clone());
    }
    if parent.end == child.end {
        return parent.split(&child.start).map(|_| child.start.clone());
    }
    None
}

pub(super) fn rank_key(interval: &FeedInterval) -> String {
    if let Some(root) = interval.root_byte()
        && FeedInterval::root(root) == *interval
    {
        return format!("headfeed/{root:02x}");
    }
    let end = interval.end.as_deref().map(hex).unwrap_or_else(|| "inf".to_owned());
    format!("headfeed/{}-{end}", hex(&interval.start))
}

pub(super) fn choose_split_key(
    interval: &FeedInterval,
    candidates: impl IntoIterator<Item = Vec<u8>>,
) -> Option<Vec<u8>> {
    if !interval.valid() { return None; }
    let distinct: BTreeSet<Vec<u8>> = candidates
        .into_iter()
        .filter(|key| key.len() <= MAX_FEED_KEY && interval.contains(key))
        .collect();
    if distinct.len() < 2 { return None; }
    let interior: Vec<_> = distinct
        .into_iter()
        .filter(|key| key.as_slice() > interval.start.as_slice())
        .collect();
    let mid = interior.get(interior.len() / 2)?.clone();
    interval.split(&mid).map(|_| mid)
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes { write!(out, "{byte:02x}").expect("writing to a string"); }
    out
}
