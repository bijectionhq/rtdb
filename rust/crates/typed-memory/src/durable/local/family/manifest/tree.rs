//! An immutable binary radix tree over fixed-width record keys. A branch
//! splits at the first differing bit, so a checkpoint and any order of edits
//! to the same records yield the same root. Every edit copies just its path.
use std::sync::Arc;
use sha2::{Digest as _, Sha256};

use super::{Digest, Key, FIXED, family_step};

#[path = "tree_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod tree_step;
use tree_step::{Overlap, Placed};

pub(super) struct Node {
    first: Key,
    last: Key,
    pub(super) commitment: Digest,
    pub(super) extent: usize,
    count: usize,
    body: Body,
}

enum Body {
    Record(Arc<[u8]>),
    Fork { bit: u8, low: Arc<Node>, high: Arc<Node> },
}

impl Node {
    fn record(key: Key, bytes: Arc<[u8]>) -> Arc<Self> {
        // Detached managed checkpoints also need the family format fence.
        let commitment = Sha256::new_with_prefix(super::super::DOMAIN).chain_update(b"family/record\0").chain_update(key)
            .chain_update(&*bytes).finalize().into();
        Arc::new(Self {
            first: key, last: key, commitment, extent: family_step::manifest_extent(FIXED, bytes.len()),
            count: 1, body: Body::Record(bytes),
        })
    }

    fn fork(bit: u8, low: Arc<Self>, high: Arc<Self>) -> Arc<Self> {
        let commitment = Sha256::new_with_prefix(b"family/fork\0").chain_update([bit])
            .chain_update(low.commitment).chain_update(high.commitment).finalize().into();
        Arc::new(Self {
            first: low.first, last: high.last, commitment, extent: family_step::manifest_extent(low.extent, high.extent),
            count: low.count + high.count, body: Body::Fork { bit, low, high },
        })
    }

    pub(super) fn put(old: Option<&Arc<Self>>, key: Key, value: Arc<[u8]>) -> Arc<Self> {
        let Some(node) = old else { return Self::record(key, value) };
        let split = tree_step::difference(&node.first, &key);
        match &node.body {
            Body::Fork { bit, low, high } if tree_step::descends(split, *bit) => Self::put_under(*bit, low, high, key, value),
            _ => Self::put_beside(node, split, key, value),
        }
    }

    /// The branch with the record put on the side of its key.
    fn put_under(bit: u8, low: &Arc<Self>, high: &Arc<Self>, key: Key, value: Arc<[u8]>) -> Arc<Self> {
        if tree_step::upper(&key, bit) {
            Self::fork(bit, low.clone(), Self::put(Some(high), key, value))
        } else {
            Self::fork(bit, Self::put(Some(low), key, value), high.clone())
        }
    }

    /// The record in place of `node`, or a new branch over both.
    fn put_beside(node: &Arc<Self>, split: Option<u8>, key: Key, value: Arc<[u8]>) -> Arc<Self> {
        let place = tree_step::placed(split, &key);
        let leaf = Self::record(key, value);
        match place {
            Placed::Replaces => leaf,
            Placed::Above(bit) => Self::fork(bit, node.clone(), leaf),
            Placed::Below(bit) => Self::fork(bit, leaf, node.clone()),
        }
    }

    /// The caller has already established membership.
    pub(super) fn without(&self, key: &Key) -> Option<Arc<Self>> {
        let Body::Fork { bit, low, high } = &self.body else { return None };
        Some(if tree_step::upper(key, *bit) {
            match high.without(key) {
                Some(child) => Self::fork(*bit, low.clone(), child),
                None => low.clone(),
            }
        } else {
            match low.without(key) {
                Some(child) => Self::fork(*bit, child, high.clone()),
                None => high.clone(),
            }
        })
    }

    pub(super) fn get(&self, key: &Key) -> Option<&Arc<[u8]>> {
        match &self.body {
            Body::Record(bytes) => (self.first == *key).then_some(bytes),
            Body::Fork { bit, low, high } => if tree_step::upper(key, *bit) { high.get(key) } else { low.get(key) },
        }
    }

    pub(super) fn count(&self, start: &Key, end: &Key) -> usize {
        match tree_step::overlap(self.first > *end, self.last < *start, self.first >= *start, self.last <= *end) {
            Overlap::Apart => 0,
            Overlap::Whole => self.count,
            Overlap::Partial => self.count_within(start, end),
        }
    }

    fn count_within(&self, start: &Key, end: &Key) -> usize {
        match &self.body {
            Body::Record(_) => 1,
            Body::Fork { low, high, .. } => tree_step::counted(low.count(start, end), high.count(start, end)),
        }
    }

    pub(super) fn visit(&self, start: &Key, end: &Key, emit: &mut impl FnMut(Key, &Arc<[u8]>)) {
        if tree_step::is_apart(self.first > *end, self.last < *start) { return; }
        match &self.body {
            Body::Record(bytes) => emit(self.first, bytes),
            Body::Fork { low, high, .. } => {
                low.visit(start, end, emit);
                high.visit(start, end, emit);
            }
        }
    }
}
