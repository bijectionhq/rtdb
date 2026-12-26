//! An immutable binary radix tree over fixed-width record keys. A branch
//! splits at the first differing bit, so a checkpoint and any order of edits
//! to the same records yield the same root. Every edit copies just its path.
use std::sync::Arc;
use sha2::{Digest as _, Sha256};

use super::{Digest, Key, FIXED, family_step};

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

fn difference(a: &Key, b: &Key) -> Option<u8> {
    a.iter().zip(b).enumerate().find_map(|(i, (&a, &b))|
        (a != b).then(|| (8 * i + (a ^ b).leading_zeros() as usize) as u8))
}

fn upper(key: &Key, bit: u8) -> bool {
    key[usize::from(bit / 8)] & (128 >> (bit % 8)) != 0
}

impl Node {
    fn record(key: Key, bytes: Arc<[u8]>) -> Arc<Self> {
        let commitment = Sha256::new_with_prefix(b"family/record\0").chain_update(key)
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
        let below = difference(&node.first, &key);
        if let Body::Fork { bit, low, high } = &node.body
            && below.is_none_or(|split| split >= *bit)
        {
            return if upper(&key, *bit) {
                Self::fork(*bit, low.clone(), Self::put(Some(high), key, value))
            } else {
                Self::fork(*bit, Self::put(Some(low), key, value), high.clone())
            };
        }
        let leaf = Self::record(key, value);
        match below {
            None => leaf,
            Some(bit) if upper(&key, bit) => Self::fork(bit, node.clone(), leaf),
            Some(bit) => Self::fork(bit, leaf, node.clone()),
        }
    }

    /// The caller has already established membership.
    pub(super) fn without(&self, key: &Key) -> Option<Arc<Self>> {
        let Body::Fork { bit, low, high } = &self.body else { return None };
        Some(if upper(key, *bit) {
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
            Body::Fork { bit, low, high } => if upper(key, *bit) { high.get(key) } else { low.get(key) },
        }
    }

    pub(super) fn count(&self, start: &Key, end: &Key) -> usize {
        if self.first > *end || self.last < *start { return 0; }
        if self.first >= *start && self.last <= *end { return self.count; }
        match &self.body {
            Body::Record(_) => 1,
            Body::Fork { low, high, .. } => low.count(start, end) + high.count(start, end),
        }
    }

    pub(super) fn visit(&self, start: &Key, end: &Key, emit: &mut impl FnMut(Key, &Arc<[u8]>)) {
        if self.first > *end || self.last < *start { return; }
        match &self.body {
            Body::Record(bytes) => emit(self.first, bytes),
            Body::Fork { low, high, .. } => {
                low.visit(start, end, emit);
                high.visit(start, end, emit);
            }
        }
    }
}

