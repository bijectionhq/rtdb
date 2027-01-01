//! A persistent radix tree of the samples of one statistics axis.

use std::{ops::RangeInclusive, sync::Arc};

use rtdb_storage_encoding::coord::Version;
use rtdb_value::error::Result;
use serde::{Deserialize, Serialize, ser::SerializeMap};

use super::{FREQUENT_TERM_THRESHOLD, Sampled, invalid};
use crate::epochs_step::{self, NodeOverlap};

pub(super) trait AxisValue: Copy + PartialEq {
    fn count(self) -> Option<i128>;
    fn from_count(count: i128) -> Self;

    fn subtract(self, amount: i128) -> Self {
        if amount == 0 { return self; }
        self.count().map_or(self, |count| Self::from_count(count - amount))
    }
}

impl AxisValue for i128 {
    fn count(self) -> Option<i128> { Some(self) }

    fn from_count(count: i128) -> Self { count }
}

impl AxisValue for Option<i128> {
    fn count(self) -> Option<i128> { self }

    fn from_count(count: i128) -> Self { (count >= FREQUENT_TERM_THRESHOLD).then_some(count) }
}

#[derive(Clone, Debug)]
pub(super) struct Samples<T>(Option<Arc<Node<T>>>);

#[derive(Clone, Debug)]
struct Node<T> {
    first: Version,
    last: Version,
    minimum: Option<i128>,
    removed: i128,
    contents: Contents<T>,
}

#[derive(Clone, Debug)]
enum Contents<T> {
    Sample(Sampled<T>),
    Branch(Arc<Node<T>>, Arc<Node<T>>),
}

impl<T: AxisValue> Node<T> {
    fn sample(at: Version, sample: Sampled<T>) -> Arc<Self> {
        Arc::new(Self {
            first: at, last: at, minimum: sample.value.count(), removed: 0, contents: Contents::Sample(sample),
        })
    }

    fn branch(left: Arc<Self>, right: Arc<Self>) -> Arc<Self> {
        Arc::new(Self {
            first: left.first, last: right.last,
            minimum: left.minimum.into_iter().chain(right.minimum).min(),
            removed: 0, contents: Contents::Branch(left, right),
        })
    }

    fn less(node: &Arc<Self>, amount: i128) -> Result<Arc<Self>> {
        let Some(minimum) = node.minimum.filter(|_| amount != 0) else { return Ok(Arc::clone(node)); };
        let value = T::from_count(epochs_step::sample_difference(minimum, amount).ok_or_else(invalid)?);
        let removed = node.removed.checked_add(amount).ok_or_else(invalid)?;
        if let Some(minimum) = value.count() {
            return Ok(Arc::new(Self { minimum: Some(minimum), removed, ..node.as_ref().clone() }));
        }
        Self::retire(node, value, removed)
    }

    fn retire(node: &Arc<Self>, value: T, removed: i128) -> Result<Arc<Self>> {
        // Materialize retired leaves so they neither limit later erasures nor take part in signed give-backs.
        match &node.contents {
            Contents::Sample(sample) => Ok(Self::sample(node.first, Sampled { value, ..*sample })),
            Contents::Branch(left, right) => Ok(Self::branch(Self::less(left, removed)?, Self::less(right, removed)?)),
        }
    }

    #[allow(clippy::expect_used, reason = "`less` took `removed` off the smallest count below this node, so it fits both children.")]
    fn children(&self, left: &Arc<Self>, right: &Arc<Self>) -> (Arc<Self>, Arc<Self>) {
        (Self::less(left, self.removed).expect("left sample minimum"),
         Self::less(right, self.removed).expect("right sample minimum"))
    }

    fn insert(node: &Arc<Self>, at: Version, sample: Sampled<T>) -> Arc<Self> {
        let prefix = (node.first.0 ^ node.last.0).leading_zeros();
        if let Some(before) = epochs_step::outside_prefix((node.first.0 ^ at.0).leading_zeros(), prefix, at.0, node.first.0) {
            let added = Self::sample(at, sample);
            return if before { Self::branch(added, Arc::clone(node)) }
            else { Self::branch(Arc::clone(node), added) };
        }
        Self::insert_inside(node, at, sample, prefix)
    }

    fn insert_inside(node: &Arc<Self>, at: Version, sample: Sampled<T>, prefix: u32) -> Arc<Self> {
        match &node.contents {
            Contents::Sample(_) => Self::sample(at, sample),
            Contents::Branch(left, right) => {
                let bit = 1u64 << (u64::BITS - prefix - 1);
                let (left, right) = node.children(left, right);
                if at.0 & bit == 0 { Self::branch(Self::insert(&left, at, sample), right) }
                else { Self::branch(left, Self::insert(&right, at, sample)) }
            }
        }
    }

    fn subtract(node: &Arc<Self>, samples: &RangeInclusive<Version>, amount: i128) -> Result<Arc<Self>> {
        match epochs_step::sample_node_overlap(node.first.0, node.last.0, samples.start().0, samples.end().0) {
            NodeOverlap::Disjoint => return Ok(Arc::clone(node)),
            NodeOverlap::Covered => return Self::less(node, amount),
            NodeOverlap::Partial => {}
        }
        // One sample has one version, so an overlap covers it.
        let Contents::Branch(left, right) = &node.contents else { return Self::less(node, amount); };
        let (left, right) = node.children(left, right);
        Ok(Self::branch(Self::subtract(&left, samples, amount)?, Self::subtract(&right, samples, amount)?))
    }

    fn keep(node: &Arc<Self>, samples: &RangeInclusive<Version>) -> Option<Arc<Self>> {
        match epochs_step::sample_node_overlap(node.first.0, node.last.0, samples.start().0, samples.end().0) {
            NodeOverlap::Disjoint => return None,
            NodeOverlap::Covered => return Some(Arc::clone(node)),
            NodeOverlap::Partial => {}
        }
        let Contents::Branch(left, right) = &node.contents else { return Some(Arc::clone(node)); };
        let (left, right) = node.children(left, right);
        Self::join_kept(Self::keep(&left, samples), Self::keep(&right, samples))
    }

    fn join_kept(left: Option<Arc<Self>>, right: Option<Arc<Self>>) -> Option<Arc<Self>> {
        match (left, right) {
            (Some(left), Some(right)) => Some(Self::branch(left, right)),
            (None, kept) | (kept, None) => kept,
        }
    }

    fn at(&self, at: Version, removed: i128) -> (Version, Sampled<T>) {
        let removed = removed + self.removed;
        match &self.contents {
            Contents::Sample(sample) => {
                (self.first, Sampled { clock: sample.clock, value: sample.value.subtract(removed) })
            }
            Contents::Branch(left, right) if at >= right.first => right.at(at, removed),
            Contents::Branch(left, _) => left.at(at, removed),
        }
    }

    fn first_after(&self, at: Version) -> Option<Version> {
        if at < self.first { return Some(self.first); }
        let Contents::Branch(left, right) = &self.contents else { return None; };
        if at < left.last { left.first_after(at) } else { right.first_after(at) }
    }

    fn sample_count(&self) -> usize {
        match &self.contents {
            Contents::Sample(_) => 1,
            Contents::Branch(left, right) => left.sample_count() + right.sample_count(),
        }
    }

    fn visit(&self, removed: i128, visit: &mut impl FnMut(Version, Sampled<T>)) {
        let removed = removed + self.removed;
        match &self.contents {
            Contents::Sample(sample) => {
                visit(self.first, Sampled { clock: sample.clock, value: sample.value.subtract(removed) });
            }
            Contents::Branch(left, right) => {
                left.visit(removed, visit);
                right.visit(removed, visit);
            }
        }
    }
}

impl<T: AxisValue> Samples<T> {
    pub(super) fn first(&self) -> Option<Version> { Some(self.0.as_ref()?.first) }

    pub(super) fn last(&self) -> Option<Version> { Some(self.0.as_ref()?.last) }

    pub(super) fn at(&self, at: Version) -> Option<(Version, Sampled<T>)> {
        let node = self.0.as_ref().filter(|node| at >= node.first)?;
        Some(node.at(at, 0))
    }

    pub(super) fn first_after(&self, at: Version) -> Option<Version> {
        self.0.as_ref()?.first_after(at)
    }

    pub(super) fn insert(&mut self, at: Version, sample: Sampled<T>) {
        self.0 = Some(match &self.0 {
            Some(node) => Node::insert(node, at, sample),
            None => Node::sample(at, sample),
        });
    }

    /// Updates covered subtrees lazily, descending across a threshold only to retire newly rare samples.
    /// Subtracts `amount` from every sample in `samples`; a negative `amount` gives back what an earlier subtraction took
    /// (SHARD-v2 R57 §3.1: the anchor applies an owner's signed correction with its sign). Whether a sign is admitted is the
    /// caller's rule: an unsplit place's erase admits only a positive one.
    pub(super) fn subtract(&mut self, samples: RangeInclusive<Version>, amount: i128) -> Result<()> {
        if !epochs_step::sample_range_valid(samples.start().0, samples.end().0, amount) { return Err(invalid()); }
        if let Some(node) = &self.0 { self.0 = Some(Node::subtract(node, &samples, amount)?); }
        Ok(())
    }

    pub(super) fn keep(&mut self, samples: RangeInclusive<Version>) {
        self.0 = self.0.as_ref().and_then(|node| Node::keep(node, &samples));
    }

    pub(super) fn visit(&self, mut visit: impl FnMut(Version, Sampled<T>)) {
        if let Some(node) = &self.0 { node.visit(0, &mut visit); }
    }
}

impl<T: AxisValue + Serialize> Serialize for Samples<T> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        // The checkpoint needs the entry count before the first sample.
        // Count leaves without building a second ordered tree or adding a field to every node.
        let count = self.0.as_ref().map_or(0, |node| node.sample_count());
        let mut map = serializer.serialize_map(Some(count))?;
        let mut result = Ok(());
        self.visit(|at, sample| {
            if result.is_ok() { result = map.serialize_entry(&at, &sample); }
        });
        result?;
        map.end()
    }
}

impl<'de, T: AxisValue + Deserialize<'de>> Deserialize<'de> for Samples<T> {
    fn deserialize<D: serde::Deserializer<'de>>(input: D) -> std::result::Result<Self, D::Error> {
        input.deserialize_map(Self(None))
    }
}

impl<'de, T: AxisValue + Deserialize<'de>> serde::de::Visitor<'de> for Samples<T> {
    type Value = Self;

    fn expecting(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str("sample values and clocks keyed by publication version")
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(mut self, mut entries: A) -> std::result::Result<Self, A::Error> {
        // Grow only for decoded entries. Equal versions replace the previous value in map order.
        while let Some((at, sample)) = entries.next_entry()? {
            self.insert(at, sample);
        }
        Ok(self)
    }
}

impl<T: AxisValue> FromIterator<(Version, Sampled<T>)> for Samples<T> {
    fn from_iter<I: IntoIterator<Item = (Version, Sampled<T>)>>(iter: I) -> Self {
        let mut samples = Self(None);
        for (at, sample) in iter { samples.insert(at, sample); }
        samples
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retired_term_does_not_limit_later_overlapping_erasure() -> Result<()> {
        let mut samples: Samples<_> = [(1, 4096), (2, 4096), (3, 10_000)]
            .into_iter()
            .map(|(at, count)| (Version(at), Sampled { clock: None, value: Some(count) }))
            .collect();

        samples.subtract(Version(1)..=Version(3), 1)?;
        samples.subtract(Version(2)..=Version(3), 4096)?;

        assert_eq!(samples.at(Version(1)).unwrap().1.value, None);
        assert_eq!(samples.at(Version(2)).unwrap().1.value, None);
        assert_eq!(samples.at(Version(3)).unwrap().1.value, Some(5903));
        Ok(())
    }
}
