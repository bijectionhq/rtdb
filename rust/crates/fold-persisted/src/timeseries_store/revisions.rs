//! A persistent ordered index whose projections share revision identities,
//! never the source payload. A write takes a new identity before exposing
//! mutable access. A checkpoint can therefore diff any two branches.
use imbl::{OrdMap, ordmap::DiffItem};
use std::{ops::{Index, RangeBounds}, sync::Arc};

#[path = "revisions_w43_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod revisions_w43_step;
use revisions_w43_step::Rewrite;

#[derive(Clone, Debug)]
struct Identity(Arc<()>);

impl Default for Identity {
    fn default() -> Self { Self(Arc::new(())) }
}

impl PartialEq for Identity {
    fn eq(&self, other: &Self) -> bool { Arc::ptr_eq(&self.0, &other.0) }
}

/// The identity tree is shared verbatim across raw and projected forms.
/// Only the payload tree has different leaves in the two representations.
#[derive(Clone, Debug)]
pub struct Revisions<K: Ord + Clone, V> {
    identities: OrdMap<K, Identity>,
    payloads: OrdMap<K, Arc<V>>,
}

impl<K: Ord + Clone, V> Default for Revisions<K, V> {
    fn default() -> Self { Self { identities: OrdMap::new(), payloads: OrdMap::new() } }
}

impl<K: Ord + Clone, V: PartialEq> PartialEq for Revisions<K, V> {
    fn eq(&self, other: &Self) -> bool { self.payloads == other.payloads }
}
impl<K: Ord + Clone, V: Eq> Eq for Revisions<K, V> {}

impl<K: Ord + Clone, V> Index<&K> for Revisions<K, V> {
    type Output = V;
    fn index(&self, key: &K) -> &V { self.payloads.index(key).as_ref() }
}

impl<K: Ord + Clone, V: Clone> Revisions<K, V> {
    pub fn len(&self) -> usize { self.payloads.len() }
    pub fn is_empty(&self) -> bool { self.payloads.is_empty() }
    pub fn contains_key(&self, key: &K) -> bool { self.payloads.contains_key(key) }
    pub fn get(&self, key: &K) -> Option<&V> { self.payloads.get(key).map(Arc::as_ref) }
    pub fn keys(&self) -> impl Iterator<Item = &K> { self.payloads.keys() }
    pub fn values(&self) -> impl Iterator<Item = &V> { self.payloads.values().map(Arc::as_ref) }
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = (&K, &V)> {
        self.payloads.iter().map(|(key, value)| (key, value.as_ref()))
    }
    pub fn range(&self, bounds: impl RangeBounds<K>) -> impl DoubleEndedIterator<Item = (&K, &V)> {
        self.payloads.range::<_, K>(bounds).map(|(key, value)| (key, value.as_ref()))
    }

    pub(super) fn insert(&mut self, key: K, value: V) -> bool {
        self.identities.insert(key.clone(), Identity::default());
        self.payloads.insert(key, Arc::new(value)).is_some()
    }

    pub(super) fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        let value = self.payloads.get_mut(key)?;
        self.identities.insert(key.clone(), Identity::default());
        Some(Arc::make_mut(value))
    }

    pub(super) fn ensure(&mut self, key: K, new: impl FnOnce() -> V) -> &mut V {
        self.identities.insert(key.clone(), Identity::default());
        Arc::make_mut(self.payloads.entry(key).or_insert_with(|| Arc::new(new())))
    }

    pub(super) fn remove(&mut self, key: &K) {
        self.payloads.remove(key);
        self.identities.remove(key);
    }

    pub(super) fn retain(&mut self, mut keep: impl FnMut(&K, &V) -> bool) {
        for (key, value) in self.clone().iter() {
            if !keep(key, value) { self.remove(key); }
        }
    }

    pub(super) fn changed<'a>(&'a self, old: &'a Self) -> impl Iterator<Item = &'a K> {
        old.identities.diff(&self.identities).map(|change| match change {
            DiffItem::Add(key, _) | DiffItem::Remove(key, _) | DiffItem::Update { new: (key, _), .. } => key,
        })
    }

    /// Rebase a physical rewrite on its input. Unchanged payloads keep
    /// both their original identities and the shared paths to those identities.
    pub(super) fn reuse(&mut self, old: &Self, same: impl Fn(&V, &V) -> bool) {
        let mut revisions = old.clone();
        for key in self.changed(old) {
            let current = self.get(key);
            let unchanged = current.zip(old.get(key)).is_some_and(|(new, prior)| same(new, prior));
            match revisions_w43_step::rewrite(current.is_some(), unchanged) {
                Rewrite::Reuse => {}
                Rewrite::Replace => {
                    revisions.identities.insert(key.clone(), self.identities.index(key).clone());
                    revisions.payloads.insert(key.clone(), self.payloads.index(key).clone());
                }
                Rewrite::Remove => revisions.remove(key),
            }
        }
        *self = revisions;
    }

    pub(super) fn projection(&self, old: &Self, mut project: impl FnMut(&K, Option<&V>, Option<&V>)
        -> rtdb_value::error::Result<Option<V>>) -> rtdb_value::error::Result<Self>
    {
        let mut payloads = old.payloads.clone();
        for key in self.changed(old) {
            match project(key, self.get(key), old.get(key))? {
                Some(value) => { payloads.insert(key.clone(), Arc::new(value)); }
                None => { payloads.remove(key); }
            }
        }
        Ok(Self { identities: self.identities.clone(), payloads })
    }
}

use super::{PersistedTimeSeriesBlock as Block, Version};

/// Creation versions stay stable when packing or erasure changes the
/// dense block numbers used by the in-memory start index.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Blocks {
    pub(super) entries: Revisions<Version, Block>,
    order: imbl::Vector<Version>,
}

impl Blocks {
    pub fn len(&self) -> usize { self.order.len() }
    pub fn is_empty(&self) -> bool { self.order.is_empty() }
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = &Block> { self.entries.iter().map(|(_, block)| block) }
    pub fn first(&self) -> Option<&Block> { self.entries.get(self.order.get(0)?) }
    pub fn last(&self) -> Option<&Block> { self.entries.get(self.order.last()?) }
    pub(super) fn get_mut(&mut self, index: usize) -> Option<&mut Block> { self.entries.get_mut(self.order.get(index)?) }
    pub(super) fn push(&mut self, block: Block) {
        self.order.push_back(block.created_at);
        self.entries.insert(block.created_at, block);
    }
    pub(super) fn with_entries(&self, entries: Revisions<Version, Block>) -> Self {
        Self { entries, order: self.order.clone() }
    }
    pub(super) fn pop(&mut self) -> Option<Block> {
        let at = self.order.pop_back()?;
        let block = self.entries.get(&at)?.clone();
        self.entries.remove(&at);
        Some(block)
    }
    #[cfg(test)]
    pub(super) fn last_mut(&mut self) -> Option<&mut Block> { self.get_mut(self.len().checked_sub(1)?) }
}

impl Index<usize> for Blocks {
    type Output = Block;
    fn index(&self, index: usize) -> &Block { self.entries.index(self.order.index(index)) }
}

#[cfg(test)]
impl std::ops::IndexMut<usize> for Blocks {
    fn index_mut(&mut self, index: usize) -> &mut Block { self.get_mut(index).unwrap() }
}

use super::{EraseMarks, TableRef};

/// The oldest surviving span of each table locates exactly the marks a
/// rising floor can shorten. Fork filtering also removes the inverse entry.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ErasedTables {
    pub(super) by_table: Revisions<TableRef, EraseMarks>,
    oldest: OrdMap<(u64, TableRef), ()>,
}

impl ErasedTables {
    pub fn clear(&mut self) { *self = Self::default(); }
    pub fn get(&self, table: &TableRef) -> Option<&EraseMarks> { self.by_table.get(table) }
    pub fn keys(&self) -> impl Iterator<Item = &TableRef> { self.by_table.keys() }
    pub fn len(&self) -> usize { self.by_table.len() }
    pub fn is_empty(&self) -> bool { self.by_table.is_empty() }

    pub(super) fn remove(&mut self, table: &TableRef) {
        if let Some(first) = self.get(table).and_then(|marks| marks.spans().first()).map(|span| span.first) {
            self.oldest.remove(&(first, table.clone()));
        }
        self.by_table.remove(table);
    }

    pub(super) fn insert(&mut self, table: TableRef, marks: EraseMarks) {
        self.remove(&table);
        if let Some(first) = marks.spans().first() { self.oldest.insert((first.first, table.clone()), ()); }
        self.by_table.insert(table, marks);
    }

    pub(super) fn retire_before(&mut self, floor: u64) {
        while let Some(((at, table), _)) = self.oldest.get_min() {
            if !revisions_w43_step::retire(*at, floor) { break; }
            let table = table.clone();
            let kept = self.get(&table).and_then(|marks| marks.kept(floor, u64::MAX));
            if let Some(marks) = kept { self.insert(table, marks); }
            else { self.remove(&table); }
        }
    }
}
