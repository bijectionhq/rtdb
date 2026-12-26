#![allow(clippy::disallowed_types, reason = "entries are looked up by key; eviction follows the ordered index, and `retain` judges each entry alone")]

#[path = "lru_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lru_step;

use std::borrow::Borrow;
use std::collections::{BTreeMap, HashMap};
use std::hash::Hash;

use lru_step::{admitted, is_crowded, next_age, used_with, used_without};

/// A least-recently-used cache with a caller-defined weight budget.
#[derive(Debug)]
pub struct Lru<K, V> {
    entries: HashMap<K, (V, u128, usize)>,
    order: BTreeMap<u128, K>,
    next: u128,
    used: usize,
    capacity: usize,
}

impl<K: Clone + Eq + Hash, V> Lru<K, V> {
    pub fn new(capacity: usize) -> Self {
        Self { entries: HashMap::new(), order: BTreeMap::new(), next: 0, used: 0, capacity }
    }

    pub fn get_mut<Q: ?Sized + Eq + Hash>(&mut self, key: &Q) -> Option<&mut V>
    where K: Borrow<Q> {
        let (value, age, _) = self.entries.get_mut(key)?;
        // An entry always has its recency key. Without one, a miss is still a right answer.
        let key = self.order.remove(age)?;
        self.next = next_age(self.next);
        *age = self.next;
        self.order.insert(*age, key);
        Some(value)
    }

    pub fn insert(&mut self, key: K, value: V, weight: usize) {
        self.remove(&key);
        let Some(weight) = admitted(weight, self.capacity) else { return; };
        while is_crowded(self.used, weight, self.capacity) {
            // Used capacity always belongs to an entry. Without one to evict, the value stays out of the cache.
            let Some((_, oldest)) = self.order.pop_first() else { return; };
            if let Some((_, _, weight)) = self.entries.remove(&oldest) { self.used = used_without(self.used, weight); }
        }
        self.next = next_age(self.next);
        self.order.insert(self.next, key.clone());
        self.entries.insert(key, (value, self.next, weight));
        self.used = used_with(self.used, weight);
    }

    pub fn remove<Q: ?Sized + Eq + Hash>(&mut self, key: &Q)
    where K: Borrow<Q> {
        if let Some((_, age, weight)) = self.entries.remove(key) {
            self.order.remove(&age);
            self.used = used_without(self.used, weight);
        }
    }

    pub fn retain(&mut self, mut keep: impl FnMut(&K, &V) -> bool) {
        self.entries.retain(|key, (value, age, weight)| {
            if keep(key, value) { return true; }
            self.order.remove(age);
            self.used = used_without(self.used, *weight);
            false
        });
    }
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_weight_uses_one_place_through_eviction_removal_and_retention() {
        let mut cache = Lru::new(2);
        for key in [1, 2, 3] { cache.insert(key, key, 0); }
        assert!(cache.get_mut(&1).is_none());
        assert_eq!(cache.used, 2);
        cache.remove(&2);
        assert_eq!(cache.used, 1);
        cache.retain(|_, _| false);
        assert_eq!(cache.used, 0);
        assert!(cache.order.is_empty());
        cache.insert(4, 4, 2);
        assert_eq!(cache.get_mut(&4).copied(), Some(4));
    }

    #[test]
    fn least_recent_entries_are_evicted_until_the_value_fits() {
        let mut cache = Lru::new(5);
        for key in ["a", "b", "c"] { cache.insert(key.to_owned(), key, 1); }
        assert_eq!(cache.get_mut("a").copied(), Some("a"));
        cache.insert("d".to_owned(), "d", 4);
        assert!(cache.get_mut("b").is_none());
        assert!(cache.get_mut("c").is_none());
        assert_eq!(cache.get_mut("a").copied(), Some("a"));
        cache.retain(|_, value| *value != "d");
        cache.insert("e".to_owned(), "e", 4);
        cache.insert("f".to_owned(), "f", 6);
        assert_eq!(cache.get_mut("a").copied(), Some("a"));
        assert_eq!(cache.get_mut("e").copied(), Some("e"));
        assert!(cache.get_mut("f").is_none());
    }
}
