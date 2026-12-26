//! A limit that many holders share, of which one holder never takes everything.

use std::{collections::BTreeMap, sync::{Arc, Mutex, MutexGuard, PoisonError}};

use crate::fair_share::{Places, holder_limit, return_place, take_place};

/// The places each holder has in use: one holder leaves a quarter of them, rounded down, for all
/// others, unless no other can exist. The limit itself is kept by its owner, such as a semaphore.
pub struct Shares<K: Ord> {
    used: Mutex<BTreeMap<K, Places>>,
    each: usize,
}

impl<K: Ord + Clone> Shares<K> {
    pub fn of(total: usize) -> Arc<Self> {
        Arc::new(Self { used: Mutex::new(BTreeMap::new()), each: holder_limit(total) })
    }

    /// The shares where only one holder can exist: it has every place, as a share protects nobody.
    pub fn of_one(total: usize) -> Arc<Self> {
        Arc::new(Self { used: Mutex::new(BTreeMap::new()), each: total })
    }

    /// One more place for `holder`, returned when the result drops; none when its share is in use.
    pub fn take(self: &Arc<Self>, holder: K) -> Option<Share<K>> {
        let mut used = self.used();
        let next = take_place(used.get(&holder).copied(), self.each)?;
        used.insert(holder.clone(), next);
        Some(Share { shares: Arc::clone(self), holder })
    }
}

impl<K: Ord> Shares<K> {
    fn used(&self) -> MutexGuard<'_, BTreeMap<K, Places>> {
        self.used.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// How many holders have a place now.
    pub fn holders(&self) -> usize { self.used().len() }
}

/// One place in its holder's share.
pub struct Share<K: Ord> {
    shares: Arc<Shares<K>>,
    holder: K,
}

impl<K: Ord> Drop for Share<K> {
    fn drop(&mut self) {
        let mut used = self.shares.used();
        if let Some(held) = used.get_mut(&self.holder) {
            match return_place(*held) {
                Some(left) => *held = left,
                None => { used.remove(&self.holder); }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_last_return_removes_the_holder() {
        let empty = Shares::of_one(0);
        assert!(empty.take("one").is_none());
        assert_eq!(empty.holders(), 0);

        let shares = Shares::of_one(2);
        let first = shares.take("one").unwrap();
        let second = shares.take("one").unwrap();
        assert!(shares.take("one").is_none());
        drop(first);
        assert_eq!(shares.holders(), 1);
        let again = shares.take("one").unwrap();
        assert!(shares.take("one").is_none());
        drop((again, second));
        assert_eq!(shares.holders(), 0);
    }

    #[test]
    fn a_holder_never_takes_every_place_and_returns_what_it_took() {
        for total in 1..=16 {
            let shares = Shares::of(total);
            let held: Vec<_> = std::iter::from_fn(|| shares.take("one")).collect();
            assert_eq!(held.len(), total - total / 4);
            let other = shares.take("other").unwrap();
            assert_eq!(shares.holders(), 2);
            drop((held, other));
            assert_eq!(shares.holders(), 0);
        }
    }
}
