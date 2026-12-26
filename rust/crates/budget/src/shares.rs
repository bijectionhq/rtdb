//! A limit that many holders share, of which one holder never takes everything.

use std::{collections::BTreeMap, sync::{Arc, Mutex, MutexGuard, PoisonError}};

/// The places each holder has in use: one holder leaves a quarter of them, rounded down, for all
/// others, unless no other can exist. The limit itself is kept by its owner, such as a semaphore.
pub struct Shares<K: Ord> {
    used: Mutex<BTreeMap<K, usize>>,
    each: usize,
}

impl<K: Ord + Clone> Shares<K> {
    pub fn of(total: usize) -> Arc<Self> {
        Arc::new(Self { used: Mutex::default(), each: crate::fair_share::holder_limit(total) })
    }

    /// The shares where only one holder can exist: it has every place, as a share protects nobody.
    pub fn of_one(total: usize) -> Arc<Self> {
        Arc::new(Self { used: Mutex::default(), each: total })
    }

    /// One more place for `holder`, returned when the result drops; none when its share is in use.
    pub fn take(self: &Arc<Self>, holder: K) -> Option<Share<K>> {
        let mut used = self.used();
        let held = used.get(&holder).copied().unwrap_or(0);
        let next = crate::fair_share::take_place(held, self.each)?;
        used.insert(holder.clone(), next);
        Some(Share { shares: Arc::clone(self), holder })
    }
}

impl<K: Ord> Shares<K> {
    fn used(&self) -> MutexGuard<'_, BTreeMap<K, usize>> {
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
            *held -= 1;
            if *held == 0 { used.remove(&self.holder); }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
