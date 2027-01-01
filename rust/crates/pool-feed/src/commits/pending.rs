//! A pool's readers poll the same read while it is outstanding.
//! The index holds only weak handles, so the last reader to leave cancels the work.

use std::{collections::BTreeMap, future::Future, sync::{Arc, Mutex, MutexGuard, PoisonError}};

use futures::{FutureExt, future::{BoxFuture, Shared, WeakShared}};

type Reads<K, V> = BTreeMap<Arc<K>, WeakShared<BoxFuture<'static, V>>>;

pub(super) struct Pending<K, V> {
    reads: Mutex<Reads<K, V>>,
}

impl<K, V> Pending<K, V> {
    pub(super) fn new() -> Arc<Self> { Arc::new(Self { reads: Mutex::new(BTreeMap::new()) }) }

    fn lock(&self) -> MutexGuard<'_, Reads<K, V>> { self.reads.lock().unwrap_or_else(PoisonError::into_inner) }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool { self.lock().is_empty() }
}

impl<K: Ord + Send + Sync + 'static, V: Clone + Send + Sync + 'static> Pending<K, V> {
    /// Only registration runs under the lock. The first poll starts the read on a subscriber's task.
    pub(super) fn join<F>(
        self: &Arc<Self>, key: K, start: impl FnOnce(Arc<K>) -> F + Send + 'static,
    ) -> Shared<BoxFuture<'static, V>>
    where
        F: Future<Output = V> + Send + 'static,
    {
        let mut reads = self.lock();
        if let Some(weak) = reads.get(&key) {
            if let Some(read) = weak.upgrade() {
                return read;
            }
            // The last reader went away and its registration is waiting for this lock.
            reads.remove(&key);
        }
        let key = Arc::new(key);
        let registered = Registration { owner: Arc::clone(self), key: Arc::clone(&key) };
        let read = async move {
            let answer = start(Arc::clone(&registered.key)).await;
            drop(registered);
            answer
        }.boxed().shared();
        if let Some(weak) = read.downgrade() {
            reads.insert(key, weak);
        }
        read
    }
}

struct Registration<K: Ord, V> {
    owner: Arc<Pending<K, V>>,
    key: Arc<K>,
}

impl<K: Ord, V> Drop for Registration<K, V> {
    fn drop(&mut self) {
        let mut reads = self.owner.lock();
        // A cancelled read must never remove a replacement with an equal question.
        let same = reads.get_key_value(&self.key).map(|(key, _)| Arc::ptr_eq(key, &self.key));
        if crate::page_step::retire_read(same) {
            reads.remove(&self.key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_late_cancellation_cannot_remove_a_replacement_with_the_same_key() {
        let owner = Pending::new();
        let old = Registration { owner: Arc::clone(&owner), key: Arc::new(1_u64) };
        let replacement = owner.join(1, |_| std::future::pending::<()>());
        drop(old);
        let joined = owner.join(1, |_| std::future::ready(()));
        assert!(replacement.ptr_eq(&joined));
        drop((replacement, joined));
        assert!(owner.is_empty());
    }
}
