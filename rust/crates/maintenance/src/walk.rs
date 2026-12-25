//! A walk over items of which one can fail alone: tables, files, kinds of work.
//!
//! A loop that leaves with the first error lets one unreadable table stop the work of every other, at each pass anew. Here
//! an answer is kept whatever it says, and the walk ends only behind its last item. Verus area `table_walk`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The items of a walk, and what became of each that it has passed.
pub(crate) struct Walk<T, R, E> {
    pub(crate) items: Vec<T>,
    /// How many items have their answer.
    pub(crate) at: usize,
    pub(crate) done: Vec<(T, R)>,
    pub(crate) failed: Vec<(T, E)>,
}

#[cfg(verus_keep_ghost)]
verus! {

impl<T, R, E> Walk<T, R, E> {
    /// Each item passed is in one of the two lists.
    pub(crate) open spec fn whole(self) -> bool {
        self.at <= self.items@.len() && self.done@.len() + self.failed@.len() == self.at
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T: Copy, R, E> Walk<T, R, E> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.whole(), out.items == items, out.at == 0, out.done@.len() == 0, out.failed@.len() == 0,
    ))]
    pub(crate) fn over(items: Vec<T>) -> Self {
        Self { items, at: 0, done: Vec::new(), failed: Vec::new() }
    }

    /// The item to work on now. `None` only behind the last one, however many failed.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (if self.at < self.items@.len() { Some(self.items@[self.at as int]) } else { None }),
    ))]
    pub(crate) fn next(&self) -> Option<T> {
        if self.at < self.items.len() { Some(self.items[self.at]) } else { None }
    }

    /// Keeps what became of the item that [`Walk::next`] gives, and goes to the one behind it.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            final(self).items == old(self).items,
            old(self).at >= old(self).items@.len() ==> *final(self) == *old(self),
            old(self).at < old(self).items@.len() ==> {
                &&& final(self).at == old(self).at + 1
                &&& match answer {
                    Ok(found) => final(self).done@ == old(self).done@.push((old(self).items@[old(self).at as int], found))
                        && final(self).failed == old(self).failed,
                    Err(error) => final(self).failed@ == old(self).failed@.push((old(self).items@[old(self).at as int], error))
                        && final(self).done == old(self).done,
                }
            },
    ))]
    pub(crate) fn take(&mut self, answer: Result<R, E>) {
        if self.at >= self.items.len() { return; }
        let item = self.items[self.at];
        self.at += 1;
        match answer {
            Ok(found) => self.done.push((item, found)),
            Err(error) => self.failed.push((item, error)),
        }
    }
}

/// Does `work` for each of `items` by itself, in their order. It answers no error of its own, so no item can end it for the
/// others: the caller finds the failures by item.
#[cfg(not(verus_keep_ghost))]
pub(crate) async fn each<T: Copy, R, F>(items: impl IntoIterator<Item = T>, work: impl Fn(T) -> F) -> Walk<T, R, rtdb_value::error::Anomaly>
where F: std::future::Future<Output = rtdb_value::error::Result<R>> {
    let mut walk = Walk::over(items.into_iter().collect());
    while let Some(item) = walk.next() {
        let answer = work(item).await;
        walk.take(answer);
    }
    walk
}

/// `found` where nothing failed, for a caller that takes all or nothing.
#[cfg(not(verus_keep_ghost))]
pub(crate) fn unless_failed<K, T>(found: T, failed: Vec<(K, rtdb_value::error::Anomaly)>) -> rtdb_value::error::Result<T> {
    failed.into_iter().next().map_or(Ok(found), |(_, error)| Err(error))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn an_item_that_fails_ends_nothing_for_those_behind_it() {
        let walk = each([1, 2, 3, 4], |item| async move {
            if item % 2 == 0 { Err(crate::invalid(item)) } else { Ok(item * 10) }
        }).await;
        assert_eq!(walk.done, [(1, 10), (3, 30)]);
        assert_eq!(walk.failed.iter().map(|(item, _)| *item).collect::<Vec<_>>(), [2, 4]);
        assert!(unless_failed((), walk.failed).is_err());
        assert!(each([(); 0], |()| async { Ok(()) }).await.next().is_none());
    }
}
