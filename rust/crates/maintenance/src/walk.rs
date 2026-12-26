//! A walk over items of which one can fail alone: tables, files, kinds of work.
//!
//! A loop that leaves with the first error lets one unreadable table stop the work of every other, at each pass anew. Here
//! an answer is kept whatever it says, and the walk ends only behind its last item. Verus area `table_walk`.
#![allow(unexpected_cfgs)]

#[path = "walk_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod walk_step;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A walk between two items. [`Walk::turn`] says what comes now.
pub(crate) struct Walk<T, R, E> {
    items: Vec<T>,
    /// How many items have their answer.
    at: usize,
    done: Vec<(T, R)>,
    failed: Vec<(T, E)>,
}

/// A walk that waits for the answer of one item. Only the answer brings it on.
pub(crate) struct Asked<T, R, E> { walk: Walk<T, R, E> }

/// What became of every item. Only [`Walk::turn`] forms it, which is known by search: the fields are open to this crate.
pub(crate) struct Answers<T, R, E> {
    pub(crate) done: Vec<(T, R)>,
    pub(crate) failed: Vec<(T, E)>,
}

pub(crate) enum Turn<T, R, E> {
    Work(T, Asked<T, R, E>),
    Over(Answers<T, R, E>),
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn named<T, A>(list: Seq<(T, A)>, item: T) -> bool {
    exists|i: int| 0 <= i < list.len() && (#[trigger] list[i]).0 == item
}

pub(crate) proof fn a_name_stays<T, A>(list: Seq<(T, A)>, one: (T, A), item: T)
    ensures named(list.push(one), one.0), named(list, item) ==> named(list.push(one), item),
{
    assert(list.push(one)[list.len() as int] == one);
    if named(list, item) {
        let i = choose|i: int| 0 <= i < list.len() && (#[trigger] list[i]).0 == item;
        assert(list.push(one)[i] == list[i]);
    }
}

impl<T, R, E> Walk<T, R, E> {
    pub(crate) closed spec fn list(self) -> Seq<T> { self.items@ }

    pub(crate) closed spec fn passed(self) -> nat { self.at as nat }

    pub(crate) closed spec fn good(self) -> Seq<(T, R)> { self.done@ }

    pub(crate) closed spec fn bad(self) -> Seq<(T, E)> { self.failed@ }

    /// Each item passed has its one answer.
    pub(crate) closed spec fn whole(self) -> bool {
        &&& self.at <= self.items@.len()
        &&& self.done@.len() + self.failed@.len() == self.at
        &&& forall|i: int| 0 <= i < self.at ==>
            named(self.done@, #[trigger] self.items@[i]) || named(self.failed@, self.items@[i])
    }
}

impl<T, R, E> Asked<T, R, E> {
    pub(crate) closed spec fn of(self) -> Walk<T, R, E> { self.walk }

    pub(crate) open spec fn whole(self) -> bool { self.of().whole() && self.of().passed() < self.of().list().len() }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T: Copy, R, E> Walk<T, R, E> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.whole(), out.list() == items@, out.passed() == 0,
    ))]
    pub(crate) fn over(items: Vec<T>) -> Self {
        let (items, done, failed) = walk_step::begin(items);
        Self { items, at: 0, done, failed }
    }

    /// The item to work on now, or the answers of all of them. However many failed, there are no answers before the last item
    /// has its own.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.whole(),
        ensures match out {
            Turn::Work(item, asked) => {
                &&& asked.whole() && asked.of() == self
                &&& item == self.list()[self.passed() as int]
            },
            Turn::Over(all) => {
                &&& self.passed() == self.list().len()
                &&& all.done@ == self.good() && all.failed@ == self.bad()
                &&& all.done@.len() + all.failed@.len() == self.list().len()
                &&& forall|i: int| 0 <= i < self.list().len() ==>
                    named(all.done@, #[trigger] self.list()[i]) || named(all.failed@, self.list()[i])
            },
        },
    ))]
    pub(crate) fn turn(self) -> Turn<T, R, E> {
        if self.at < self.items.len() {
            let item = walk_step::item_at(&self.items, self.at);
            return Turn::Work(item, Asked { walk: self });
        }
        let (done, failed) = walk_step::finish_walk(self.done, self.failed);
        Turn::Over(Answers { done, failed })
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T: Copy, R, E> Asked<T, R, E> {
    /// Keeps what became of the item, and goes to the one behind it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.whole(),
        ensures
            out.whole(), out.list() == self.of().list(), out.passed() == self.of().passed() + 1,
            match answer {
                Ok(found) => out.good() == self.of().good().push((self.of().list()[self.of().passed() as int], found))
                    && out.bad() == self.of().bad(),
                Err(error) => out.bad() == self.of().bad().push((self.of().list()[self.of().passed() as int], error))
                    && out.good() == self.of().good(),
            },
    ))]
    pub(crate) fn answer(self, answer: Result<R, E>) -> Walk<T, R, E> {
        let mut walk = self.walk;
        #[cfg(verus_keep_ghost)]
        proof! { assert(walk.items.len() == walk.items@.len()); }
        let at = walk.at;
        walk.at += 1;
        match walk_step::tag_answer(&walk.items, at, answer) {
            Ok((item, found)) => {
                #[cfg(verus_keep_ghost)]
                proof! { assert forall|other: T| named(walk.done@, other) || other == item implies #[trigger] named(walk.done@.push((item, found)), other) by { a_name_stays(walk.done@, (item, found), other); } }
                walk.done = walk_step::record_success(walk.done, item, found);
            }
            Err((item, error)) => {
                #[cfg(verus_keep_ghost)]
                proof! { assert forall|other: T| named(walk.failed@, other) || other == item implies #[trigger] named(walk.failed@.push((item, error)), other) by { a_name_stays(walk.failed@, (item, error), other); } }
                walk.failed.push((item, error));
            }
        }
        walk
    }
}

/// Does `work` for each of `items` by itself, in their order. It answers no error of its own, so no item can end it for the
/// others: the caller finds the failures by item. It can end only with [`Turn::Over`], which has the answer of every item.
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
pub(crate) async fn each<T: Copy, R, F>(items: impl IntoIterator<Item = T>, work: impl Fn(T) -> F) -> Answers<T, R, rtdb_value::error::Anomaly>
where F: std::future::Future<Output = rtdb_value::error::Result<R>> {
    let mut walk = Walk::over(items.into_iter().collect());
    loop {
        match walk.turn() {
            Turn::Work(item, asked) => walk = asked.answer(work(item).await),
            Turn::Over(answers) => return answers,
        }
    }
}

/// `found` where nothing failed, for a caller that takes all or nothing.
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
pub(crate) fn unless_failed<K, T>(found: T, failed: Vec<(K, rtdb_value::error::Anomaly)>) -> rtdb_value::error::Result<T> {
    walk_step::all_or_first(found, failed.into_iter().next())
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
        let none = each([(); 0], |()| async { Ok(()) }).await;
        assert!(none.done.is_empty() && none.failed.is_empty());
    }
}
