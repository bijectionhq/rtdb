//! One page of a listing behind I/O, as a [`Plan`].
//!
//! `drive(begin(after, size), port)` gives the [`Page`] after `after`. The port answers a [`Listing`] with the first
//! `count` items after its position, or with all of them where fewer are left. `verification/verus/paging` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::page::{Page, PageSize};

use crate::plan::{Next, Plan};
#[cfg(verus_keep_ghost)]
use {crate::plan::contract::{Law, leads}, vstd::prelude::*};

/// Asks for the first `count` items after `after`, or from the start.
#[derive(Clone, Copy)]
pub struct Listing<K> {
    pub after: Option<K>,
    pub count: usize,
}

/// Waits for the items of one page. `K` is a position, or a reference to one.
#[derive(Clone, Copy)]
pub struct PageRead<K> {
    pub after: Option<K>,
    pub size: PageSize,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The listing holds `found` as the answer to `asked`. It has no definition, so what is proved holds for every listing.
pub uninterp spec fn listed<K, T>(asked: Listing<K>, found: Vec<T>) -> bool;

impl<K> PageRead<K> {
    pub open spec fn asks(self) -> Listing<K> {
        Listing { after: self.after, count: (self.size.holds() + 1) as usize }
    }
}

impl<K: Copy, T> Law<Listing<K>, Vec<T>, Page<T>> for PageRead<K> {
    type Goal = PageRead<K>;

    open spec fn goal(&self) -> PageRead<K> { *self }

    open spec fn awaits(&self, request: Listing<K>) -> bool { request == self.asks() }

    open spec fn answers(request: Listing<K>, answer: Vec<T>) -> bool { listed(request, answer) }

    open spec fn meets(goal: PageRead<K>, end: Page<T>) -> bool {
        exists|found: Vec<T>| #[trigger] listed(goal.asks(), found) && end.starts(found@, goal.size)
    }

    open spec fn left(&self) -> (nat, nat) { (0, 0) }
}

}

/// Reads the page of `size` after `after`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ask,
        leads::<Listing<K>, Vec<T>, Page<T>, PageRead<K>>(out, PageRead { after, size }),
))]
pub fn begin<K: Copy, T>(after: Option<K>, size: PageSize) -> Next<Listing<K>, PageRead<K>, Page<T>> {
    Next::Ask(Listing { after, count: size.ask() }, PageRead { after, size })
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<K: Copy, T> Plan<Listing<K>, Vec<T>, Page<T>> for PageRead<K> {
    fn step(self, answer: Vec<T>) -> Next<Listing<K>, Self, Page<T>> { Next::Done(Page::cut(answer, self.size)) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::drive;

    #[tokio::test]
    async fn pages_of_a_listing_join_to_the_whole() {
        for limit in [0, 1, 2, 3, 5, usize::MAX] {
            let (mut told, mut after) = (Vec::new(), None);
            loop {
                let page = drive(begin(after, PageSize(limit)), |asked: Listing<u32>| async move {
                    Ok::<_, ()>((1..6).filter(|item| asked.after.is_none_or(|after| *item > after)).take(asked.count).collect())
                }).await.unwrap();
                after = page.resume().copied();
                told.extend(page.into_items());
                if after.is_none() { break; }
            }
            assert_eq!(told, [1, 2, 3, 4, 5], "limit {limit}");
        }
    }
}
