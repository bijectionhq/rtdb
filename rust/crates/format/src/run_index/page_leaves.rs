//! Each data page of a file has one leaf in the file's tree.
//!
//! A reader reaches a page through its leaf alone, so the rows of a page without one are lost to every read, and those of a
//! page with two are read twice. `verification/verus/page_leaves` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The pages that have a leaf so far.
pub struct PageLeaves {
    named: Vec<bool>,
}

#[cfg(verus_keep_ghost)]
verus! {

impl PageLeaves {
    pub closed spec fn view(self) -> Seq<bool> { self.named@ }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PageLeaves {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out@.len() == pages, forall|i: int| 0 <= i < pages ==> !#[trigger] out@[i],
    ))]
    pub fn of(pages: usize) -> PageLeaves { PageLeaves { named: vec![false; pages] } }

    /// Gives `page` its leaf. False, and nothing changes, where the file has no such page or the page has a leaf already.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == (page < old(self)@.len() && !old(self)@[page as int]),
            final(self)@ == if out { old(self)@.update(page as int, true) } else { old(self)@ },
    ))]
    pub fn take(&mut self, page: usize) -> bool {
        if page >= self.named.len() || self.named[page] { return false; }
        self.named[page] = true;
        true
    }

    /// The first page without a leaf.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match out {
            Some(page) => page < self@.len() && !self@[page as int],
            None => forall|i: int| 0 <= i < self@.len() ==> #[trigger] self@[i],
        },
    ))]
    pub fn missing(&self) -> Option<usize> {
        let mut page = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant page <= self.named.len(), forall|i: int| 0 <= i < page ==> #[trigger] self.named@[i],
            decreases self.named.len() - page,
        ))]
        while page < self.named.len() {
            if !self.named[page] { return Some(page); }
            page += 1;
        }
        None
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::PageLeaves;

    #[test]
    fn only_a_list_of_every_page_once_is_taken_whole() {
        let judge = |pages, leaves: &[usize]| {
            let mut named = PageLeaves::of(pages);
            leaves.iter().all(|page| named.take(*page)).then(|| named.missing())
        };
        assert_eq!(judge(0, &[]), Some(None));
        assert_eq!(judge(3, &[2, 0, 1]), Some(None));
        assert_eq!(judge(3, &[2, 0]), Some(Some(1)), "a page without a leaf");
        assert_eq!(judge(2, &[0, 0]), None, "a page with two leaves");
        assert_eq!(judge(2, &[0, 2]), None, "a leaf of no page");
    }
}
