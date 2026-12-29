//! The work that the passes of an erase recorded.
//!
//! Verus area `rewrite_work`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The work one pass recorded for an erase.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RewriteWork {
    pub patched: u64,
    pub punctured: u64,
    pub sketch_pages: u64,
    pub index_sections: u64,
    /// At least one reached page lacked a readable replacement.
    pub lost: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn sum(left: u64, right: u64) -> int { if left + right <= u64::MAX { left + right } else { u64::MAX as int } }

impl RewriteWork {
    pub open spec fn wrote_something(self) -> bool {
        self.patched > 0 || self.punctured > 0 || self.sketch_pages > 0 || self.index_sections > 0
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for RewriteWork {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out.wrote_something(), !out.lost))]
    fn default() -> Self {
        Self { patched: 0, punctured: 0, sketch_pages: 0, index_sections: 0, lost: false }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RewriteWork {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.patched == sum(self.patched, other.patched),
            out.punctured == sum(self.punctured, other.punctured),
            out.sketch_pages == sum(self.sketch_pages, other.sketch_pages),
            out.index_sections == sum(self.index_sections, other.index_sections),
            out.lost == (self.lost || other.lost),
    ))]
    pub(crate) fn add(self, other: Self) -> Self {
        Self {
            patched: self.patched.saturating_add(other.patched), punctured: self.punctured.saturating_add(other.punctured),
            sketch_pages: self.sketch_pages.saturating_add(other.sketch_pages), index_sections: self.index_sections.saturating_add(other.index_sections),
            lost: self.lost || other.lost,
        }
    }

    /// Whether the pass changed a stored object or key. Such a pass owes an audit.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.wrote_something()))]
    pub(super) fn wrote(self) -> bool {
        self.patched > 0 || self.punctured > 0 || self.sketch_pages > 0 || self.index_sections > 0
    }
}
