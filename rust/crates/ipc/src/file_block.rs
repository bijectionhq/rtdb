//! Where one block of an Arrow file lies: its metadata, then its body, both inside the region that the file keeps for
//! blocks.
//!
//! A footer states a block by three numbers that are not trusted yet. The fields here are private, so whoever holds a
//! [`FileBlock`] has numbers that were checked against a region.
//! `verification/verus/file_block` mounts this file.

#![allow(unexpected_cfgs)]

use std::ops::Range;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Blocks compare by where they start.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct FileBlock {
    start: u64,
    body: u64,
    end: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

impl FileBlock {
    /// Where the metadata starts, where the body starts, and where the body ends.
    pub closed spec fn places(self) -> (int, int, int) { (self.start as int, self.body as int, self.end as int) }

    pub open spec fn well(self) -> bool { self.places().0 <= self.places().1 <= self.places().2 }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl FileBlock {
    /// The block of `metadata` and then `body` bytes from `start`, where all of it lies inside `region`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> region.start <= start && start + metadata + body <= region.end,
        out matches Some(block) ==> block.well()
            && block.places() == (start as int, start + metadata, start + metadata + body),
    ))]
    pub fn new(start: u64, metadata: u64, body: u64, region: Range<u64>) -> Option<FileBlock> {
        let body_start = match start.checked_add(metadata) { Some(at) => at, None => return None };
        let end = match body_start.checked_add(body) { Some(at) => at, None => return None };
        if start < region.start || end > region.end { return None; }
        Some(FileBlock { start, body: body_start, end })
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.start == self.places().0, out.end == self.places().2,
    ))]
    pub fn range(&self) -> Range<u64> { self.start..self.end }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.start == self.places().0, out.end == self.places().1,
    ))]
    pub fn metadata(&self) -> Range<u64> { self.start..self.body }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures out == self.places().1 - self.places().0,
    ))]
    pub fn metadata_length(&self) -> u64 { self.body - self.start }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures out == self.places().2 - self.places().1,
    ))]
    pub fn body_length(&self) -> u64 { self.end - self.body }

    /// The places of the metadata and of the body in a file of `total` bytes at hand, or `None` where the block passes
    /// its end.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures
            out is Some <==> self.places().2 <= total,
            out matches Some((metadata, body)) ==> metadata.start == self.places().0 && metadata.end == self.places().1
                && body.start == self.places().1 && body.end == self.places().2,
    ))]
    pub fn within(&self, total: usize) -> Option<(Range<usize>, Range<usize>)> {
        if self.end > total as u64 { return None; }
        let body = self.body as usize;
        Some((self.start as usize..body, body..self.end as usize))
    }
}

/// Where a page of a run ends, once it holds a byte and starts no earlier than `end`, where the page before it ends.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> end <= page.start < page.end,
    out matches Some(next) ==> next == page.end,
))]
pub fn page_after(end: u64, page: &Range<u64>) -> Option<u64> {
    if page.start < page.end && end <= page.start { Some(page.end) } else { None }
}

#[cfg(test)]
mod tests {
    use super::{FileBlock, page_after};

    #[test]
    fn a_block_lies_whole_inside_its_region() {
        let entry = FileBlock::new(8, 16, 4, 8..28);
        let block = *entry.as_ref().unwrap();
        assert_eq!((block.range(), block.metadata()), (8..28, 8..24));
        assert_eq!((block.metadata_length(), block.body_length()), (16, 4));
        assert_eq!(block.within(28), Some((8..24, 24..28)));
        assert_eq!(block.within(27), None);
        for (start, metadata, body) in [(7, 16, 4), (8, 16, 5), (u64::MAX, 1, 0), (8, 16, u64::MAX)] {
            assert_eq!(FileBlock::new(start, metadata, body, 8..28), None);
        }
    }

    #[test]
    fn a_page_holds_a_byte_and_lies_behind_the_page_before_it() {
        assert_eq!((page_after(8, &(8..9)), page_after(8, &(16..24))), (Some(9), Some(24)));
        assert_eq!((page_after(8, &(7..9)), page_after(8, &(8..8))), (None, None));
    }
}
