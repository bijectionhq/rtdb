//! Pure verified paging layout rules for `page_layout`.
//!
//! `verification/verus/infra_small_crates` mounts this file and Cargo Verus checks it in-place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a chunk holds: the bytes of its page outside any column, or top-level column `ordinal`'s buffers.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash))]
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub enum ChunkOf {
    Page,
    Column(u16),
}

/// One chunk of a page: a contiguous run of plaintext.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub struct Chunk {
    pub length: u32,
    pub of: ChunkOf,
}

/// The pages of one object, in order, each a non-empty list of chunks that together tile the object.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub struct PageLayout {
    pub(super) pages: Vec<Vec<Chunk>>,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl PageLayout {
        pub closed spec fn directory(&self) -> Seq<Vec<Chunk>> { self.pages@ }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PageLayout {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.directory()))]
    pub fn pages(&self) -> &[Vec<Chunk>] { &self.pages }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.directory().len()))]
    pub fn page_count(&self) -> usize { self.pages.len() }
}

/// The page length of an object that is not a columnar file.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const FIXED_PAGE_BYTES: u64 = 64 * 1024;

/// Length of the next fixed-size page given `remaining` plaintext bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= FIXED_PAGE_BYTES,
        out <= remaining,
        remaining > 0 ==> out > 0,
        remaining >= FIXED_PAGE_BYTES ==> out == FIXED_PAGE_BYTES,
        remaining < FIXED_PAGE_BYTES ==> out == remaining,
))]
pub fn next_fixed_page_len(remaining: u64) -> u64 {
    if remaining >= FIXED_PAGE_BYTES {
        FIXED_PAGE_BYTES
    } else {
        remaining
    }
}

/// Whether fixed paging must append one empty page because the input was empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (page_count == 0),
))]
pub fn fixed_needs_empty_page(page_count: usize) -> bool {
    page_count == 0
}

/// Total number of pages produced by fixed-size paging of `length` plaintext bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 1,
        length == 0 ==> out == 1,
        length > 0 ==> out == (length - 1) / (FIXED_PAGE_BYTES as int) + 1,
))]
pub fn fixed_page_count(length: u64) -> u64 {
    if length == 0 {
        1
    } else {
        (length - 1) / FIXED_PAGE_BYTES + 1
    }
}

/// Whether a caller-supplied page layout has at least one page and no empty pages.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (page_count > 0 && !any_page_empty),
))]
pub fn layout_pages_valid(page_count: usize, any_page_empty: bool) -> bool {
    page_count > 0 && !any_page_empty
}
