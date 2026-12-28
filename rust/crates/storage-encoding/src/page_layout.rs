//! Page and chunk descriptors for stored plaintext.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod layout_step;

use std::io::{Cursor, Read, Seek};

use rtdb_value::error::{Anomaly, Result};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub fn invalid(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(rtdb_value::errors::PAGE_LAYOUT, message.to_string())
}

/// The page length of an object that is not a columnar file.
pub use layout_step::FIXED_PAGE_BYTES;

/// What a chunk holds: the bytes of its page outside any column, or top-level column `ordinal`'s buffers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub enum ChunkOf {
    Page,
    Column(u16),
}

/// One chunk of a page: a contiguous run of plaintext.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub struct Chunk {
    pub length: u32,
    pub of: ChunkOf,
}

/// The pages of one object, in order, each a non-empty list of chunks that together tile the object.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub struct PageLayout {
    pages: Vec<Vec<Chunk>>,
}

impl PageLayout {
    /// `length` bytes in pages of [`FIXED_PAGE_BYTES`]; an empty object has one empty page.
    pub fn fixed(length: u64) -> Self {
        let mut pages = Vec::new();
        let mut at = 0;
        while at < length {
            let page = layout_step::next_fixed_page_len(length - at);
            pages.push(vec![Chunk { length: page as u32, of: ChunkOf::Page }]);
            at += page;
        }
        if layout_step::fixed_needs_empty_page(pages.len()) {
            pages.push(vec![Chunk { length: 0, of: ChunkOf::Page }]);
        }
        Self { pages }
    }

    /// A layout of the given pages, refusing an empty one or an empty page.
    pub fn new(pages: Vec<Vec<Chunk>>) -> Result<Self> {
        if !layout_step::layout_pages_valid(pages.len(), pages.iter().any(Vec::is_empty)) {
            return Err(Anomaly::from_code(rtdb_value::errors::PAGE_LAYOUT, "A page layout has an empty page"));
        }
        Ok(Self { pages })
    }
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

impl PageLayout {
    pub fn chunk_count(&self) -> usize { self.pages.iter().map(Vec::len).sum() }

    /// The plaintext length the layout tiles.
    pub fn length(&self) -> u64 { self.pages.iter().flatten().map(|chunk| u64::from(chunk.length)).sum() }
}

/// A seekable plaintext source from which a pager can read its framing.
pub trait ReadSeek: Read + Seek {}
impl<T: Read + Seek + ?Sized> ReadSeek for T {}

/// A writer-supplied policy for cutting plaintext into the pages the sealer consumes.
pub trait Paging: Send + Sync {
    /// Returns the layout of the first `length` bytes. May change the reader position.
    fn layout(&self, reader: &mut dyn ReadSeek, length: u64) -> Result<PageLayout>;

    fn layout_bytes(&self, bytes: &[u8]) -> Result<PageLayout> {
        self.layout(&mut Cursor::new(bytes), bytes.len() as u64)
    }
}

/// The fixed-size pager for opaque bytes.
pub struct Fixed;

pub const FIXED: Fixed = Fixed;

impl Paging for Fixed {
    fn layout(&self, _reader: &mut dyn ReadSeek, length: u64) -> Result<PageLayout> {
        Ok(PageLayout::fixed(length))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixed_paging_tiles_plaintext_and_gives_empty_plaintext_one_empty_page() {
        let bytes = vec![7; FIXED_PAGE_BYTES as usize * 2 + 1];
        let layout = FIXED.layout_bytes(&bytes).unwrap();
        assert_eq!(layout.page_count(), 3);
        assert_eq!(layout.length(), bytes.len() as u64);
        assert_eq!(FIXED.layout_bytes(&[]).unwrap().pages(), [vec![Chunk { length: 0, of: ChunkOf::Page }]]);
    }
}
