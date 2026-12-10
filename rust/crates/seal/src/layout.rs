//! The page and chunk descriptors passed to the unit sealer.

use rtdb_value::error::{Anomaly, Result};

/// The page length of an object that is not a columnar file.
pub const FIXED_PAGE_BYTES: u64 = 64 * 1024;

/// What a chunk holds: the bytes of its page outside any column, or top-level column `ordinal`'s buffers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ChunkOf {
    Page,
    Column(u16),
}

/// One chunk of a page: a contiguous run of plaintext.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Chunk {
    pub length: u32,
    pub of: ChunkOf,
}

/// The pages of one object, in order, each a non-empty list of chunks that together tile the object.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PageLayout {
    pages: Vec<Vec<Chunk>>,
}

impl PageLayout {
    /// `length` bytes in pages of [`FIXED_PAGE_BYTES`]; an empty object has one empty page.
    pub fn fixed(length: u64) -> Self {
        let mut pages = Vec::new();
        let mut at = 0;
        while at < length {
            let page = (length - at).min(FIXED_PAGE_BYTES);
            pages.push(vec![Chunk { length: page as u32, of: ChunkOf::Page }]);
            at += page;
        }
        if pages.is_empty() { pages.push(vec![Chunk { length: 0, of: ChunkOf::Page }]); }
        Self { pages }
    }

    /// A layout of the given pages, refusing an empty one or an empty page.
    pub fn new(pages: Vec<Vec<Chunk>>) -> Result<Self> {
        if pages.is_empty() || pages.iter().any(Vec::is_empty) { return Err(Anomaly::from_code(crate::errors::PAGE_LAYOUT, "A page layout has an empty page")); }
        Ok(Self { pages })
    }

    pub fn pages(&self) -> &[Vec<Chunk>] { &self.pages }

    pub fn page_count(&self) -> usize { self.pages.len() }

    pub fn chunk_count(&self) -> usize { self.pages.iter().map(Vec::len).sum() }

    /// The plaintext length the layout tiles.
    pub fn length(&self) -> u64 { self.pages.iter().flatten().map(|chunk| u64::from(chunk.length)).sum() }
}
