//! Page and chunk descriptors for stored plaintext.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod layout_step;

use std::io::{Cursor, Read, Seek};

use rtdb_value::error::{Anomaly, Result};

pub fn invalid(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(rtdb_value::errors::PAGE_LAYOUT, message.to_string())
}

/// The page length of an object that is not a columnar file.
pub use layout_step::FIXED_PAGE_BYTES;
pub use layout_step::{Chunk, ChunkOf, PageLayout};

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
    fn layout_counts_empty_chunks_and_sums_across_pages_beyond_u32() {
        let layout = PageLayout::new(vec![
            vec![Chunk { length: 0, of: ChunkOf::Page }, Chunk { length: u32::MAX, of: ChunkOf::Column(0) }],
            vec![Chunk { length: 7, of: ChunkOf::Page }],
        ]).unwrap();
        assert_eq!(layout.chunk_count(), 3);
        assert_eq!(layout.length(), u64::from(u32::MAX) + 7);
    }

    #[test]
    fn fixed_paging_tiles_plaintext_and_gives_empty_plaintext_one_empty_page() {
        let bytes = vec![7; FIXED_PAGE_BYTES as usize * 2 + 1];
        let layout = FIXED.layout_bytes(&bytes).unwrap();
        assert_eq!(layout.page_count(), 3);
        assert_eq!(layout.length(), bytes.len() as u64);
        assert_eq!(FIXED.layout_bytes(&[]).unwrap().pages(), [vec![Chunk { length: 0, of: ChunkOf::Page }]]);
    }
}
