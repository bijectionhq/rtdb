//! Scope of a pending deadline traversal, independent of its execution profile.
use rtdb_history::row_deadline::{REACTION_PURPOSE, RowAddress, RowRange};
use rtdb_value::{coord::HOME_OWNER, labels::ReaderScope};
use sha2::{Digest as _, Sha256};

use crate::submit::reaction::ReactionAddress;

/// Selects pending dues by row, optional owner ordinal, and optional coordinate range.
/// The Home owner has ordinal zero.
/// A row uses its cell's coordinate, while Home rows and reaction custody addresses use coordinate zero.
#[derive(Clone, Copy, Debug)]
pub struct PendingScope<'a> {
    pub rows: RowRange<'a>,
    pub owner: Option<u32>,
    pub hashes: Option<rtdb_domain::cell::KeyHashRange>,
    pub reader: &'a ReaderScope,
}

impl<'a> PendingScope<'a> {
    /// Every owner and every coordinate of `rows`.
    pub fn of_rows(rows: RowRange<'a>) -> Self { Self { rows, owner: None, hashes: None, reader: &ReaderScope::Unrestricted } }

    pub fn admits_coordinate(&self, coordinate: u32) -> bool {
        self.hashes.is_none_or(|hashes| hashes.contains(coordinate))
    }

    pub fn admits_home(&self) -> bool { self.owner.is_none_or(|owner| owner == HOME_OWNER) }
}

impl PendingScope<'_> {
    /// Preserve a watermark across writes, but never across a change of authority or mask.
    pub fn paging_context(&self, erasures: [u8; 32]) -> [u8; 32] {
        Sha256::new_with_prefix(b"rtdb.cell/pending-dues-context/v1\0")
            .chain_update(self.reader.read_fingerprint()).chain_update(erasures).finalize().into()
    }

    /// A synthetic reaction slot has no winning user row. It requires the
    /// same whole-database read authority as the reaction itself.
    pub fn reaction(&self, row: &RowAddress, role: &str) -> Option<bool> {
        ReactionAddress::parts(&row.row_key).map(|_| role == REACTION_PURPOSE && *self.reader == ReaderScope::Unrestricted)
    }
}
