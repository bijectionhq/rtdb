//! Scope of a pending deadline traversal, independent of its execution profile.
use rtdb_history::row_deadline::{REACTION_PURPOSE, RowAddress, RowRange};
use rtdb_value::{coord::HOME_OWNER, labels::ReaderScope};
use sha2::{Digest as _, Sha256};

use crate::submit::reaction::ReactionAddress;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pending_step;

/// Evidence for the disclosed data cut. Restore progress can precede its
/// next data frame. An ancestor's versions never select a local seal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PendingCut<T> {
    Restricted,
    Empty(T),
    Inherited(T),
    Exact(T),
}

impl<T> PendingCut<T> {
    pub fn through(self) -> Option<T> {
        match self {
            Self::Restricted => None,
            Self::Empty(cut) | Self::Inherited(cut) | Self::Exact(cut) => Some(cut),
        }
    }

    /// The caller authenticates the birth or frame after determining which
    /// evidence is permitted. A restricted page cannot disclose progress.
    pub fn classify(
        cut: Option<T>, version: impl FnOnce(&T) -> u64, inherited: bool,
        terminal: bool, restores: bool, has_dues: bool,
    ) -> Option<Self> {
        let Some(cut) = cut else {
            return (!inherited && !terminal && !restores).then_some(Self::Restricted);
        };
        if version(&cut) == 0 {
            return (!inherited && !has_dues).then_some(Self::Empty(cut));
        }
        Some(if inherited { Self::Inherited(cut) } else { Self::Exact(cut) })
    }
}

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
        pending_step::admits_place(self.hashes.map(|hashes| hashes.contains(coordinate)))
    }

    pub fn admits_home(&self) -> bool { pending_step::admits_owner(self.owner, HOME_OWNER) }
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
        let addressed = ReactionAddress::parts(&row.row_key).is_some();
        pending_step::reaction_slot(addressed, role == REACTION_PURPOSE, *self.reader == ReaderScope::Unrestricted)
    }
}

#[test]
fn pending_opening_never_invents_a_local_writer_or_exposes_hidden_progress() {
    let classify = |position, inherited, terminal, restores, dues| {
        PendingCut::classify(position, |p: &u64| *p, inherited, terminal, restores, dues)
    };
    assert_eq!(classify(None, false, false, false, true), Some(PendingCut::Restricted));
    assert_eq!(classify(None, false, true, false, false), None);
    assert_eq!(classify(None, false, false, true, false), None);
    assert_eq!(classify(Some(0), false, false, true, false), Some(PendingCut::Empty(0)));
    assert_eq!(classify(Some(0), false, false, false, true), None);
    assert_eq!(classify(Some(0), true, false, false, false), None);
    assert_eq!(classify(Some(4), true, false, true, true), Some(PendingCut::Inherited(4)));
    assert_eq!(classify(Some(5), false, true, true, true), Some(PendingCut::Exact(5)));
}
