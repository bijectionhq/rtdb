//! The owned-cells masks and merges of a catalog (SHARD-v2 R60 P1 §5): the one persisted format that holds them.
//!
//! - A leaf's masks live in a **mask page** of their own, which the table page names beside the leaf page, after its
//!   leaves and only where some leaf holds a mask ([`super::encode_table`]). A leaf page keeps its bytes, and a file's
//!   lifetime (`WireLife`) never carries a mask, so a composition that masks home's files rewrites their mask pages and
//!   table pages alone.
//! - The merges a home catalog holds pending or composed, and how many files each table reads masked, follow the top
//!   page's other parts ([`MaskedTail`]). A top page carries them only under [`super::PAGE_FORMAT_MASKED`], which it is
//!   written in exactly when it holds a merge or a masked table: a binary that predates the format refuses the root, and a
//!   collector that cannot read it aborts rather than deletes.
//!
//! A database never placed holds no mask and no merge, so it writes [`super::PAGE_FORMAT`]'s bytes as before.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use rtdb_value::{cell::{CellMask, CellRange}, coord::Version, error::Result, hash::Digest, object::{ObjectName, ObjectSpace}};

use super::{Leaf, OwnedCells, corrupt};

/// A mask's runs as stored: each `(start, end)`, `end` `None` reaching the top of the cell space.
type WireCells = Vec<(u64, Option<u64>)>;

fn wire_cells(mask: &CellMask) -> WireCells { mask.runs().iter().map(|run| (run.start, run.end)).collect() }

fn cells_of(wire: WireCells) -> Result<CellMask> {
    let runs = wire.into_iter().map(|(start, end)| CellRange::new(start, end)).collect::<Result<Vec<_>>>()
        .map_err(|error| corrupt(format!("A stored cell mask holds an empty run: {error}")))?;
    CellMask::from_runs(runs).map_err(|error| corrupt(format!("A stored cell mask is not canonical: {error}")))
}

/// The merges a home catalog holds (SHARD-v2 R60 P1 §3): each merge whose `Place` folded and whose `Adopted` has not yet
/// composed it, with the cells it moves, and each merge composed, with the version of its `Adopted`. Empty on every catalog
/// but home's of a database that merged.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(in crate::catalog) struct MergeImage {
    pub(in crate::catalog) pending: BTreeMap<Version, CellMask>,
    pub(in crate::catalog) composed: BTreeMap<Version, Version>,
}

impl MergeImage {
    pub(in crate::catalog) fn is_empty(&self) -> bool { self.pending.is_empty() && self.composed.is_empty() }
}

/// What a [`super::PAGE_FORMAT_MASKED`] top page records after its other parts: the merges, and the count of masked files
/// of each table by oid, every count nonzero.
#[derive(Debug, Default, Serialize, Deserialize)]
pub(super) struct MaskedTail {
    pending: Vec<(u64, WireCells)>,
    composed: Vec<(u64, u64)>,
    masked: Vec<(u32, u64)>,
}

impl MaskedTail {
    /// The tail of `merges` and of the tables' masked counts, `None` when it would record nothing: the top page is then
    /// written in the format it had before masks.
    pub(super) fn of(merges: &MergeImage, masked: Vec<(u32, u64)>) -> Option<Self> {
        if merges.is_empty() && masked.is_empty() { return None; }
        Some(Self {
            pending: merges.pending.iter().map(|(place, moved)| (place.0, wire_cells(moved))).collect(),
            composed: merges.composed.iter().map(|(place, at)| (place.0, at.0)).collect(),
            masked,
        })
    }

    /// The merges and masked counts this tail records, refused where it is not canonical.
    pub(super) fn into_parts(self) -> Result<(MergeImage, Vec<(u32, u64)>)> {
        let ordered = |versions: &mut dyn Iterator<Item = u64>| {
            let versions: Vec<u64> = versions.collect();
            versions.windows(2).all(|pair| pair[0] < pair[1])
        };
        if !ordered(&mut self.pending.iter().map(|(place, _)| *place)) || !ordered(&mut self.composed.iter().map(|(place, _)| *place))
            || !self.masked.windows(2).all(|pair| pair[0].0 < pair[1].0) || self.masked.iter().any(|(_, count)| *count == 0)
            || (self.pending.is_empty() && self.composed.is_empty() && self.masked.is_empty())
        {
            return Err(corrupt("A masked top page's merges are malformed"));
        }
        let mut merges = MergeImage::default();
        for (place, moved) in self.pending {
            let moved = cells_of(moved)?;
            if moved.is_empty() { return Err(corrupt("A pending merge moves no cell")); }
            merges.pending.insert(Version(place), moved);
        }
        merges.composed = self.composed.into_iter().map(|(place, at)| (Version(place), Version(at))).collect();
        if merges.pending.keys().any(|place| merges.composed.contains_key(place)) {
            return Err(corrupt("A merge is both pending and composed"));
        }
        Ok((merges, self.masked))
    }
}

/// One masked live file of a leaf, as its mask page stores it.
#[derive(Serialize, Deserialize)]
struct WireOwned { database_id: Digest, seq: u64, owned: Option<WireCells>, mask_at: u64 }

/// The masks of one leaf's live files, in name order: never empty, since a leaf with no mask names no mask page.
#[derive(Serialize, Deserialize)]
pub(super) struct MaskPage { files: Vec<WireOwned> }

impl MaskPage {
    /// The mask page of `leaf`, `None` where it masks no file.
    pub(super) fn of(leaf: &Leaf) -> Option<Self> {
        (!leaf.masks.is_empty()).then(|| Self {
            files: leaf.masks.iter().map(|(name, owned)| WireOwned {
                database_id: name.space.bytes(), seq: name.seq, owned: owned.owned.as_ref().map(wire_cells), mask_at: owned.mask_at.0,
            }).collect(),
        })
    }

    /// Restores the masks into `leaf`, whose page the table page names beside this one: each names a live file of the
    /// leaf once.
    pub(super) fn restore(self, leaf: &mut Leaf) -> Result<()> {
        if self.files.is_empty() {
            return Err(corrupt("A mask page masks no file"));
        }
        for file in self.files {
            let name = ObjectName { space: ObjectSpace::from_bytes(file.database_id), seq: file.seq };
            if !leaf.live.contains_key(&name) {
                return Err(corrupt("A mask page masks a file its leaf does not hold live"));
            }
            let owned = OwnedCells { owned: file.owned.map(cells_of).transpose()?, mask_at: Version(file.mask_at) };
            if leaf.masks.insert(name, owned).is_some() {
                return Err(corrupt("A mask page masks one file twice"));
            }
        }
        Ok(())
    }
}
