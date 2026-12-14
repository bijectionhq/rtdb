//! File visibility masks stored in leaf mask pages.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use rtdb_value::{coord::Version, error::Result, hash::Digest, object::{ObjectName, ObjectSpace}};
use rtdb_domain::{cell::{CellMask, CellRange}};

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
