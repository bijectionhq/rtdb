//! Constructor-injected `NodeHeads` for `rtdb-cell-api` with zero `OnceLock`s (Pass N §3.3, I09-52).

use std::sync::Arc;

use rtdb_cell::grant_roots::RemoteFootprintRoots;
use rtdb_cell::head_access::{FootprintInventory, ForkFilterReader, HeadAccess, SealedChangesReader};
use rtdb_cell::seal_history::SealHistory;

/// Complete collaborator bundle passed to [`NodeHeads::new`] at construction time.
/// Every collaborator is present from birth; no post-construction `OnceLock::set` exists.
pub struct CellHeadsCollaborators {
    pub access: HeadAccess,
    pub seal_history: Option<SealHistory>,
    pub fork_filter_reader: Option<ForkFilterReader>,
    pub sealed_changes_reader: Option<SealedChangesReader>,
    pub footprint_inventory: Option<FootprintInventory>,
    pub remote_footprint_roots: Option<RemoteFootprintRoots>,
}

/// Passive heads route owned by `rtdb-cell-api` with all collaborators constructor-injected.
pub struct NodeHeads {
    access: HeadAccess,
    seal_history: Option<SealHistory>,
    fork_filter_reader: Option<ForkFilterReader>,
    sealed_changes_reader: Option<SealedChangesReader>,
    footprint_inventory: Option<FootprintInventory>,
    remote_footprint_roots: Option<RemoteFootprintRoots>,
}

impl NodeHeads {
    pub fn new(collaborators: CellHeadsCollaborators) -> Arc<Self> {
        Arc::new(Self {
            access: collaborators.access,
            seal_history: collaborators.seal_history,
            fork_filter_reader: collaborators.fork_filter_reader,
            sealed_changes_reader: collaborators.sealed_changes_reader,
            footprint_inventory: collaborators.footprint_inventory,
            remote_footprint_roots: collaborators.remote_footprint_roots,
        })
    }

    pub fn access(&self) -> &HeadAccess {
        &self.access
    }

    pub fn seal_history(&self) -> Option<&SealHistory> {
        self.seal_history.as_ref()
    }

    pub fn fork_filter_reader(&self) -> Option<&ForkFilterReader> {
        self.fork_filter_reader.as_ref()
    }

    pub fn sealed_changes_reader(&self) -> Option<&SealedChangesReader> {
        self.sealed_changes_reader.as_ref()
    }

    pub fn footprint_inventory(&self) -> Option<&FootprintInventory> {
        self.footprint_inventory.as_ref()
    }

    pub fn remote_footprint_roots(&self) -> Option<&RemoteFootprintRoots> {
        self.remote_footprint_roots.as_ref()
    }
}

impl std::fmt::Debug for NodeHeads {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NodeHeads")
            .field("cell", &self.access.cell())
            .field("has_seal_history", &self.seal_history.is_some())
            .field("has_fork_filter_reader", &self.fork_filter_reader.is_some())
            .field("has_sealed_changes_reader", &self.sealed_changes_reader.is_some())
            .field("has_footprint_inventory", &self.footprint_inventory.is_some())
            .field("has_remote_footprint_roots", &self.remote_footprint_roots.is_some())
            .finish()
    }
}
