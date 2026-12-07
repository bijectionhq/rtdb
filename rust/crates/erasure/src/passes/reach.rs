//! Passive async walk of a lineage through its sharing birth references, used by erasure's outside reach.
//!
//! Object reachability for collection is decided by the pure `rtdb-reclaim` kernel ([`rtdb_reclaim::reach`],
//! [`rtdb_reclaim::decide_object_removal`], [`rtdb_reclaim::kept_covered_by_birth`]) over the evidence the collection
//! pass projects; this walk only finds which members' catalogs an erase must read.

use std::{collections::BTreeSet, future::Future};

use rtdb_blob::key::ObjectKey;
pub use rtdb_reclaim::CatalogRoot;
use rtdb_value::error::Result;
use uuid::Uuid;

pub(crate) trait BirthEdges: Send {
    fn incoming(&self, child: Uuid) -> impl Future<Output = Result<Option<(Uuid, CatalogRoot)>>> + Send;
    fn outgoing(&self, parent: Uuid) -> impl Future<Output = Result<Vec<(Uuid, CatalogRoot)>>> + Send;
    fn shares(&mut self, root: CatalogRoot, wanted: &BTreeSet<ObjectKey>) -> impl Future<Output = Result<bool>> + Send;
}

pub(crate) struct BranchWalk {
    pending: Vec<Uuid>,
    seen: BTreeSet<Uuid>,
}

impl BranchWalk {
    pub(crate) fn from_members(members: impl IntoIterator<Item = Uuid>) -> Self {
        Self { pending: members.into_iter().collect(), seen: BTreeSet::new() }
    }

    pub(crate) fn next_member(&mut self) -> Option<Uuid> {
        while let Some(member) = self.pending.pop() {
            if self.seen.insert(member) {
                return Some(member);
            }
        }
        None
    }

    /// Queues `member`'s parent and children whose birth catalog shares one of `wanted`.
    pub(crate) async fn follow(
        &mut self, edges: &mut impl BirthEdges, member: Uuid, wanted: &BTreeSet<ObjectKey>,
    ) -> Result<()> {
        if let Some((parent, root)) = edges.incoming(member).await?
            && !self.seen.contains(&parent)
            && edges.shares(root, wanted).await?
        {
            self.pending.push(parent);
        }
        for (child, root) in edges.outgoing(member).await? {
            if !self.seen.contains(&child) && edges.shares(root, wanted).await? {
                self.pending.push(child);
            }
        }
        Ok(())
    }
}
