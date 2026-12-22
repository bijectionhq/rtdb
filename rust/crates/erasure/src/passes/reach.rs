//! Passive async walk of a lineage through its sharing birth references, used by erasure's outside reach.
//!
//! Object reachability for collection is decided by the pure `rtdb-reclaim` kernel ([`rtdb_reclaim::reach`],
//! [`rtdb_reclaim::decide_object_removal`], [`rtdb_reclaim::kept_answered_by_owner`]) over the evidence the collection
//! pass projects; this walk only finds which members' catalogs an erase must read.

use std::{collections::{BTreeMap, BTreeSet}, future::Future};

use rtdb_blob::{ListContinuation, key::ObjectKey};
use rtdb_lineage::lineage::{MAX_CLOSURE_MEMBERS, REACH_ENTRIES, reach_limit};
pub use rtdb_reclaim::CatalogRoot;
use rtdb_value::error::Result;
use uuid::Uuid;

pub(crate) trait BirthEdges: Send {
    fn incoming(&self, child: Uuid) -> impl Future<Output = Result<Option<(Uuid, CatalogRoot)>>> + Send;
    fn outgoing_page(
        &self,
        parent: Uuid,
        after: Option<&ListContinuation>,
    ) -> impl Future<Output = Result<(Vec<(Uuid, CatalogRoot)>, Option<ListContinuation>)>> + Send;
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

    pub(crate) fn next_member(&mut self) -> Result<Option<Uuid>> {
        while let Some(member) = self.pending.pop() {
            if self.seen.insert(member) {
                if self.seen.len() > MAX_CLOSURE_MEMBERS {
                    return Err(reach_limit());
                }
                return Ok(Some(member));
            }
        }
        Ok(None)
    }

    /// Queues `member`'s parent and children whose birth catalog shares one of `wanted`, streaming outgoing birth
    /// references page by page and deduplicating repeated birth-catalog probes within the call.
    pub(crate) async fn follow(
        &mut self, edges: &mut impl BirthEdges, member: Uuid, wanted: &BTreeSet<ObjectKey>,
    ) -> Result<()> {
        let mut probed: BTreeMap<CatalogRoot, bool> = BTreeMap::new();
        if let Some((parent, root)) = edges.incoming(member).await?
            && !self.seen.contains(&parent)
            && shares_cached(edges, &mut probed, root, wanted).await?
        {
            self.pending.push(parent);
        }
        let mut after = None;
        loop {
            let (page, next) = edges.outgoing_page(member, after.as_ref()).await?;
            for (child, root) in page {
                if !self.seen.contains(&child) && shares_cached(edges, &mut probed, root, wanted).await? {
                    self.pending.push(child);
                }
            }
            after = next;
            if after.is_none() {
                break;
            }
        }
        Ok(())
    }
}

async fn shares_cached(
    edges: &mut impl BirthEdges,
    cache: &mut BTreeMap<CatalogRoot, bool>,
    root: CatalogRoot,
    wanted: &BTreeSet<ObjectKey>,
) -> Result<bool> {
    if let Some(&shared) = cache.get(&root) {
        return Ok(shared);
    }
    let shared = edges.shares(root, wanted).await?;
    if cache.len() >= REACH_ENTRIES {
        cache.clear();
    }
    cache.insert(root, shared);
    Ok(shared)
}
