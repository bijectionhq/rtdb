//! Passive async reachability traversal over object-store roots and birth references,
//! delegating pure birth-release eligibility to [`rtdb_reclaim::BirthReleaseCheck`].

use std::{collections::BTreeSet, future::Future};

use rtdb_blob::key::ObjectKey;
pub use rtdb_reclaim::{BirthReleaseCheck, CatalogRoot};
use rtdb_value::error::Result;
use uuid::Uuid;

pub(crate) trait BirthEdges: Send {
    fn incoming(&self, child: Uuid) -> impl Future<Output = Result<Option<(Uuid, CatalogRoot)>>> + Send;
    fn outgoing(&self, parent: Uuid) -> impl Future<Output = Result<Vec<(Uuid, CatalogRoot)>>> + Send;
    fn shares(&mut self, root: CatalogRoot, wanted: &BTreeSet<ObjectKey>) -> impl Future<Output = Result<bool>> + Send;
    fn protects_page(&mut self, root: CatalogRoot, key: &ObjectKey) -> impl Future<Output = Result<bool>> + Send;
}

pub(crate) trait CurrentReaders: Send {
    fn disposed(&self, database: Uuid) -> impl Future<Output = Result<bool>> + Send;
    fn contains(&mut self, database: Uuid, key: &ObjectKey) -> impl Future<Output = Result<bool>> + Send;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Readers {
    Any,
    OtherThan(Uuid),
    Live,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum BirthPages<'a> {
    FollowReferences,
    Protect(&'a ObjectKey),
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

    pub(crate) async fn follow(
        &mut self, edges: &mut impl BirthEdges, member: Uuid, wanted: &BTreeSet<ObjectKey>, pages: BirthPages<'_>,
    ) -> Result<Option<Uuid>> {
        if let Some((parent, root)) = edges.incoming(member).await? {
            if let BirthPages::Protect(key) = pages
                && edges.protects_page(root, key).await?
            {
                return Ok(Some(member));
            }
            if !self.seen.contains(&parent) && edges.shares(root, wanted).await? {
                self.pending.push(parent);
            }
        }
        for (child, root) in edges.outgoing(member).await? {
            if let BirthPages::Protect(key) = pages
                && edges.protects_page(root, key).await?
            {
                return Ok(Some(child));
            }
            if !self.seen.contains(&child) && edges.shares(root, wanted).await? {
                self.pending.push(child);
            }
        }
        Ok(None)
    }
}

pub(crate) async fn reach(
    current: &mut impl CurrentReaders, edges: &mut impl BirthEdges, start: Uuid, key: &ObjectKey, readers: Readers,
) -> Result<Option<Uuid>> {
    let mut walk = BranchWalk::from_members([start]);
    let wanted = BTreeSet::from([key.clone()]);
    let pages = match readers {
        Readers::Any | Readers::OtherThan(_) => BirthPages::Protect(key),
        Readers::Live => BirthPages::FollowReferences,
    };
    while let Some(member) = walk.next_member() {
        let included = match readers {
            Readers::Any => true,
            Readers::OtherThan(excluded) => member != excluded,
            Readers::Live => !current.disposed(member).await?,
        };
        if included && current.contains(member, key).await? {
            return Ok(Some(member));
        }
        if let Some(owner) = walk.follow(edges, member, &wanted, pages).await? {
            return Ok(Some(owner));
        }
    }
    Ok(None)
}

/// Whether every still-stored object `kept` by a disposed leaf's pending retirement records is covered by its incoming
/// `birth` catalog (either a protected index page of `birth`, or an object `birth` shares with its owner and remaining
/// readers).
pub(crate) async fn kept_covered_by_birth(
    edges: &mut impl BirthEdges, birth: CatalogRoot, kept: &[ObjectKey],
) -> Result<bool> {
    for key in kept {
        if edges.protects_page(birth, key).await? {
            continue;
        }
        let wanted = BTreeSet::from([key.clone()]);
        if !edges.shares(birth, &wanted).await? {
            return Ok(false);
        }
    }
    Ok(true)
}
