//! Collection over placed catalog roots and the birth references that share them.

use std::{collections::BTreeSet, future::Future};

use {rtdb_value::error::Result, rtdb_store::key::ObjectKey};
use uuid::Uuid;

pub mod disposal;
pub mod placed;

pub type CatalogRoot = (Uuid, u64, [u8; 32]);

pub trait BirthEdges: Send {
    fn incoming(&self, child: Uuid) -> impl Future<Output = Result<Option<(Uuid, CatalogRoot)>>> + Send;
    fn outgoing(&self, parent: Uuid) -> impl Future<Output = Result<Vec<(Uuid, CatalogRoot)>>> + Send;
    fn shares(&mut self, root: CatalogRoot, wanted: &BTreeSet<ObjectKey>) -> impl Future<Output = Result<bool>> + Send;
    fn protects_page(&mut self, root: CatalogRoot, key: &ObjectKey) -> impl Future<Output = Result<bool>> + Send;
}

pub trait CurrentReaders: Send {
    fn disposed(&self, database: Uuid) -> impl Future<Output = Result<bool>> + Send;
    fn contains(&mut self, database: Uuid, key: &ObjectKey) -> impl Future<Output = Result<bool>> + Send;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Readers {
    Any,
    OtherThan(Uuid),
    Live,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BirthPages<'a> {
    FollowReferences,
    Protect(&'a ObjectKey),
}

pub struct BranchWalk {
    pending: Vec<Uuid>,
    seen: BTreeSet<Uuid>,
}

impl BranchWalk {
    pub fn from_members(members: impl IntoIterator<Item = Uuid>) -> Self {
        Self { pending: members.into_iter().collect(), seen: BTreeSet::new() }
    }

    pub fn next_member(&mut self) -> Option<Uuid> {
        while let Some(member) = self.pending.pop() {
            if self.seen.insert(member) {
                return Some(member);
            }
        }
        None
    }

    pub async fn follow(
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

pub async fn reach(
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

/// Prerequisites for a disposed leaf to enter phase two of disposal (sweeping its own prefixes and releasing its
/// incoming birth reference) when its own retirement records still hold objects shared with its birth catalog.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BirthReleaseCheck {
    pub certified_disposal: bool,
    pub has_lineage_holds: bool,
    pub has_pending_registry: bool,
    pub has_incoming_birth: bool,
}

impl BirthReleaseCheck {
    pub fn ready(self) -> bool {
        self.certified_disposal
            && !self.has_lineage_holds
            && !self.has_pending_registry
            && self.has_incoming_birth
    }
}

/// Whether every still-stored object `kept` by a disposed leaf's pending retirement records is covered by its incoming
/// `birth` catalog (either a protected index page of `birth`, or an object `birth` shares with its owner and remaining
/// readers).
pub async fn kept_covered_by_birth(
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

#[cfg(test)]
mod tests {
    use super::*;

    const PARENT: Uuid = Uuid::from_u128(1);
    const CHILD: Uuid = Uuid::from_u128(2);
    const BIRTH: CatalogRoot = (PARENT, 3, [4; 32]);

    struct Birth {
        shared: bool,
    }

    impl BirthEdges for Birth {
        async fn incoming(&self, child: Uuid) -> Result<Option<(Uuid, CatalogRoot)>> {
            Ok((child == CHILD).then_some((PARENT, BIRTH)))
        }

        async fn outgoing(&self, parent: Uuid) -> Result<Vec<(Uuid, CatalogRoot)>> {
            Ok(if parent == PARENT { vec![(CHILD, BIRTH)] } else { Vec::new() })
        }

        async fn shares(&mut self, _: CatalogRoot, _: &BTreeSet<ObjectKey>) -> Result<bool> {
            Ok(self.shared)
        }

        async fn protects_page(&mut self, _: CatalogRoot, key: &ObjectKey) -> Result<bool> {
            Ok(key.as_str() == "page")
        }
    }

    struct ChildReader;

    impl CurrentReaders for ChildReader {
        async fn disposed(&self, database: Uuid) -> Result<bool> {
            Ok(database == PARENT)
        }

        async fn contains(&mut self, database: Uuid, key: &ObjectKey) -> Result<bool> {
            Ok(database == CHILD && key.as_str() == "file")
        }
    }

    #[tokio::test]
    async fn collection_distinguishes_birth_page_protection_from_a_live_reader() {
        let page = ObjectKey::new("page").unwrap();
        let file = ObjectKey::new("file").unwrap();
        let mut birth = Birth { shared: true };

        assert_eq!(reach(&mut ChildReader, &mut birth, PARENT, &page, Readers::OtherThan(PARENT)).await.unwrap(), Some(CHILD));
        assert_eq!(reach(&mut ChildReader, &mut birth, PARENT, &page, Readers::Live).await.unwrap(), None);
        assert_eq!(reach(&mut ChildReader, &mut birth, PARENT, &file, Readers::Live).await.unwrap(), Some(CHILD));

        birth.shared = false;
        assert_eq!(reach(&mut ChildReader, &mut birth, PARENT, &file, Readers::Live).await.unwrap(), None);
    }

    #[tokio::test]
    async fn two_phase_birth_release_requires_certified_leaf_and_birth_coverage() {
        let ready = BirthReleaseCheck {
            certified_disposal: true,
            has_lineage_holds: false,
            has_pending_registry: false,
            has_incoming_birth: true,
        };
        assert!(ready.ready());
        assert!(!BirthReleaseCheck { certified_disposal: false, ..ready }.ready());
        assert!(!BirthReleaseCheck { has_lineage_holds: true, ..ready }.ready());
        assert!(!BirthReleaseCheck { has_pending_registry: true, ..ready }.ready());
        assert!(!BirthReleaseCheck { has_incoming_birth: false, ..ready }.ready());

        let page = ObjectKey::new("page").unwrap();
        let shared = ObjectKey::new("file").unwrap();
        let mut birth = Birth { shared: true };
        assert!(kept_covered_by_birth(&mut birth, BIRTH, &[]).await.unwrap());
        assert!(kept_covered_by_birth(&mut birth, BIRTH, &[page.clone(), shared.clone()]).await.unwrap());

        birth.shared = false;
        assert!(kept_covered_by_birth(&mut birth, BIRTH, &[page.clone()]).await.unwrap());
        assert!(!kept_covered_by_birth(&mut birth, BIRTH, &[page, shared]).await.unwrap());
    }
}
