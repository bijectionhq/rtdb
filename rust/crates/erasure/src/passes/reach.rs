//! Passive async walk of a lineage through its sharing birth references, used by erasure's outside reach.
//!
//! Object reachability for collection is decided by the pure `rtdb-reclaim` kernel ([`rtdb_reclaim::reach`],
//! [`rtdb_reclaim::decide_object_removal`], [`rtdb_reclaim::kept_answered_by_owner`]) over the evidence the collection
//! pass projects. This walk finds which members' catalogs an erase must read, and the pure [`rtdb_reclaim::OutsideWalk`]
//! decides from their answers what it may puncture.

use std::{collections::{BTreeMap, BTreeSet}, future::Future};

use rtdb_blob::{Dated, ListContinuation, key::ObjectKey};
use rtdb_lineage::lineage::{MAX_CLOSURE_MEMBERS, REACH_ENTRIES, reach_limit};
pub use rtdb_reclaim::CatalogRoot;
use rtdb_reclaim::{BirthUnderWay, OutsideMember, OutsideStep, OutsideWalk, PunctureScope, Relatives, StillChanging, Visited};
use rtdb_value::error::{Anomaly, Result};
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

/// What a walk reads of the databases that it visits ([`outside_scope`]).
pub(crate) trait OutsideReads: BirthEdges {
    /// The children that a skipped `database` still holds an open fork edge for, but those that the erase reaches through it.
    fn under_way(&self, database: Uuid) -> impl Future<Output = Result<BTreeSet<Uuid>>> + Send;
    /// What `database`, which the erase does not cover, reads now.
    fn member(&self, database: Uuid) -> impl Future<Output = Result<OutsideMember>> + Send;
}

/// Which objects an erase may puncture: those of `wanted` that no database but `inside` reads. A database that may still be
/// born with one of them refuses the pass, which its timer runs again: its edge or its register is settled by then.
pub(crate) async fn outside_scope(
    reads: &mut impl OutsideReads, inside: BTreeSet<Uuid>, wanted: BTreeSet<ObjectKey>,
) -> Result<PunctureScope> {
    let mut walk = OutsideWalk::new(inside, wanted, MAX_CLOSURE_MEMBERS);
    loop {
        let visit = match walk.step() {
            OutsideStep::Done(scope) => return Ok(scope),
            OutsideStep::TooMany => return Err(reach_limit()),
            OutsideStep::StillChanging(changing) => return Err(still_changing(changing)),
            OutsideStep::Relist(visited) => {
                let relatives = Dated::read(relatives(reads, &visited)).await?;
                walk = visited.follow(relatives);
                continue;
            }
            OutsideStep::Visit(visit) => visit,
        };
        let database = visit.database();
        let visited = if visit.is_inside() {
            visit.inside(Dated::read(reads.under_way(database)).await?)
        } else {
            visit.outside(Dated::read(reads.member(database)).await?)
        }.map_err(birth_under_way)?;
        let relatives = Dated::read(relatives(reads, &visited)).await?;
        walk = visited.follow(relatives);
    }
}

/// The refusal of a walk whose family changed in every round. Its pass fails, so its due tells of it, and runs again.
pub(super) fn still_changing(StillChanging { database }: StillChanging) -> Anomaly {
    let limit = reach_limit();
    tracing::warn!(%database, code = limit.code.name, rounds = rtdb_reclaim::MAX_ROUNDS,
        "A walk for the readers of a file did not end, because forks of a family were born or ended in every round. This database had to be read again");
    Anomaly::from_code(limit.code, format!("The family of {database} changed in each of {} rounds", rtdb_reclaim::MAX_ROUNDS))
}

/// The incident of an erase near its deadline carries only the code, so the database that it waits for is named here.
fn birth_under_way(BirthUnderWay { child }: BirthUnderWay) -> Anomaly {
    tracing::warn!(database = %child, code = crate::errors::ERASE_BIRTH_UNDER_WAY.name,
        "An erase waits for this database, whose birth is open. A fork settles by itself. The successor of a declared loss needs its declaration repeated");
    Anomaly::from_code(crate::errors::ERASE_BIRTH_UNDER_WAY, format!("The birth of {child} is open, and it would read a file of this erase"))
}

/// The parent and the children of a visited database whose birth catalog shares a wanted object, streaming outgoing birth
/// references page by page and deduplicating repeated birth-catalog probes within the call.
async fn relatives(edges: &mut impl BirthEdges, visited: &Visited) -> Result<Relatives> {
    let mut probed: BTreeMap<CatalogRoot, bool> = BTreeMap::new();
    let mut relatives = Relatives::default();
    if let Some((parent, root)) = edges.incoming(visited.database()).await?
        && !visited.is_seen(parent)
        && shares_cached(edges, &mut probed, root, visited.wanted()).await?
    {
        relatives.parent = Some(parent);
    }
    let mut after = None;
    loop {
        let (page, next) = edges.outgoing_page(visited.database(), after.as_ref()).await?;
        for (child, root) in page {
            if !visited.is_seen(child) && shares_cached(edges, &mut probed, root, visited.wanted()).await? {
                relatives.children.push(child);
            }
        }
        after = next;
        if after.is_none() {
            break;
        }
    }
    Ok(relatives)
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

#[cfg(test)]
mod tests {
    use super::*;

    const ISSUER: Uuid = Uuid::from_u128(1);
    const PARENT: Uuid = Uuid::from_u128(2);
    const FORK: Uuid = Uuid::from_u128(3);

    /// A parent that was disposed, its fork that issues the erase, and another fork of it. Every birth catalog names the one
    /// file.
    struct Family {
        edges: BTreeSet<Uuid>,
        /// The fork wrote its birth reference before its register admitted it.
        referenced: bool,
        fork: OutsideMember,
    }

    fn file() -> ObjectKey { ObjectKey::new("shared").unwrap() }

    impl BirthEdges for Family {
        async fn incoming(&self, child: Uuid) -> Result<Option<(Uuid, CatalogRoot)>> {
            Ok((child != PARENT).then_some((PARENT, (PARENT, 1, [1; 32]))))
        }

        async fn outgoing_page(
            &self, parent: Uuid, _: Option<&ListContinuation>,
        ) -> Result<(Vec<(Uuid, CatalogRoot)>, Option<ListContinuation>)> {
            let forks = [Some(ISSUER), self.referenced.then_some(FORK)];
            let born = forks.into_iter().flatten().filter(|_| parent == PARENT);
            Ok((born.map(|child| (child, (PARENT, 1, [1; 32]))).collect(), None))
        }

        async fn shares(&mut self, _: CatalogRoot, wanted: &BTreeSet<ObjectKey>) -> Result<bool> { Ok(wanted.contains(&file())) }
    }

    impl OutsideReads for Family {
        async fn under_way(&self, database: Uuid) -> Result<BTreeSet<Uuid>> {
            Ok(if database == PARENT { self.edges.clone() } else { BTreeSet::new() })
        }

        async fn member(&self, database: Uuid) -> Result<OutsideMember> {
            assert_eq!(database, FORK, "the erase covers every other one");
            Ok(self.fork.clone())
        }
    }

    async fn scope(edge: bool, referenced: bool, fork: OutsideMember) -> Result<PunctureScope> {
        let edges = edge.then_some(FORK).into_iter().collect();
        outside_scope(&mut Family { edges, referenced, fork }, BTreeSet::from([ISSUER, PARENT]), BTreeSet::from([file()])).await
    }

    /// The parent is disposed, so the erase of its fork skips it with everything that its edges pin.
    #[tokio::test]
    async fn an_erase_waits_for_a_fork_that_a_disposed_parent_is_bearing() {
        for (edge, referenced) in [(true, false), (true, true), (false, true)] {
            let refused = scope(edge, referenced, OutsideMember::Unborn).await.unwrap_err();
            assert_eq!(refused.code, crate::errors::ERASE_BIRTH_UNDER_WAY, "edge {edge}, reference {referenced}");
        }
        let borne = scope(false, true, OutsideMember::Reads(BTreeSet::from([file()]))).await.unwrap();
        assert!(!borne.may_puncture(&file()), "the fork that was born reads the file");
        let refused = scope(false, false, OutsideMember::ReadsNothing).await.unwrap();
        assert!(refused.may_puncture(&file()), "no fork of this birth ever reads it");
    }
}
