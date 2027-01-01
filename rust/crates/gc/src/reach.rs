//! Passive async walk of a lineage through its sharing birth references, used by erasure's outside reach.
//!
//! Object reachability for collection is decided by the pure `rtdb-reclaim` kernel ([`rtdb_reclaim::reach`],
//! [`rtdb_reclaim::decide_object_removal`], [`rtdb_reclaim::kept_answered_by_owner`]) over the evidence the collection
//! pass projects. Two walks read as they go. [`outside_scope`] finds which members' catalogs an erase must read, and the pure
//! [`rtdb_reclaim::OutsideWalk`] decides from their answers what it may puncture. [`reader_of`] looks for a reader of one file
//! in a family that is too large to project. Whom either visits, and in which order, the pure [`rtdb_reclaim::Readings`] says.

#[path = "reach_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reach_step;

use std::{ops::ControlFlow, collections::{BTreeMap, BTreeSet}, future::Future};

use rtdb_blob::Dated;
use rtdb_unit_contract::key::ObjectKey;
use rtdb_unit_store::lineage::{BirthWalk, MAX_CLOSURE_MEMBERS, REACH_ENTRIES, reach_limit};
use rtdb_reclaim::CatalogRoot;
use rtdb_reclaim::{
    Again, BirthUnderWay, OutsideMember, OutsideStep, OutsideWalk, PunctureScope, Reading, Readings, Relatives, StillChanging, Word,
};
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

pub trait BirthEdges: Send {
    fn incoming(&self, child: Uuid) -> impl Future<Output = Result<Option<(Uuid, CatalogRoot)>>> + Send;
    /// The next page of the births of `parent`, `None` once `walk` has taken the last one. A child without a catalog reads one that
    /// no record names, so it is asked in any case.
    fn outgoing_page(
        &self,
        parent: Uuid,
        walk: &mut BirthWalk,
    ) -> impl Future<Output = Result<Option<Vec<(Uuid, Option<CatalogRoot>)>>>> + Send;
    fn shares(&mut self, root: CatalogRoot, wanted: &BTreeSet<ObjectKey>) -> impl Future<Output = Result<bool>> + Send;
}

/// What a walk reads of the databases that it visits ([`outside_scope`]).
pub trait OutsideReads: BirthEdges {
    /// The children that a skipped `database` still holds an open fork edge for, but those that the erase reaches through it.
    fn under_way(&self, database: Uuid) -> impl Future<Output = Result<BTreeSet<Uuid>>> + Send;
    /// What `database`, which the erase does not cover, reads now.
    fn member(&self, database: Uuid) -> impl Future<Output = Result<OutsideMember>> + Send;
}

/// What a walk for a reader of one object reads of the databases that it visits ([`reader_of`]).
pub trait ReaderReads: BirthEdges {
    /// What the roots of `database` say of it, and whether one of them that counts names the object.
    fn roots(&self, database: Uuid) -> impl Future<Output = Result<(Word, bool)>> + Send;
}

/// The first database from `start`, over the births whose catalogs share `object`, that reads it. It refuses a family of more
/// than [`MAX_CLOSURE_MEMBERS`] and one that changes in every round, so nobody is left out in silence.
pub async fn reader_of(reads: &mut impl ReaderReads, start: Uuid, object: &ObjectKey) -> Result<Option<Uuid>> {
    let wanted = BTreeSet::from([object.clone()]);
    let mut readings = Readings::of([start]);
    let mut probed = BTreeMap::new();
    let mut due = Vec::new();
    loop {
        let Some(member) = reach_step::next_member(readings.unread(), &mut due) else {
            match readings.next_round().map_err(still_changing)? {
                Again::Settled => return Ok(None),
                Again::Visit(members) | Again::List(members) | Again::Read(members) => due = members,
            }
            continue;
        };
        if reads_object(reads, &mut readings, &mut probed, member, &wanted).await? {
            return Ok(Some(member));
        }
    }
}

async fn reads_object(
    reads: &mut impl ReaderReads, readings: &mut Readings, probed: &mut BTreeMap<CatalogRoot, bool>,
    member: Uuid, wanted: &BTreeSet<ObjectKey>,
) -> Result<bool> {
    if !reach_step::may_read(readings.contains(member), readings.len(), MAX_CLOSURE_MEMBERS) { return Err(reach_limit()); }
    let roots = Dated::read(reads.roots(member)).await?;
    let (word, reads_it) = *roots;
    if reads_it { return Ok(true); }
    let births = Dated::read(relatives(reads, probed, member, readings, wanted)).await?;
    readings.record(member, Reading::of(word, &roots, &births), births.into_value());
    Ok(false)
}

/// Which objects an erase may puncture: those of `wanted` that no database but `inside` reads. A database that may still be
/// born with one of them refuses the pass, which its timer runs again: its edge or its register is settled by then.
pub async fn outside_scope(
    reads: &mut impl OutsideReads, inside: BTreeSet<Uuid>, wanted: BTreeSet<ObjectKey>,
) -> Result<PunctureScope> {
    let mut walk = OutsideWalk::new(inside, wanted, MAX_CLOSURE_MEMBERS);
    loop {
        let visited = match next_visit(reads, walk.step()).await? {
            ControlFlow::Break(scope) => return Ok(scope),
            ControlFlow::Continue(visited) => visited,
        };
        let relatives = Dated::read(relatives(
            reads, &mut BTreeMap::new(), visited.database(), visited.readings(), visited.wanted(),
        )).await?;
        walk = visited.follow(relatives);
    }
}

async fn next_visit(
    reads: &mut impl OutsideReads, step: OutsideStep,
) -> Result<ControlFlow<PunctureScope, rtdb_reclaim::Visited>> {
    match step {
        OutsideStep::Done(scope) => Ok(ControlFlow::Break(scope)),
        OutsideStep::TooMany => Err(reach_limit()),
        OutsideStep::StillChanging(changing) => Err(still_changing(changing)),
        OutsideStep::Relist(visited) => Ok(ControlFlow::Continue(visited)),
        OutsideStep::Visit(visit) => visit_member(reads, visit).await.map(ControlFlow::Continue),
    }
}

async fn visit_member(reads: &mut impl OutsideReads, visit: rtdb_reclaim::outside::Visit) -> Result<rtdb_reclaim::Visited> {
    let database = visit.database();
    match reach_step::member_read(visit.is_inside()) {
        reach_step::ReadKind::OpenBirths => visit.inside(Dated::read(reads.under_way(database)).await?),
        reach_step::ReadKind::Catalog => visit.outside(Dated::read(reads.member(database)).await?),
    }.map_err(birth_under_way)
}

/// The refusal of a walk whose family changed in every round. Its pass fails, so its due tells of it, and runs again.
pub fn still_changing(StillChanging { database }: StillChanging) -> Anomaly {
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

/// The parent and the children of `database` that were read or whose birth catalog shares an object of `wanted`, streaming
/// outgoing birth references page by page. `probed` holds the answers of the birth catalogs for the same `wanted`.
async fn relatives(
    edges: &mut impl BirthEdges, probed: &mut BTreeMap<CatalogRoot, bool>, database: Uuid, readings: &Readings,
    wanted: &BTreeSet<ObjectKey>,
) -> Result<Relatives> {
    let parent = sharing_parent(edges, probed, database, readings, wanted).await?;
    let mut relatives = Relatives { parent, children: Vec::new() };
    let mut walk = BirthWalk::begin();
    while let Some(page) = edges.outgoing_page(database, &mut walk).await? {
        for (child, root) in page {
            let probe = reach_step::sharing_probe(readings.contains(child), root);
            relatives.children.extend(reach_step::followed(child, shares_cached(edges, probed, probe, wanted).await?));
        }
    }
    Ok(relatives)
}

async fn sharing_parent(
    edges: &mut impl BirthEdges, probed: &mut BTreeMap<CatalogRoot, bool>, database: Uuid, readings: &Readings,
    wanted: &BTreeSet<ObjectKey>,
) -> Result<Option<Uuid>> {
    let Some((parent, root)) = edges.incoming(database).await? else { return Ok(None) };
    let probe = reach_step::sharing_probe(readings.contains(parent), Some(root));
    Ok(reach_step::followed(parent, shares_cached(edges, probed, probe, wanted).await?))
}

async fn shares_cached(
    edges: &mut impl BirthEdges,
    cache: &mut BTreeMap<CatalogRoot, bool>,
    probe: Option<CatalogRoot>,
    wanted: &BTreeSet<ObjectKey>,
) -> Result<bool> {
    let Some(root) = probe else { return Ok(true); };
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

        async fn outgoing_page(&self, parent: Uuid, walk: &mut BirthWalk) -> Result<Option<Vec<(Uuid, Option<CatalogRoot>)>>> {
            if walk.references.asks().is_none() { return Ok(None); }
            walk.references.advance(None, None)?;
            let forks = [Some(ISSUER), self.referenced.then_some(FORK)];
            let born = forks.into_iter().flatten().filter(|_| parent == PARENT);
            Ok(Some(born.map(|child| (child, Some((PARENT, 1, [1; 32])))).collect()))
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

    /// The parent was born on a catalog of the owner and bears a fork from it, so the owner names both. Nobody has a root that
    /// names the file. While the parent is read the fork is born, or its birth ends.
    struct Bearing {
        borne: bool,
        read: std::sync::Mutex<Vec<Uuid>>,
    }

    const OWNER: Uuid = Uuid::from_u128(4);

    impl BirthEdges for Bearing {
        async fn incoming(&self, child: Uuid) -> Result<Option<(Uuid, CatalogRoot)>> {
            Ok((child != OWNER).then_some((OWNER, (OWNER, 1, [1; 32]))))
        }

        async fn outgoing_page(&self, parent: Uuid, walk: &mut BirthWalk) -> Result<Option<Vec<(Uuid, Option<CatalogRoot>)>>> {
            if walk.references.asks().is_none() { return Ok(None); }
            walk.references.advance(None, None)?;
            let born = [PARENT, FORK].into_iter().filter(|_| parent == OWNER);
            Ok(Some(born.map(|child| (child, Some((OWNER, 1, [1; 32])))).collect()))
        }

        async fn shares(&mut self, _: CatalogRoot, wanted: &BTreeSet<ObjectKey>) -> Result<bool> { Ok(wanted.contains(&file())) }
    }

    impl ReaderReads for Bearing {
        async fn roots(&self, database: Uuid) -> Result<(Word, bool)> {
            let mut read = self.read.lock().unwrap();
            read.push(database);
            if database != FORK { return Ok((Word::Rooted, false)); }
            let borne = self.borne && read.contains(&PARENT);
            Ok((if borne { Word::Rooted } else { Word::Rootless }, borne))
        }
    }

    /// The walk starts at the fork, which has no root yet. It comes to the parent over the owner's catalog, and then reads the
    /// fork again.
    #[tokio::test]
    async fn a_paged_walk_reads_a_fork_again_after_the_parent_that_bore_it_meanwhile() {
        for borne in [true, false] {
            let mut family = Bearing { borne, read: Default::default() };
            let reader = reader_of(&mut family, FORK, &file()).await.unwrap();
            assert_eq!(reader, borne.then_some(FORK));
            let read = family.read.into_inner().unwrap();
            assert_eq!((read[0], read.len(), read[read.len() - 1]), (FORK, 4, FORK), "{read:?}");
            assert_eq!(BTreeSet::from_iter(read), BTreeSet::from([FORK, OWNER, PARENT]));
        }
    }
}
