//! Pure synchronous reachability over projected roots, catalogs, birth references and references between databases
//! (Pass D §2, §3.2, I05-57; SHARD-v2 R60 P1 §6).
//!
//! No `async`, no IO, and no `why`/`Explanation`/`PathStep`.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_blob::key::ObjectKey;
use uuid::Uuid;

use crate::{
    evidence::{BirthReference, CatalogRoot, ReferenceReaders},
    kernel_step,
};

/// Missing or unreadable reachability evidence that aborts a removal check (Pass D N8).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MissingEvidence {
    /// A visited lineage member has no projected current root set.
    MemberRoots(Uuid),
    /// A current root has no projected reachable object set.
    RootObjects(CatalogRoot),
    /// A birth catalog reference has no projected index-page set.
    BirthIndexPages(CatalogRoot),
    /// A birth catalog reference has no projected historical object set.
    BirthHistoricalObjects(CatalogRoot),
}

/// Which readers of a lineage count during a reachability check.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReachReaders {
    Any,
    OtherThan(Uuid),
    Live,
}

/// Projected reachability evidence for one database and every lineage member its birth graph may touch.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ReachEvidence {
    pub disposed: BTreeSet<Uuid>,
    pub member_roots: BTreeMap<Uuid, BTreeSet<CatalogRoot>>,
    pub root_objects: BTreeMap<CatalogRoot, BTreeSet<ObjectKey>>,
    pub birth_index_pages: BTreeMap<CatalogRoot, BTreeSet<ObjectKey>>,
    pub birth_historical_objects: BTreeMap<CatalogRoot, BTreeSet<ObjectKey>>,
    pub incoming_birth: BTreeMap<Uuid, BirthReference>,
    pub outgoing_births: BTreeMap<Uuid, Vec<BirthReference>>,
    /// The references between databases to each projected member (SHARD-v2 R60 P1 §6): another database's catalog names objects
    /// the member governs. Projected with the member's roots, as its birth edges are; empty for every database never placed.
    pub incoming_refs: BTreeMap<Uuid, Vec<ReferenceReaders>>,
}

impl ReachEvidence {
    fn member_reaches(&self, member: Uuid, key: &ObjectKey) -> Result<bool, MissingEvidence> {
        let roots = self.member_roots.get(&member).ok_or(MissingEvidence::MemberRoots(member))?;
        for root in roots {
            let objs = self.root_objects.get(root).ok_or(MissingEvidence::RootObjects(*root))?;
            if objs.contains(key) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn birth_protects_page(&self, root: CatalogRoot, key: &ObjectKey) -> Result<bool, MissingEvidence> {
        let pages = self.birth_index_pages.get(&root).ok_or(MissingEvidence::BirthIndexPages(root))?;
        Ok(pages.contains(key))
    }

    fn birth_shares(&self, root: CatalogRoot, key: &ObjectKey) -> Result<bool, MissingEvidence> {
        let objs = self.birth_historical_objects.get(&root).ok_or(MissingEvidence::BirthHistoricalObjects(root))?;
        Ok(objs.contains(key))
    }
}

/// Returns the first reader in the sharing lineage that reaches or protects `key`, or `Ok(None)` if unreached.
///
/// Missing or unreadable root/birth evidence aborts with [`Err(MissingEvidence)`] rather than treating the
/// object as unreached (Pass D N8).
pub fn reach(
    evidence: &ReachEvidence,
    start: Uuid,
    key: &ObjectKey,
    readers: ReachReaders,
) -> Result<Option<Uuid>, MissingEvidence> {
    let protect_pages = matches!(readers, ReachReaders::Any | ReachReaders::OtherThan(_));
    // The walk runs over integer ids, each an index into `members`; kernel_step::reach_step pops the frontier,
    // marks the member visited and pushes the previous member's unvisited sharing neighbours.
    let mut members = vec![start];
    let mut ids = BTreeMap::from([(start, 0)]);
    let mut frontier = vec![0_u64];
    let mut visited = Vec::new();
    let mut successors = Vec::new();

    while let Some(id) = kernel_step::reach_step(&mut frontier, &mut visited, &successors) {
        successors.clear();
        // An id the walk never interned cannot be judged: refuse rather than call the object unreached.
        let Some(&member) = usize::try_from(id).ok().and_then(|index| members.get(index)) else {
            return Err(MissingEvidence::MemberRoots(start));
        };
        // A member's birth edges are projected together with its roots, so a member with no projected roots is
        // missing evidence even when the readers exclude its own roots.
        if !evidence.member_roots.contains_key(&member) {
            return Err(MissingEvidence::MemberRoots(member));
        }
        let included = match readers {
            ReachReaders::Any => true,
            ReachReaders::OtherThan(excluded) => member != excluded,
            ReachReaders::Live => !evidence.disposed.contains(&member),
        };
        if included && evidence.member_reaches(member, key)? {
            return Ok(Some(member));
        }
        if let Some(incoming) = evidence.incoming_birth.get(&member) {
            if protect_pages && evidence.birth_protects_page(incoming.root, key)? {
                return Ok(Some(member));
            }
            let parent = member_id(&mut members, &mut ids, incoming.database);
            if !kernel_step::is_visited(&visited, parent) && evidence.birth_shares(incoming.root, key)? {
                successors.push(parent);
            }
        }
        if let Some(outgoing) = evidence.outgoing_births.get(&member) {
            for child in outgoing {
                if protect_pages && evidence.birth_protects_page(child.root, key)? {
                    return Ok(Some(child.database));
                }
                let id = member_id(&mut members, &mut ids, child.database);
                if !kernel_step::is_visited(&visited, id) && evidence.birth_shares(child.root, key)? {
                    successors.push(id);
                }
            }
        }
        // A reference between databases protects what the referrer's current roots reach, and those of the database whose root
        // of roots lists the referrer, whatever the object is (SHARD-v2 R60 P1 §6). It is consulted only by a collection outside
        // home: a reference whose referrer home's own root of roots lists is never consulted by home, whose roots already reach
        // every image they list (SHARD-v2 §2).
        if let Some(references) = evidence.incoming_refs.get(&member) {
            for reference in references.iter().filter(|reference| reference.listing_catalog != Some(member)) {
                for reader in reference.readers() {
                    let id = member_id(&mut members, &mut ids, reader);
                    if !kernel_step::is_visited(&visited, id) && !successors.contains(&id) {
                        successors.push(id);
                    }
                }
            }
        }
    }
    Ok(None)
}

/// The walk's integer id of `database`, interning it on first sight.
fn member_id(members: &mut Vec<Uuid>, ids: &mut BTreeMap<Uuid, u64>, database: Uuid) -> u64 {
    *ids.entry(database).or_insert_with(|| {
        let id = u64::try_from(members.len()).expect("lineage member index fits in a reach id");
        members.push(database);
        id
    })
}

/// Prerequisites for a disposed leaf to release its incoming birth reference when its retirement records
/// still name objects shared through its birth catalog.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BirthReleaseCheck {
    pub is_disposed: bool,
    pub has_lineage_holds: bool,
    pub has_pending_registry: bool,
    pub has_incoming_birth: bool,
}

impl BirthReleaseCheck {
    pub fn ready(self) -> bool {
        self.is_disposed
            && !self.has_lineage_holds
            && !self.has_pending_registry
            && self.has_incoming_birth
    }
}

/// Whether every still-stored object in `kept` is covered by the leaf's incoming `birth` catalog.
pub fn kept_covered_by_birth(
    evidence: &ReachEvidence,
    birth: CatalogRoot,
    kept: &[ObjectKey],
) -> Result<bool, MissingEvidence> {
    for key in kept {
        if evidence.birth_protects_page(birth, key)? || evidence.birth_shares(birth, key)? {
            continue;
        }
        return Ok(false);
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    const PARENT: Uuid = Uuid::from_u128(1);
    const CHILD: Uuid = Uuid::from_u128(2);
    const BIRTH: CatalogRoot = (PARENT, 3, [4; 32]);
    const PARENT_ROOT: CatalogRoot = (PARENT, 5, [6; 32]);

    fn key(name: &str) -> ObjectKey {
        ObjectKey::new(name).unwrap()
    }

    #[test]
    fn reach_follows_sharing_birth_edges_and_protects_birth_pages() {
        let mut evidence = ReachEvidence::default();
        evidence.member_roots.insert(PARENT, BTreeSet::from([PARENT_ROOT]));
        evidence.member_roots.insert(CHILD, BTreeSet::new());
        evidence.root_objects.insert(PARENT_ROOT, BTreeSet::from([key("shared"), key("private")]));
        evidence.birth_index_pages.insert(BIRTH, BTreeSet::from([key("birth-page")]));
        evidence.birth_historical_objects.insert(BIRTH, BTreeSet::from([key("shared")]));
        evidence.incoming_birth.insert(CHILD, BirthReference { database: PARENT, root: BIRTH });
        evidence.outgoing_births.insert(PARENT, vec![BirthReference { database: CHILD, root: BIRTH }]);

        assert_eq!(reach(&evidence, CHILD, &key("shared"), ReachReaders::OtherThan(CHILD)), Ok(Some(PARENT)));
        assert_eq!(reach(&evidence, CHILD, &key("private"), ReachReaders::OtherThan(CHILD)), Ok(None));
        assert_eq!(reach(&evidence, CHILD, &key("birth-page"), ReachReaders::OtherThan(CHILD)), Ok(Some(CHILD)));
        assert_eq!(reach(&evidence, CHILD, &key("birth-page"), ReachReaders::Live), Ok(None));
        assert_eq!(kept_covered_by_birth(&evidence, BIRTH, &[key("birth-page"), key("shared")]), Ok(true));
        assert_eq!(kept_covered_by_birth(&evidence, BIRTH, &[key("private")]), Ok(false));
    }

    const HOME: Uuid = Uuid::from_u128(10);
    const GIVER: Uuid = Uuid::from_u128(11);
    const RECEIVER: Uuid = Uuid::from_u128(12);
    const HOME_ROOT: CatalogRoot = (HOME, 7, [7; 32]);
    const RECEIVER_ROOT: CatalogRoot = (RECEIVER, 8, [8; 32]);

    /// A merged giver whose files home composed and a split receiver still lists (SHARD-v2 R60 P1 §6).
    fn referred() -> ReachEvidence {
        let mut evidence = ReachEvidence::default();
        evidence.member_roots.insert(GIVER, BTreeSet::new());
        evidence.member_roots.insert(HOME, BTreeSet::from([HOME_ROOT]));
        evidence.member_roots.insert(RECEIVER, BTreeSet::from([RECEIVER_ROOT]));
        evidence.root_objects.insert(HOME_ROOT, BTreeSet::from([key("composed")]));
        evidence.root_objects.insert(RECEIVER_ROOT, BTreeSet::from([key("split")]));
        evidence.incoming_refs.insert(GIVER, vec![
            ReferenceReaders { referrer: HOME, listing_catalog: None },
            ReferenceReaders { referrer: RECEIVER, listing_catalog: Some(HOME) },
        ]);
        evidence
    }

    #[test]
    fn a_reference_keeps_what_its_referrer_or_the_root_of_roots_listing_it_reaches_for_a_collection_outside_home() {
        let evidence = referred();
        assert_eq!(reach(&evidence, GIVER, &key("composed"), ReachReaders::OtherThan(GIVER)), Ok(Some(HOME)),
            "a merged giver's disposal keeps the files home composed");
        assert_eq!(reach(&evidence, GIVER, &key("split"), ReachReaders::OtherThan(GIVER)), Ok(Some(RECEIVER)),
            "and those a split receiver still lists");
        assert_eq!(reach(&evidence, GIVER, &key("gone"), ReachReaders::OtherThan(GIVER)), Ok(None),
            "what no referrer reaches goes");
        let mut retired = evidence.clone();
        retired.incoming_refs.remove(&GIVER);
        assert_eq!(reach(&retired, GIVER, &key("composed"), ReachReaders::OtherThan(GIVER)), Ok(None),
            "without the reference the owner's collection does not see home");
        let mut disposed = evidence.clone();
        disposed.disposed.insert(HOME);
        assert_eq!(reach(&disposed, GIVER, &key("composed"), ReachReaders::Live), Ok(None), "a disposed referrer is no live reader");
    }

    #[test]
    fn home_never_consults_a_reference_whose_referrer_its_own_root_of_roots_lists() {
        let mut evidence = referred();
        evidence.incoming_refs.insert(HOME, vec![ReferenceReaders { referrer: RECEIVER, listing_catalog: Some(HOME) }]);
        assert_eq!(reach(&evidence, HOME, &key("split"), ReachReaders::OtherThan(HOME)), Ok(None),
            "home's own roots reach every image they list, so its collection reads no reference");
        let mut unprojected = referred();
        unprojected.member_roots.remove(&RECEIVER);
        assert_eq!(reach(&unprojected, GIVER, &key("split"), ReachReaders::OtherThan(GIVER)), Err(MissingEvidence::MemberRoots(RECEIVER)),
            "an unread referrer aborts, never reads as unreached");
    }

    #[test]
    fn missing_evidence_aborts_reach_with_error() {
        let empty = ReachEvidence::default();
        assert_eq!(reach(&empty, CHILD, &key("x"), ReachReaders::Any), Err(MissingEvidence::MemberRoots(CHILD)));

        let mut missing_root_objects = ReachEvidence::default();
        missing_root_objects.member_roots.insert(PARENT, BTreeSet::from([PARENT_ROOT]));
        assert_eq!(
            reach(&missing_root_objects, PARENT, &key("x"), ReachReaders::Any),
            Err(MissingEvidence::RootObjects(PARENT_ROOT)),
        );

        let mut missing_birth_pages = ReachEvidence::default();
        missing_birth_pages.member_roots.insert(CHILD, BTreeSet::new());
        missing_birth_pages.incoming_birth.insert(CHILD, BirthReference { database: PARENT, root: BIRTH });
        assert_eq!(
            reach(&missing_birth_pages, CHILD, &key("x"), ReachReaders::Any),
            Err(MissingEvidence::BirthIndexPages(BIRTH)),
        );

        // An excluded member's own roots do not count, but its unprojected birth edges are still missing evidence.
        assert_eq!(
            reach(&ReachEvidence::default(), CHILD, &key("x"), ReachReaders::OtherThan(CHILD)),
            Err(MissingEvidence::MemberRoots(CHILD)),
        );

        missing_birth_pages.birth_index_pages.insert(BIRTH, BTreeSet::new());
        assert_eq!(
            reach(&missing_birth_pages, CHILD, &key("x"), ReachReaders::Any),
            Err(MissingEvidence::BirthHistoricalObjects(BIRTH)),
        );
    }
}
