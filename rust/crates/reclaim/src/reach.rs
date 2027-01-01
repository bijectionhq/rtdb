//! Pure synchronous reachability over projected roots, catalogs, birth references (Pass D §2, §3.2, I05-57).
//!
//! No `async`, no IO, and no `why`/`Explanation`/`PathStep`.

#[path = "reach_w50_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reach_w50_step;

#[path = "reach_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reach_step;
use reach_step as step;

use std::collections::{BTreeMap, BTreeSet};

use rtdb_blob::{Dated, Listing, ReadSince, Walked};
use rtdb_unit_contract::key::ObjectKey;
use uuid::Uuid;

use crate::{
    counted_roots::{Counted, counted, selected_roots},
    evidence::{BirthReference, CatalogRoot},
    kernel_step,
    reading_order::{Again, Reading, Word},
    readings::{Readings, Relative, Relatives},
    reach_walk::{self, Met},
};

/// Missing or unreadable reachability evidence that aborts a removal check (Pass D N8).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MissingEvidence {
    /// A visited lineage member has no projected current root set, or one that was read too early to say that it has none,
    /// or births that were listed too early to name everyone who reads its files.
    MemberRoots(Uuid),
    /// A current root has no projected reachable object set.
    RootObjects(CatalogRoot),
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

impl ReachReaders {
    /// Which roots of `member` count for these readers.
    pub fn counted(self, member: Uuid, disposed: bool) -> Counted {
        let scope = match self {
            Self::Any => step::Readers::Any,
            Self::Live => step::Readers::Live,
            Self::OtherThan(db) => step::Readers::OtherThan(db.as_u128()),
        };
        counted(step::exclude_member(scope, member.as_u128()), step::only_living(scope), disposed)
    }
}

/// Projected reachability evidence for one database and every lineage member its birth graph may touch.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ReachEvidence {
    pub disposed: BTreeSet<Uuid>,
    /// The roots that keep each member's objects, with the place at which their reading began.
    pub member_roots: BTreeMap<Uuid, Dated<BTreeSet<CatalogRoot>>>,
    pub fork_pins: BTreeMap<Uuid, BTreeSet<CatalogRoot>>,
    /// The members of which no root object was found and that have not ended. Each may be a fork under way, whose files its
    /// parent's edge keeps until its first root object is stored.
    pub unborn: BTreeSet<Uuid>,
    /// The members that had ended when their roots were read, and that no longer keep the catalog they were born on.
    pub ended: BTreeSet<Uuid>,
    pub root_objects: BTreeMap<CatalogRoot, BTreeSet<ObjectKey>>,
    /// What each birth catalog names, its own pages included, with the replacements that erases recorded for it. A page or
    /// an original that was collected leaves a gap: only the page named what is behind it, and only the keyring of the
    /// original named its replacement.
    pub birth_historical_objects: BTreeMap<CatalogRoot, Walked<BTreeSet<ObjectKey>>>,
    pub incoming_birth: BTreeMap<Uuid, BirthReference>,
    /// Each member's births. A member without a whole list is missing evidence, never one without children.
    pub outgoing_births: BTreeMap<Uuid, Listing<Vec<BirthReference>>>,
    /// Those of each member's children that read a catalog which no record names, by the same listing. Each is asked about every
    /// object.
    pub births_without_catalog: BTreeMap<Uuid, BTreeSet<Uuid>>,
}

impl ReachEvidence {
    /// The place from which every projected root and birth holds; `None` while no member is projected.
    pub fn since(&self) -> Option<ReadSince> {
        let roots = self.member_roots.values().map(|roots| roots.since()).reduce(ReadSince::earliest);
        let births = self.outgoing_births.values().map(|births| births.since()).reduce(ReadSince::earliest);
        step::reading_bounds(roots, births).map(|(a, b)| a.earliest(b))
    }

    /// Records a live `ColdManifest` object and every cold data, metadata, and overlay object
    /// it references as reachable from `root`, so garbage collection never reclaims a referenced cold run.
    pub fn add_cold_manifest_for_root(
        &mut self,
        root: CatalogRoot,
        manifest_key: ObjectKey,
        referenced_objects: impl IntoIterator<Item = ObjectKey>,
    ) {
        let entry = self.root_objects.entry(root).or_default();
        entry.insert(manifest_key);
        entry.extend(referenced_objects);
    }

    /// Records an inherited cold manifest and every cold run object it references on a fork `birth` root.
    pub fn add_cold_manifest_for_birth(
        &mut self,
        birth: CatalogRoot,
        manifest_key: ObjectKey,
        referenced_objects: impl IntoIterator<Item = ObjectKey>,
    ) {
        let shared = self.birth_historical_objects.entry(birth).or_default().seen_mut();
        shared.insert(manifest_key);
        shared.extend(referenced_objects);
    }

    fn word(&self, member: Uuid) -> Word {
        if self.unborn.contains(&member) { Word::Rootless } else if self.ended.contains(&member) { Word::Ended } else { Word::Rooted }
    }

    fn roots_reach(&self, roots: &BTreeSet<CatalogRoot>, key: &ObjectKey) -> Result<bool, MissingEvidence> {
        for root in roots {
            let objs = self.root_objects.get(root).ok_or(MissingEvidence::RootObjects(*root))?;
            if objs.contains(key) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether the birth catalog names `key` or could name it. The walk asks one more member after a yes, and only a
    /// root of that member keeps the object, so a gap costs reads and never an answer.
    fn birth_may_share(&self, root: CatalogRoot, key: &ObjectKey) -> Result<bool, MissingEvidence> {
        let objs = self.birth_historical_objects.get(&root).ok_or(MissingEvidence::BirthHistoricalObjects(root))?;
        Ok(Walked::new(objs.seen().contains(key), objs.is_gapped().then_some(())).may_hold())
    }
}

/// Returns the first reader in the sharing lineage that reaches `key`, or `Ok(None)` if unreached.
///
/// Only a root keeps an object. A birth reference says whom to ask and keeps nothing by itself, not even the pages of its
/// catalog: a child reads those pages exactly while its birth root is one of its current roots.
///
/// Missing or unreadable root/birth evidence aborts with [`Err(MissingEvidence)`] rather than treating the
/// object as unreached (Pass D N8). So does evidence that was read in an order in which it can miss a reader
/// or left out one end of a birth ([`crate::reading_order::onward`]).
pub fn reach(
    evidence: &ReachEvidence,
    start: Uuid,
    key: &ObjectKey,
    readers: ReachReaders,
) -> Result<Option<Uuid>, MissingEvidence> {
    let _recheck_lineage = rtdb_buggify::buggify!("reclaim.reach.recheck_birth_lineage", 150_000);
    let mut ids = BTreeMap::new();
    let mut members = Vec::new();
    let first = member_id(&mut members, &mut ids, start);
    // The walk runs over integer ids, each an index into `members`.
    let (seen, reader) = reach_walk::walk(first, Seen { members, ids, readings: Readings::default() }, |seen, id, visited| {
        // An id the walk never interned cannot be judged: refuse rather than call the object unreached.
        let Some(&member) = reach_w50_step::member_index(id, seen.members.len()).and_then(|index| seen.members.get(index)) else {
            return Err(MissingEvidence::MemberRoots(start));
        };
        visit_member(evidence, seen, member, visited, key, readers)
    })?;
    if reader.is_some() {
        return Ok(reader);
    }
    match seen.readings.again() {
        Again::Settled => Ok(None),
        Again::Visit(due) | Again::List(due) | Again::Read(due) => Err(MissingEvidence::MemberRoots(step::missing_member(due.first().copied(), start))),
    }
}

fn visit_member(
    evidence: &ReachEvidence, mut seen: Seen, member: Uuid, visited: &[u64], key: &ObjectKey, readers: ReachReaders,
) -> Result<(Seen, Met<Uuid>), MissingEvidence> {
    // A member's birth edges are projected together with its roots, so a member with no projected roots is
    // missing evidence even when the readers exclude its own roots.
    let read_roots = evidence.member_roots.get(&member).ok_or(MissingEvidence::MemberRoots(member))?;
    let outgoing = evidence.outgoing_births.get(&member).ok_or(MissingEvidence::MemberRoots(member))?;
    let all_roots: &BTreeSet<CatalogRoot> = read_roots;
    let scope = readers.counted(member, evidence.disposed.contains(&member));
    let roots = selected_roots(scope, all_roots, evidence.fork_pins.get(&member));
    if roots.map_or(Ok(false), |set| evidence.roots_reach(set, key))? {
        return Ok((seen, Met::Reader(member)));
    }
    let (mut relatives, mut successors) = follow_births(evidence, &mut seen, member, visited, key, outgoing)?;
    for &child in evidence.births_without_catalog.get(&member).into_iter().flatten() {
        relatives.children.push(child);
        successors.push(member_id(&mut seen.members, &mut seen.ids, child));
    }
    seen.readings.record(member, Reading::of(evidence.word(member), read_roots, outgoing), relatives);
    Ok((seen, Met::Onward(successors)))
}

fn follow_births(
    evidence: &ReachEvidence, seen: &mut Seen, member: Uuid, visited: &[u64], key: &ObjectKey,
    outgoing: &[BirthReference],
) -> Result<(Relatives, Vec<u64>), MissingEvidence> {
    // A successor that was visited is named all the same, because the order holds between it and this member too.
    let mut relatives = Relatives::default();
    let mut successors = Vec::new();
    let incoming = evidence.incoming_birth.get(&member).map(|edge| (edge, Relative::Parent));
    let children = outgoing.iter().map(|edge| (edge, Relative::Child));
    for (edge, direction) in incoming.into_iter().chain(children) {
        let id = member_id(&mut seen.members, &mut seen.ids, edge.database);
        if follows(evidence, visited, id, edge.root, key)? {
            match direction {
                Relative::Parent => relatives.parent = Some(edge.database),
                Relative::Child => relatives.children.push(edge.database),
            }
            successors.push(id);
        }
    }
    Ok((relatives, successors))
}

fn follows(evidence: &ReachEvidence, visited: &[u64], id: u64, root: CatalogRoot, key: &ObjectKey) -> Result<bool, MissingEvidence> {
    let known = kernel_step::is_visited(visited, id);
    let sharing = (!known).then(|| evidence.birth_may_share(root, key));
    step::follow_edge(sharing)
}

/// What the visits of a walk know together.
struct Seen {
    /// The member that each id stands for.
    members: Vec<Uuid>,
    ids: BTreeMap<Uuid, u64>,
    readings: Readings,
}

/// The walk's integer id of `database`, interning it on first sight.
fn member_id(members: &mut Vec<Uuid>, ids: &mut BTreeMap<Uuid, u64>, database: Uuid) -> u64 {
    use std::collections::btree_map::Entry;
    let entry = ids.entry(database);
    let known = match &entry {
        Entry::Occupied(slot) => Some(*slot.get()),
        Entry::Vacant(_) => None,
    };
    let (id, added) = step::assignment(known, members.len(), database);
    if let Some(member) = added { members.push(member); }
    entry.or_insert(id);
    id
}

/// Whether the owner of the leaf's birth catalog answers for every still-stored object in `kept`. `answered` holds those
/// that a current root of the owner names or an open retirement record of it owes, so the owner removes each of them later.
pub fn kept_answered_by_owner(answered: &BTreeSet<ObjectKey>, kept: &[ObjectKey]) -> bool {
    kept.iter().all(|key| answered.contains(key))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        evidence::{Claims, Coverage, RootSet},
        fixtures::{dated, listed, member},
        removal::{KeepReason, RemovalDecision, decide_object_removal},
    };

    const PARENT: Uuid = Uuid::from_u128(1);
    const CHILD: Uuid = Uuid::from_u128(2);
    const BIRTH: CatalogRoot = (PARENT, 3, [4; 32]);
    const PARENT_ROOT: CatalogRoot = (PARENT, 5, [6; 32]);

    fn key(name: &str) -> ObjectKey {
        ObjectKey::new(name).unwrap()
    }

    #[test]
    fn only_a_visited_relative_can_skip_its_missing_birth_catalog() {
        let evidence = ReachEvidence::default();
        let object = key("shared");
        assert_eq!(follows(&evidence, &[7], 7, BIRTH, &object), Ok(true));
        assert_eq!(follows(&evidence, &[7], 8, BIRTH, &object), Err(MissingEvidence::BirthHistoricalObjects(BIRTH)));
    }

    #[test]
    fn reach_follows_sharing_birth_edges() {
        let mut evidence = ReachEvidence::default();
        member(&mut evidence, PARENT, BTreeSet::from([PARENT_ROOT]));
        member(&mut evidence, CHILD, BTreeSet::new());
        evidence.root_objects.insert(PARENT_ROOT, BTreeSet::from([key("shared"), key("private")]));
        evidence.birth_historical_objects.insert(BIRTH, Walked::Whole(BTreeSet::from([key("shared")])));
        evidence.incoming_birth.insert(CHILD, BirthReference { database: PARENT, root: BIRTH });
        evidence.outgoing_births.insert(PARENT, listed(vec![BirthReference { database: CHILD, root: BIRTH }]));

        assert_eq!(reach(&evidence, CHILD, &key("shared"), ReachReaders::OtherThan(CHILD)), Ok(Some(PARENT)));
        assert_eq!(reach(&evidence, CHILD, &key("private"), ReachReaders::OtherThan(CHILD)), Ok(None));
    }

    /// The parent's current root no longer names the pages of the birth catalog. A child without a root of its own still
    /// counts the birth root, and one with its own root does not read those pages again.
    #[test]
    fn a_birth_page_goes_once_the_child_has_a_root_of_its_own() {
        const CHILD_ROOT: CatalogRoot = (CHILD, 7, [8; 32]);
        let page = key("birth-page");
        let mut evidence = ReachEvidence::default();
        member(&mut evidence, CHILD, BTreeSet::from([BIRTH]));
        member(&mut evidence, PARENT, BTreeSet::from([PARENT_ROOT]));
        evidence.root_objects.insert(PARENT_ROOT, BTreeSet::new());
        evidence.root_objects.insert(BIRTH, BTreeSet::from([page.clone()]));
        evidence.root_objects.insert(CHILD_ROOT, BTreeSet::from([key("shared")]));
        evidence.birth_historical_objects.insert(BIRTH, Walked::Whole(BTreeSet::from([page.clone(), key("shared")])));
        evidence.incoming_birth.insert(CHILD, BirthReference { database: PARENT, root: BIRTH });
        evidence.outgoing_births.insert(PARENT, listed(vec![BirthReference { database: CHILD, root: BIRTH }]));
        assert_eq!(reach(&evidence, PARENT, &page, ReachReaders::Any), Ok(Some(CHILD)));

        member(&mut evidence, CHILD, BTreeSet::from([CHILD_ROOT]));
        assert_eq!(reach(&evidence, PARENT, &page, ReachReaders::Any), Ok(None));
        // With the page gone the catalog cannot say what it names, and the child's own root still keeps the shared file.
        evidence.birth_historical_objects.insert(BIRTH, Walked::Gapped(BTreeSet::new(), ()));
        assert_eq!(reach(&evidence, PARENT, &key("shared"), ReachReaders::Any), Ok(Some(CHILD)));
        assert_eq!(reach(&evidence, PARENT, &key("private"), ReachReaders::Any), Ok(None));
    }

    #[test]
    fn a_leaf_is_released_only_when_its_owner_answers_for_every_kept_object() {
        let answered = BTreeSet::from([key("rooted"), key("recorded")]);
        assert!(kept_answered_by_owner(&answered, &[key("rooted"), key("recorded"), key("rooted")]));
        assert!(!kept_answered_by_owner(&answered, &[key("rooted"), key("unowed")]));
        assert!(kept_answered_by_owner(&BTreeSet::new(), &[]));
    }

    #[test]
    fn missing_evidence_aborts_reach_with_error() {
        let empty = ReachEvidence::default();
        assert_eq!(reach(&empty, CHILD, &key("x"), ReachReaders::Any), Err(MissingEvidence::MemberRoots(CHILD)));

        let mut missing_root_objects = ReachEvidence::default();
        member(&mut missing_root_objects, PARENT, BTreeSet::from([PARENT_ROOT]));
        assert_eq!(
            reach(&missing_root_objects, PARENT, &key("x"), ReachReaders::Any),
            Err(MissingEvidence::RootObjects(PARENT_ROOT)),
        );

        let mut missing_birth = ReachEvidence::default();
        member(&mut missing_birth, CHILD, BTreeSet::new());
        missing_birth.incoming_birth.insert(CHILD, BirthReference { database: PARENT, root: BIRTH });
        assert_eq!(
            reach(&missing_birth, CHILD, &key("x"), ReachReaders::Any),
            Err(MissingEvidence::BirthHistoricalObjects(BIRTH)),
        );

        // An excluded member's own roots do not count, but its unprojected birth edges are still missing evidence.
        assert_eq!(
            reach(&ReachEvidence::default(), CHILD, &key("x"), ReachReaders::OtherThan(CHILD)),
            Err(MissingEvidence::MemberRoots(CHILD)),
        );
    }

    #[test]
    fn a_member_whose_births_were_not_listed_is_missing_evidence_and_not_childless() {
        let mut evidence = ReachEvidence::default();
        evidence.member_roots.insert(CHILD, dated(BTreeSet::new()));
        assert_eq!(reach(&evidence, CHILD, &key("x"), ReachReaders::Any), Err(MissingEvidence::MemberRoots(CHILD)));
        evidence.outgoing_births.insert(CHILD, listed(Vec::new()));
        assert_eq!(reach(&evidence, CHILD, &key("x"), ReachReaders::Any), Ok(None));
        // Births read before the roots are no evidence either.
        evidence.member_roots.insert(CHILD, dated(BTreeSet::new()));
        assert_eq!(reach(&evidence, CHILD, &key("x"), ReachReaders::Any), Err(MissingEvidence::MemberRoots(CHILD)));
    }

    /// An erase starts a walk at every member of its scope, so it can read a fork under way first. The walk finds a reader of
    /// one file in the parent, whose edge has closed by then, and the next file is judged over what that walk read.
    #[test]
    fn a_fork_under_way_is_read_again_after_everyone_who_could_have_let_its_files_go() {
        const OWNER: Uuid = Uuid::from_u128(5);
        const OWNER_ROOT: CatalogRoot = (OWNER, 2, [2; 32]);
        const PARENT_BIRTH: CatalogRoot = (OWNER, 1, [1; 32]);
        let (first, second) = (key("first"), key("second"));
        let births = |child, root| listed(vec![BirthReference { database: child, root }]);
        let mut evidence = ReachEvidence::default();
        member(&mut evidence, CHILD, BTreeSet::new());
        evidence.unborn.insert(CHILD);
        evidence.incoming_birth.insert(CHILD, BirthReference { database: PARENT, root: BIRTH });
        member(&mut evidence, PARENT, BTreeSet::from([PARENT_ROOT]));
        evidence.outgoing_births.insert(PARENT, births(CHILD, BIRTH));
        evidence.incoming_birth.insert(PARENT, BirthReference { database: OWNER, root: PARENT_BIRTH });
        evidence.root_objects.insert(PARENT_ROOT, BTreeSet::from([first.clone()]));
        for birth in [BIRTH, PARENT_BIRTH] {
            evidence.birth_historical_objects.insert(birth, Walked::Whole(BTreeSet::from([first.clone(), second.clone()])));
        }
        assert_eq!(reach(&evidence, CHILD, &first, ReachReaders::Any), Ok(Some(PARENT)));

        member(&mut evidence, OWNER, BTreeSet::from([OWNER_ROOT]));
        evidence.outgoing_births.insert(OWNER, births(PARENT, PARENT_BIRTH));
        evidence.root_objects.insert(OWNER_ROOT, BTreeSet::new());
        assert_eq!(reach(&evidence, OWNER, &second, ReachReaders::Any), Err(MissingEvidence::MemberRoots(CHILD)));

        let mut borne = evidence.clone();
        member(&mut borne, CHILD, BTreeSet::from([BIRTH]));
        borne.unborn.remove(&CHILD);
        borne.root_objects.insert(BIRTH, BTreeSet::from([second.clone()]));
        assert_eq!(reach(&borne, OWNER, &second, ReachReaders::Any), Ok(Some(CHILD)));

        // Read last and still without a root, it is never born with what the others have let go.
        member(&mut evidence, CHILD, BTreeSet::new());
        assert_eq!(reach(&evidence, OWNER, &second, ReachReaders::Any), Ok(None));
    }

    /// The register and the reference of a fork were lost, and the list of children still names it. It is asked about every object, so a
    /// deletion waits until its roots are read.
    #[test]
    fn a_child_without_a_known_catalog_is_asked_before_anything_goes() {
        let shared = key("shared");
        let mut evidence = ReachEvidence::default();
        member(&mut evidence, PARENT, BTreeSet::from([PARENT_ROOT]));
        evidence.root_objects.insert(PARENT_ROOT, BTreeSet::new());
        evidence.births_without_catalog.insert(PARENT, BTreeSet::from([CHILD]));
        assert_eq!(reach(&evidence, PARENT, &shared, ReachReaders::Any), Err(MissingEvidence::MemberRoots(CHILD)));
        member(&mut evidence, CHILD, BTreeSet::from([BIRTH]));
        evidence.root_objects.insert(BIRTH, BTreeSet::from([shared.clone()]));
        assert_eq!(reach(&evidence, PARENT, &shared, ReachReaders::Any), Ok(Some(CHILD)));
    }

    /// A lost database that never flushed and its successor borrow from the same owner. The owner's births were listed before
    /// the successor was referenced, and the lost database was read after the successor had a root and it had ended.
    #[test]
    fn a_list_is_read_again_after_a_member_that_it_names_was_found_ended() {
        const LOST: Uuid = Uuid::from_u128(6);
        const SUCCESSOR: Uuid = Uuid::from_u128(7);
        const SUCCESSOR_ROOT: CatalogRoot = (SUCCESSOR, 4, [7; 32]);
        let shared = key("shared");
        let birth = |database| BirthReference { database, root: BIRTH };
        let mut evidence = ReachEvidence::default();
        member(&mut evidence, PARENT, BTreeSet::from([PARENT_ROOT]));
        evidence.outgoing_births.insert(PARENT, listed(vec![birth(LOST)]));
        evidence.root_objects.insert(PARENT_ROOT, BTreeSet::new());
        evidence.birth_historical_objects.insert(BIRTH, Walked::Whole(BTreeSet::from([shared.clone()])));
        member(&mut evidence, LOST, BTreeSet::new());
        evidence.ended.insert(LOST);
        assert_eq!(reach(&evidence, PARENT, &shared, ReachReaders::Any), Err(MissingEvidence::MemberRoots(PARENT)));

        // Without another birth the new list settles it, although it can still name the one that ended.
        let mut alone = evidence.clone();
        member(&mut alone, PARENT, BTreeSet::from([PARENT_ROOT]));
        alone.outgoing_births.insert(PARENT, listed(vec![birth(LOST)]));
        assert_eq!(reach(&alone, PARENT, &shared, ReachReaders::Any), Ok(None));

        member(&mut evidence, PARENT, BTreeSet::from([PARENT_ROOT]));
        evidence.outgoing_births.insert(PARENT, listed(vec![birth(LOST), birth(SUCCESSOR)]));
        assert_eq!(reach(&evidence, PARENT, &shared, ReachReaders::Any), Err(MissingEvidence::MemberRoots(SUCCESSOR)));
        member(&mut evidence, SUCCESSOR, BTreeSet::from([SUCCESSOR_ROOT]));
        evidence.root_objects.insert(SUCCESSOR_ROOT, BTreeSet::from([shared.clone()]));
        assert_eq!(reach(&evidence, PARENT, &shared, ReachReaders::Any), Ok(Some(SUCCESSOR)));
    }

    #[test]
    fn a_deletion_holds_only_from_the_earliest_of_its_readings() {
        let probe = rtdb_blob::Observed::now;
        let judge = |evidence: &ReachEvidence, roots: &rtdb_blob::Dated<RootSet>, claims: &Listing<Claims>| {
            decide_object_removal(CHILD, &key("x"), Coverage::Known, None, roots, evidence, claims, false, ReachReaders::Any)
        };
        let decide = |evidence: &ReachEvidence, roots: &rtdb_blob::Dated<RootSet>, claims: &Listing<Claims>| {
            match judge(evidence, roots, claims) {
                Ok(RemovalDecision::Delete(unneeded)) => unneeded,
                other => panic!("nothing holds the object: {other:?}"),
            }
        };
        let project = || {
            let mut evidence = ReachEvidence::default();
            member(&mut evidence, CHILD, BTreeSet::new());
            evidence
        };
        let (old_evidence, old_claims, old_roots) =
            (project(), listed(Claims::default()), dated(RootSet::default()));
        let seen = probe();
        let (evidence, claims, roots) = (project(), listed(Claims::default()), dated(RootSet::default()));
        assert!(decide(&evidence, &roots, &claims).follows(seen));
        assert!(!decide(&old_evidence, &roots, &claims).follows(seen));
        assert!(!decide(&evidence, &old_roots, &old_claims).follows(seen));
        // A claim that a root took over in between could be missing from both.
        assert_eq!(judge(&evidence, &old_roots, &claims), Ok(RemovalDecision::Keep(KeepReason::LiveClaim)));
        assert!(!decide(&evidence, &roots, &old_claims).follows(seen));
    }

    const SIBLING: Uuid = Uuid::from_u128(8);
    const SIBLING_BIRTH: CatalogRoot = (PARENT, 9, [10; 32]);
    const SIBLING_ROOT: CatalogRoot = (SIBLING, 11, [12; 32]);

    fn shared_lineage() -> ReachEvidence {
        let mut evidence = ReachEvidence::default();
        evidence.disposed.insert(CHILD);
        member(&mut evidence, PARENT, BTreeSet::from([PARENT_ROOT]));
        member(&mut evidence, CHILD, BTreeSet::new());
        member(&mut evidence, SIBLING, BTreeSet::from([SIBLING_ROOT]));
        evidence.root_objects.insert(PARENT_ROOT, BTreeSet::from([key("parent-private")]));
        evidence.root_objects.insert(SIBLING_ROOT, BTreeSet::from([key("shared")]));
        for birth in [BIRTH, SIBLING_BIRTH] {
            evidence.birth_historical_objects.insert(birth, Walked::Whole(BTreeSet::from([key("shared")])));
        }
        evidence.incoming_birth.insert(CHILD, BirthReference { database: PARENT, root: BIRTH });
        evidence.incoming_birth.insert(SIBLING, BirthReference { database: PARENT, root: SIBLING_BIRTH });
        evidence.outgoing_births.insert(PARENT, listed(vec![
            BirthReference { database: CHILD, root: BIRTH },
            BirthReference { database: SIBLING, root: SIBLING_BIRTH },
        ]));
        evidence
    }

    fn removal(evidence: &ReachEvidence, database: Uuid, readers: ReachReaders)
        -> Result<RemovalDecision, MissingEvidence> {
        let claims = listed(Claims::default());
        decide_object_removal(database, &key("shared"), Coverage::Known, None, &dated(RootSet::default()), evidence,
            &claims, false, readers)
    }

    #[test]
    fn a_disposed_leaf_keeps_an_object_its_sibling_reads_through_the_parent() {
        let evidence = shared_lineage();
        assert_eq!(reach(&evidence, CHILD, &key("shared"), ReachReaders::OtherThan(CHILD)), Ok(Some(SIBLING)));
        assert_eq!(removal(&evidence, CHILD, ReachReaders::OtherThan(CHILD)),
            Ok(RemovalDecision::Keep(KeepReason::ReachableBy(SIBLING))));
        assert_eq!(reach(&evidence, CHILD, &key("shared"), ReachReaders::Live), Ok(Some(SIBLING)));
    }

    /// A parent's cold offload stored the descriptor that its erase had replaced, so its root names the replacement and
    /// not the original. The original was collected, and with it the only link from the birth to the replacement.
    #[test]
    fn a_root_that_names_a_replacement_directly_keeps_it_after_its_original_went() {
        let replacement = key("replacement");
        let mut evidence = ReachEvidence::default();
        member(&mut evidence, PARENT, BTreeSet::from([PARENT_ROOT]));
        member(&mut evidence, CHILD, BTreeSet::new());
        evidence.root_objects.insert(PARENT_ROOT, BTreeSet::from([replacement.clone()]));
        evidence.birth_historical_objects.insert(BIRTH, Walked::Gapped(BTreeSet::from([key("original")]), ()));
        evidence.incoming_birth.insert(CHILD, BirthReference { database: PARENT, root: BIRTH });
        evidence.outgoing_births.insert(PARENT, listed(vec![BirthReference { database: CHILD, root: BIRTH }]));
        for readers in [ReachReaders::Any, ReachReaders::OtherThan(CHILD), ReachReaders::Live] {
            assert_eq!(reach(&evidence, CHILD, &replacement, readers), Ok(Some(PARENT)));
        }
        // The gap makes the walk ask the parent. It keeps nothing that no root names.
        assert_eq!(reach(&evidence, CHILD, &key("unnamed"), ReachReaders::Any), Ok(None));
    }

    #[test]
    fn overlapping_leaves_answer_from_one_sharing_closure() {
        let evidence = shared_lineage();
        for readers in [ReachReaders::Any, ReachReaders::Live] {
            assert_eq!(reach(&evidence, CHILD, &key("shared"), readers), Ok(Some(SIBLING)));
            assert_eq!(reach(&evidence, SIBLING, &key("shared"), readers), Ok(Some(SIBLING)));
            assert_eq!(reach(&evidence, PARENT, &key("shared"), readers), Ok(Some(SIBLING)));
        }
    }

    #[test]
    fn the_last_leaf_of_a_sharing_component_collects_the_shared_object() {
        let mut evidence = shared_lineage();
        assert_eq!(reach(&evidence, SIBLING, &key("shared"), ReachReaders::OtherThan(SIBLING)), Ok(None));
        assert!(matches!(removal(&evidence, SIBLING, ReachReaders::OtherThan(SIBLING)), Ok(RemovalDecision::Delete(_))));

        evidence.fork_pins.insert(SIBLING, BTreeSet::from([SIBLING_ROOT]));
        assert_eq!(removal(&evidence, SIBLING, ReachReaders::OtherThan(SIBLING)),
            Ok(RemovalDecision::Keep(KeepReason::ReachableBy(SIBLING))));

        evidence.fork_pins.clear();
        evidence.disposed.insert(SIBLING);
        assert_eq!(reach(&evidence, CHILD, &key("shared"), ReachReaders::Live), Ok(None));
        assert!(matches!(removal(&evidence, CHILD, ReachReaders::Live), Ok(RemovalDecision::Delete(_))));
    }

    #[test]
    fn a_partially_projected_sharing_closure_aborts_instead_of_authorizing_deletion() {
        let mut unprojected_sibling = shared_lineage();
        unprojected_sibling.member_roots.remove(&SIBLING);
        assert_eq!(removal(&unprojected_sibling, CHILD, ReachReaders::OtherThan(CHILD)),
            Err(MissingEvidence::MemberRoots(SIBLING)));

        let mut unprojected_sibling_root = shared_lineage();
        unprojected_sibling_root.root_objects.remove(&SIBLING_ROOT);
        assert_eq!(removal(&unprojected_sibling_root, CHILD, ReachReaders::OtherThan(CHILD)),
            Err(MissingEvidence::RootObjects(SIBLING_ROOT)));

        let mut unprojected_sibling_share = shared_lineage();
        unprojected_sibling_share.birth_historical_objects.remove(&SIBLING_BIRTH);
        assert_eq!(removal(&unprojected_sibling_share, CHILD, ReachReaders::OtherThan(CHILD)),
            Err(MissingEvidence::BirthHistoricalObjects(SIBLING_BIRTH)));
    }

    #[test]
    fn excluding_a_disposed_parent_still_protects_its_open_fork_pin() {
        let mut evidence = ReachEvidence::default();
        evidence.disposed.insert(PARENT);
        member(&mut evidence, PARENT, BTreeSet::from([BIRTH, PARENT_ROOT]));
        evidence.fork_pins.insert(PARENT, BTreeSet::from([BIRTH]));
        evidence.root_objects.insert(BIRTH, BTreeSet::from([key("pinned-page"), key("pinned-data")]));

        assert_eq!(reach(&evidence, PARENT, &key("pinned-page"), ReachReaders::OtherThan(PARENT)), Ok(Some(PARENT)));
        assert_eq!(reach(&evidence, PARENT, &key("pinned-data"), ReachReaders::OtherThan(PARENT)), Ok(Some(PARENT)));
        assert_eq!(reach(&evidence, PARENT, &key("private"), ReachReaders::OtherThan(PARENT)), Ok(None));
        assert_eq!(reach(&evidence, PARENT, &key("pinned-page"), ReachReaders::Live), Ok(None));
    }
}
