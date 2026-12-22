//! Pure synchronous reachability over projected roots, catalogs, birth references (Pass D §2, §3.2, I05-57).
//!
//! No `async`, no IO, and no `why`/`Explanation`/`PathStep`.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_blob::{Dated, Listing, ReadSince, Walked, key::ObjectKey};
use uuid::Uuid;

use crate::{
    evidence::{BirthReference, CatalogRoot},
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
    /// The roots that keep each member's objects, with the place at which their reading began.
    pub member_roots: BTreeMap<Uuid, Dated<BTreeSet<CatalogRoot>>>,
    pub fork_pins: BTreeMap<Uuid, BTreeSet<CatalogRoot>>,
    pub root_objects: BTreeMap<CatalogRoot, BTreeSet<ObjectKey>>,
    pub birth_index_pages: BTreeMap<CatalogRoot, BTreeSet<ObjectKey>>,
    /// What each birth catalog names, with the replacements that erases recorded for it. An original that was collected
    /// leaves a gap, because only its keyring named its replacement.
    pub birth_historical_objects: BTreeMap<CatalogRoot, Walked<BTreeSet<ObjectKey>>>,
    pub incoming_birth: BTreeMap<Uuid, BirthReference>,
    /// Each member's births. A member without a whole list is missing evidence, never one without children.
    pub outgoing_births: BTreeMap<Uuid, Listing<Vec<BirthReference>>>,
}

impl ReachEvidence {
    /// The place from which every projected root and birth holds; `None` while no member is projected.
    pub fn since(&self) -> Option<ReadSince> {
        self.member_roots.values().map(|roots| roots.since())
            .chain(self.outgoing_births.values().map(|births| births.since()))
            .reduce(ReadSince::earliest)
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
        self.birth_index_pages.entry(birth).or_default().insert(manifest_key.clone());
        let shared = self.birth_historical_objects.entry(birth).or_default().seen_mut();
        shared.insert(manifest_key);
        shared.extend(referenced_objects);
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

    fn birth_protects_page(&self, root: CatalogRoot, key: &ObjectKey) -> Result<bool, MissingEvidence> {
        let pages = self.birth_index_pages.get(&root).ok_or(MissingEvidence::BirthIndexPages(root))?;
        Ok(pages.contains(key))
    }

    /// Whether the birth catalog names `key`. A gap answers no, so nothing is certified as covered by it.
    fn birth_shares(&self, root: CatalogRoot, key: &ObjectKey) -> Result<bool, MissingEvidence> {
        let objs = self.birth_historical_objects.get(&root).ok_or(MissingEvidence::BirthHistoricalObjects(root))?;
        Ok(objs.seen().contains(key))
    }

    /// Whether the birth catalog names `key` or could name it. The walk asks one more member after a yes, and only a
    /// root or a page of that member keeps the object, so a gap costs reads and never an answer.
    fn birth_may_share(&self, root: CatalogRoot, key: &ObjectKey) -> Result<bool, MissingEvidence> {
        let objs = self.birth_historical_objects.get(&root).ok_or(MissingEvidence::BirthHistoricalObjects(root))?;
        Ok(objs.is_gapped() || objs.seen().contains(key))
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
    let _recheck_lineage = rtdb_effects::buggify!("reclaim.reach.recheck_birth_lineage", 150_000);

    while let Some(id) = kernel_step::reach_step(&mut frontier, &mut visited, &successors) {
        successors.clear();
        // An id the walk never interned cannot be judged: refuse rather than call the object unreached.
        let Some(&member) = usize::try_from(id).ok().and_then(|index| members.get(index)) else {
            return Err(MissingEvidence::MemberRoots(start));
        };
        // A member's birth edges are projected together with its roots, so a member with no projected roots is
        // missing evidence even when the readers exclude its own roots.
        let read_roots = evidence.member_roots.get(&member).ok_or(MissingEvidence::MemberRoots(member))?;
        let outgoing = evidence.outgoing_births.get(&member).ok_or(MissingEvidence::MemberRoots(member))?;
        // A birth is recorded before the root that it was taken from may go. Births read first could miss both.
        if !outgoing.since().follows(read_roots.answered()) { return Err(MissingEvidence::MemberRoots(member)); }
        let all_roots: &BTreeSet<CatalogRoot> = read_roots;
        let roots = match readers {
            ReachReaders::OtherThan(excluded) if member == excluded => evidence.fork_pins.get(&member),
            ReachReaders::Live if evidence.disposed.contains(&member) => None,
            _ => Some(all_roots),
        };
        if let Some(roots) = roots && evidence.roots_reach(roots, key)? {
            return Ok(Some(member));
        }
        if let Some(incoming) = evidence.incoming_birth.get(&member) {
            if protect_pages && evidence.birth_protects_page(incoming.root, key)? {
                return Ok(Some(member));
            }
            let parent = member_id(&mut members, &mut ids, incoming.database);
            if !kernel_step::is_visited(&visited, parent) && evidence.birth_may_share(incoming.root, key)? {
                successors.push(parent);
            }
        }
        for child in outgoing.iter() {
            if protect_pages && evidence.birth_protects_page(child.root, key)? {
                return Ok(Some(child.database));
            }
            let id = member_id(&mut members, &mut ids, child.database);
            if !kernel_step::is_visited(&visited, id) && evidence.birth_may_share(child.root, key)? {
                successors.push(id);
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
    pub certified_disposal: bool,
    pub has_lineage_holds: bool,
    pub has_pending_registry: bool,
    pub has_incoming_birth: bool,
    pub kept_covered_by_birth: bool,
}

impl BirthReleaseCheck {
    pub fn may_check_kept(self) -> bool {
        self.certified_disposal
            && !self.has_lineage_holds
            && !self.has_pending_registry
            && self.has_incoming_birth
    }

    pub fn ready(self) -> bool {
        self.may_check_kept() && self.kept_covered_by_birth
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
    fn reach_follows_sharing_birth_edges_and_protects_birth_pages() {
        let mut evidence = ReachEvidence::default();
        member(&mut evidence, PARENT, BTreeSet::from([PARENT_ROOT]));
        member(&mut evidence, CHILD, BTreeSet::new());
        evidence.root_objects.insert(PARENT_ROOT, BTreeSet::from([key("shared"), key("private")]));
        evidence.birth_index_pages.insert(BIRTH, BTreeSet::from([key("birth-page")]));
        evidence.birth_historical_objects.insert(BIRTH, Walked::Whole(BTreeSet::from([key("shared")])));
        evidence.incoming_birth.insert(CHILD, BirthReference { database: PARENT, root: BIRTH });
        evidence.outgoing_births.insert(PARENT, listed(vec![BirthReference { database: CHILD, root: BIRTH }]));

        assert_eq!(reach(&evidence, CHILD, &key("shared"), ReachReaders::OtherThan(CHILD)), Ok(Some(PARENT)));
        assert_eq!(reach(&evidence, CHILD, &key("private"), ReachReaders::OtherThan(CHILD)), Ok(None));
        assert_eq!(reach(&evidence, CHILD, &key("birth-page"), ReachReaders::OtherThan(CHILD)), Ok(Some(CHILD)));
        assert_eq!(reach(&evidence, CHILD, &key("birth-page"), ReachReaders::Live), Ok(None));
        assert_eq!(kept_covered_by_birth(&evidence, BIRTH, &[key("birth-page"), key("shared")]), Ok(true));
        assert_eq!(kept_covered_by_birth(&evidence, BIRTH, &[key("private")]), Ok(false));
        let other_cut = (PARENT, BIRTH.1 + 1, BIRTH.2);
        let batch = [key("shared"), key("birth-page"), key("shared")];
        assert_eq!(kept_covered_by_birth(&evidence, BIRTH, &batch), Ok(true));
        assert_eq!(kept_covered_by_birth(&evidence, other_cut, &batch),
            Err(MissingEvidence::BirthIndexPages(other_cut)));
        evidence.birth_index_pages.insert(other_cut, BTreeSet::from([key("birth-page")]));
        assert_eq!(kept_covered_by_birth(&evidence, other_cut, &batch),
            Err(MissingEvidence::BirthHistoricalObjects(other_cut)));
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

        let mut missing_birth_pages = ReachEvidence::default();
        member(&mut missing_birth_pages, CHILD, BTreeSet::new());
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
            evidence.birth_index_pages.insert(birth, BTreeSet::new());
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
        evidence.birth_index_pages.insert(BIRTH, BTreeSet::new());
        evidence.birth_historical_objects.insert(BIRTH, Walked::Gapped(BTreeSet::from([key("original")]), ()));
        evidence.incoming_birth.insert(CHILD, BirthReference { database: PARENT, root: BIRTH });
        evidence.outgoing_births.insert(PARENT, listed(vec![BirthReference { database: CHILD, root: BIRTH }]));
        for readers in [ReachReaders::Any, ReachReaders::OtherThan(CHILD), ReachReaders::Live] {
            assert_eq!(reach(&evidence, CHILD, &replacement, readers), Ok(Some(PARENT)));
        }
        // The gap makes the walk ask the parent. It keeps nothing that no root names.
        assert_eq!(reach(&evidence, CHILD, &key("unnamed"), ReachReaders::Any), Ok(None));
        // Nor does it certify that the birth covers what it could not list.
        assert_eq!(kept_covered_by_birth(&evidence, BIRTH, &[replacement]), Ok(false));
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

        let mut unprojected_sibling_birth = shared_lineage();
        unprojected_sibling_birth.birth_index_pages.remove(&SIBLING_BIRTH);
        assert_eq!(removal(&unprojected_sibling_birth, CHILD, ReachReaders::OtherThan(CHILD)),
            Err(MissingEvidence::BirthIndexPages(SIBLING_BIRTH)));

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
