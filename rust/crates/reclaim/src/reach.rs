//! Pure synchronous reachability over projected roots, catalogs, and birth references (Pass D §2, §3.2, I05-57).
//!
//! No `async`, no IO, and no `why`/`Explanation`/`PathStep`.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_blob::key::ObjectKey;
use uuid::Uuid;

use crate::evidence::{BirthReference, CatalogRoot};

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
}

impl ReachEvidence {
    fn member_reaches(&self, member: Uuid, key: &ObjectKey) -> bool {
        self.member_roots.get(&member).is_some_and(|roots| {
            roots.iter().any(|root| self.root_objects.get(root).is_some_and(|objs| objs.contains(key)))
        })
    }

    fn birth_protects_page(&self, root: CatalogRoot, key: &ObjectKey) -> bool {
        self.birth_index_pages.get(&root).is_some_and(|pages| pages.contains(key))
    }

    fn birth_shares(&self, root: CatalogRoot, key: &ObjectKey) -> bool {
        self.birth_historical_objects.get(&root).is_some_and(|objs| objs.contains(key))
    }
}

/// Returns the first reader in the sharing lineage that reaches or protects `key`, or `None` if unreached.
pub fn reach(evidence: &ReachEvidence, start: Uuid, key: &ObjectKey, readers: ReachReaders) -> Option<Uuid> {
    let protect_pages = matches!(readers, ReachReaders::Any | ReachReaders::OtherThan(_));
    let mut pending = vec![start];
    let mut seen = BTreeSet::new();

    while let Some(member) = pending.pop() {
        if !seen.insert(member) {
            continue;
        }
        let included = match readers {
            ReachReaders::Any => true,
            ReachReaders::OtherThan(excluded) => member != excluded,
            ReachReaders::Live => !evidence.disposed.contains(&member),
        };
        if included && evidence.member_reaches(member, key) {
            return Some(member);
        }
        if let Some(incoming) = evidence.incoming_birth.get(&member) {
            if protect_pages && evidence.birth_protects_page(incoming.root, key) {
                return Some(member);
            }
            if !seen.contains(&incoming.database) && evidence.birth_shares(incoming.root, key) {
                pending.push(incoming.database);
            }
        }
        if let Some(outgoing) = evidence.outgoing_births.get(&member) {
            for child in outgoing {
                if protect_pages && evidence.birth_protects_page(child.root, key) {
                    return Some(child.database);
                }
                if !seen.contains(&child.database) && evidence.birth_shares(child.root, key) {
                    pending.push(child.database);
                }
            }
        }
    }
    None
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
pub fn kept_covered_by_birth(evidence: &ReachEvidence, birth: CatalogRoot, kept: &[ObjectKey]) -> bool {
    kept.iter()
        .all(|key| evidence.birth_protects_page(birth, key) || evidence.birth_shares(birth, key))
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
        evidence.root_objects.insert(PARENT_ROOT, BTreeSet::from([key("shared"), key("private")]));
        evidence.birth_index_pages.insert(BIRTH, BTreeSet::from([key("birth-page")]));
        evidence.birth_historical_objects.insert(BIRTH, BTreeSet::from([key("shared")]));
        evidence.incoming_birth.insert(CHILD, BirthReference { database: PARENT, root: BIRTH });
        evidence.outgoing_births.insert(PARENT, vec![BirthReference { database: CHILD, root: BIRTH }]);

        assert_eq!(reach(&evidence, CHILD, &key("shared"), ReachReaders::OtherThan(CHILD)), Some(PARENT));
        assert_eq!(reach(&evidence, CHILD, &key("private"), ReachReaders::OtherThan(CHILD)), None);
        assert_eq!(reach(&evidence, CHILD, &key("birth-page"), ReachReaders::OtherThan(CHILD)), Some(CHILD));
        assert_eq!(reach(&evidence, CHILD, &key("birth-page"), ReachReaders::Live), None);
        assert!(kept_covered_by_birth(&evidence, BIRTH, &[key("birth-page"), key("shared")]));
        assert!(!kept_covered_by_birth(&evidence, BIRTH, &[key("private")]));
    }
}
