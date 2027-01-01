//! Cold-manifest lineage reachability accounting (Band 2 pure decision kernel: no I/O, no `async`). A cold
//! manifest's erase settlement is decided once, by
//! `rtdb_catalog::ColdEraseSettlement::settle`.

#[path = "cold_erasure_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cold_erasure_step;
use cold_erasure_step as step;

use std::collections::{BTreeMap, BTreeSet};

use rtdb_blob::{Dated, Listing, Walked};
use rtdb_unit_contract::key::ObjectKey;
use uuid::Uuid;

use crate::{
    evidence::{CatalogRoot, Claims, Coverage, RootSet},
    reach::{MissingEvidence, ReachEvidence, ReachReaders, reach},
    removal::{RemovalDecision, decide_object_removal},
};

/// Missing evidence error for cold-manifest reachability and garbage-collection decisions.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MissingColdEvidence {
    /// A catalog or birth root named a cold manifest whose referenced cold objects were not projected.
    ColdManifestObjects(ObjectKey),
    /// Standard lineage reachability evidence was missing.
    Base(MissingEvidence),
}

/// Projected lineage reachability inventory for immutable cold manifests and the cold data,
/// metadata, and `PageView` patch objects they reference across roots and forks.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ColdManifestInventory {
    /// Cold manifests referenced by each current or retained catalog root.
    pub root_manifests: BTreeMap<CatalogRoot, BTreeSet<ObjectKey>>,
    /// Cold manifests inherited through each fork birth catalog root.
    pub birth_manifests: BTreeMap<CatalogRoot, BTreeSet<ObjectKey>>,
    /// All cold data, metadata, and overlay patch keys referenced by each loaded cold manifest.
    pub manifest_objects: BTreeMap<ObjectKey, BTreeSet<ObjectKey>>,
}

impl ColdManifestInventory {
    /// Registers a live cold manifest and every cold object it references under `root`.
    pub fn register_root_manifest(
        &mut self,
        root: CatalogRoot,
        manifest_key: ObjectKey,
        referenced_objects: BTreeSet<ObjectKey>,
    ) {
        self.root_manifests.entry(root).or_default().insert(manifest_key.clone());
        self.register_objects(manifest_key, referenced_objects);
    }

    /// Registers an inherited cold manifest and every cold object it references under a fork `birth` root.
    pub fn register_birth_manifest(
        &mut self,
        birth: CatalogRoot,
        manifest_key: ObjectKey,
        referenced_objects: BTreeSet<ObjectKey>,
    ) {
        self.birth_manifests.entry(birth).or_default().insert(manifest_key.clone());
        self.register_objects(manifest_key, referenced_objects);
    }

    /// Projects all cold manifest objects and their referenced cold runs into `evidence`.
    ///
    /// Fails closed with [`MissingColdEvidence::ColdManifestObjects`] whenever a root or birth
    /// references a manifest whose object list is absent, so GC never deletes an uninspected cold run.
    pub fn project_into(&self, evidence: &mut ReachEvidence) -> Result<(), MissingColdEvidence> {
        self.project_source(|source, root, key, objects| match source {
            step::Source::Roots => evidence.add_cold_manifest_for_root(root, key.clone(), objects.iter().cloned()),
            step::Source::Births => evidence.add_cold_manifest_for_birth(root, key.clone(), objects.iter().cloned()),
        })
    }

    fn register_objects(&mut self, manifest_key: ObjectKey, mut added: BTreeSet<ObjectKey>) {
        // An empty list still records that the manifest was loaded.
        let held = self.manifest_objects.entry(manifest_key).or_default();
        match step::union_plan(held.len(), added.len()) {
            step::Union::Keep => (),
            step::Union::Adopt => *held = added,
            step::Union::IntoHeld => held.extend(added),
            step::Union::IntoAdded => {
                std::mem::swap(held, &mut added);
                held.extend(added);
            }
        }
    }

    /// Validate every referenced manifest in projection order, even after finding the candidate.
    fn project_source(
        &self, mut record: impl FnMut(step::Source, CatalogRoot, &ObjectKey, &BTreeSet<ObjectKey>),
    ) -> Result<(), MissingColdEvidence> {
        let births = self.birth_manifests.len();
        let mut pending = step::first_source(self.root_manifests.len(), births);
        while let Some(source) = pending {
            let inventory = step::inventory_for(source, &self.root_manifests, &self.birth_manifests);
            for (root, manifests) in inventory {
                for key in manifests {
                    record(source, *root, key, self.objects_of(key)?);
                }
            }
            pending = step::next_source(source, births);
        }
        Ok(())
    }

    /// The objects of a manifest that was loaded.
    fn objects_of(&self, manifest_key: &ObjectKey) -> Result<&BTreeSet<ObjectKey>, MissingColdEvidence> {
        self.manifest_objects.get(manifest_key).ok_or_else(|| MissingColdEvidence::ColdManifestObjects(manifest_key.clone()))
    }

    /// A walk probes just one name. Keep its projection local to that decision.
    fn projected<T>(
        &self, evidence: &ReachEvidence, key: &ObjectKey, decide: impl FnOnce(&ReachEvidence, &ObjectKey) -> T,
    ) -> Result<T, MissingColdEvidence> {
        if !step::needs_copy(self.root_manifests.len(), self.birth_manifests.len()) {
            return Ok(decide(evidence, key));
        }
        let mut projection = None;
        self.project_source(|source, root, manifest, objects| {
            let hit = manifest == key || objects.contains(key);
            record_candidate(&mut projection, evidence, key, source, root, hit);
        })?;
        Ok(decide(projection.as_ref().unwrap_or(evidence), key))
    }
}

/// A loaded manifest also establishes an otherwise missing inventory on a miss.
fn record_candidate(
    projection: &mut Option<ReachEvidence>, evidence: &ReachEvidence, key: &ObjectKey,
    source: step::Source, root: CatalogRoot, hit: bool,
) {
    let current = match source {
        step::Source::Roots => evidence.root_objects.get(&root),
        step::Source::Births => evidence.birth_historical_objects.get(&root).map(Walked::seen),
    };
    let membership = current.map(|names| hit && names.contains(key));
    if !step::needs_projection(membership, hit) { return; }
    let view = projection.get_or_insert_with(|| only_candidate(evidence, key));
    let names = match source {
        step::Source::Roots => view.root_objects.entry(root).or_default(),
        step::Source::Births => view.birth_historical_objects.entry(root).or_default().seen_mut(),
    };
    if step::insert_candidate(hit, names.is_empty()) { names.insert(key.clone()); }
}

/// Preserve every reading, edge, missing inventory and gap, restricting only object membership to the key being judged.
fn only_candidate(evidence: &ReachEvidence, key: &ObjectKey) -> ReachEvidence {
    let names = |objects: &BTreeSet<ObjectKey>| objects.get(key).cloned().into_iter().collect::<BTreeSet<_>>();
    ReachEvidence {
        disposed: evidence.disposed.clone(),
        member_roots: evidence.member_roots.clone(),
        fork_pins: evidence.fork_pins.clone(),
        unborn: evidence.unborn.clone(),
        ended: evidence.ended.clone(),
        root_objects: evidence.root_objects.iter().map(|(root, objects)| (*root, names(objects))).collect(),
        birth_historical_objects: evidence.birth_historical_objects.iter().map(|(root, walk)| {
            (*root, Walked::new(names(walk.seen()), walk.is_gapped().then_some(())))
        }).collect(),
        incoming_birth: evidence.incoming_birth.clone(),
        outgoing_births: evidence.outgoing_births.clone(),
        births_without_catalog: evidence.births_without_catalog.clone(),
    }
}

/// Checks lineage reachability of `key` across both hot catalog roots and live cold manifests / cold runs.
pub fn reach_with_cold(
    evidence: &ReachEvidence,
    cold: &ColdManifestInventory,
    start: Uuid,
    key: &ObjectKey,
    readers: ReachReaders,
) -> Result<Option<Uuid>, MissingColdEvidence> {
    let _recheck = rtdb_buggify::buggify!("reclaim.cold_erasure.recheck_reach", 150_000);
    cold.projected(evidence, key, |view, key| reach(view, start, key, readers))?.map_err(MissingColdEvidence::Base)
}

/// Decides whether candidate `key` may be deleted, accounting for every live `ColdManifest` and
/// every cold Parquet/Arrow data, metadata, and `PageView` patch object reachable across forks.
#[allow(clippy::too_many_arguments)]
pub fn decide_cold_object_removal(
    database: Uuid,
    key: &ObjectKey,
    coverage: Coverage,
    retirement_at: Option<u64>,
    roots: &Dated<RootSet>,
    reach_evidence: &ReachEvidence,
    cold: &ColdManifestInventory,
    claims: &Listing<Claims>,
    ended: bool,
    readers: ReachReaders,
) -> Result<RemovalDecision, MissingColdEvidence> {
    cold.projected(reach_evidence, key, |view, key| {
        decide_object_removal(database, key, coverage, retirement_at, roots, view, claims, ended, readers)
    })?.map_err(MissingColdEvidence::Base)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{evidence::BirthReference, fixtures::{dated, listed, member}, removal::KeepReason};

    const PARENT: Uuid = Uuid::from_u128(10);
    const CHILD: Uuid = Uuid::from_u128(20);
    const BIRTH_ROOT: CatalogRoot = (PARENT, 4, [4; 32]);
    const PARENT_ROOT: CatalogRoot = (PARENT, 8, [8; 32]);
    const CHILD_ROOT: CatalogRoot = (CHILD, 9, [9; 32]);

    fn key(name: &str) -> ObjectKey {
        ObjectKey::new(name).unwrap()
    }

    #[test]
    fn loaded_empty_manifests_and_repeated_registrations_preserve_the_union() {
        let mut cold = ColdManifestInventory::default();
        let manifest = key("cold/manifest");
        cold.register_birth_manifest(BIRTH_ROOT, manifest.clone(), BTreeSet::new());
        assert!(cold.objects_of(&manifest).unwrap().is_empty());
        for objects in [vec![key("cold/a")], vec![key("cold/b"), key("cold/c")], vec![key("cold/d")], vec![]] {
            cold.register_root_manifest(PARENT_ROOT, manifest.clone(), objects.into_iter().collect());
        }
        let mut projected = ReachEvidence::default();
        cold.project_into(&mut projected).unwrap();
        assert_eq!(projected.root_objects.get(&PARENT_ROOT), Some(&BTreeSet::from([
            manifest, key("cold/a"), key("cold/b"), key("cold/c"), key("cold/d"),
        ])));
    }

    #[test]
    fn a_single_key_projection_preserves_missing_roots_gaps_and_fork_membership() {
        let hot = key("hot/data");
        let cold_run = key("cold/data");
        let manifest = key("cold/manifest");
        let miss = key("orphan");
        let mut base = ReachEvidence::default();
        member(&mut base, PARENT, BTreeSet::from([PARENT_ROOT]));
        member(&mut base, CHILD, BTreeSet::from([CHILD_ROOT]));
        base.root_objects.insert(PARENT_ROOT, BTreeSet::from([hot.clone(), key("hot/other")]));
        base.birth_historical_objects.insert(BIRTH_ROOT, Walked::Gapped(BTreeSet::from([hot.clone()]), ()));
        base.outgoing_births.insert(PARENT, listed(vec![BirthReference { database: CHILD, root: BIRTH_ROOT }]));
        base.incoming_birth.insert(CHILD, BirthReference { database: PARENT, root: BIRTH_ROOT });
        let mut cold = ColdManifestInventory::default();
        cold.register_birth_manifest(BIRTH_ROOT, manifest.clone(), BTreeSet::from([cold_run.clone(), key("cold/other")]));
        cold.register_root_manifest(CHILD_ROOT, manifest.clone(), BTreeSet::new());

        let mut full = base.clone();
        cold.project_into(&mut full).unwrap();
        for candidate in [&hot, &cold_run, &manifest, &miss] {
            cold.projected(&base, candidate, |view, name| {
                assert_eq!(view, &only_candidate(&full, name));
                assert!(view.birth_historical_objects[&BIRTH_ROOT].is_gapped());
                assert!(view.root_objects.contains_key(&CHILD_ROOT));
                assert!(view.root_objects.values().flatten().all(|object| object == name));
            }).unwrap();
            for readers in [ReachReaders::Any, ReachReaders::OtherThan(PARENT), ReachReaders::Live] {
                assert_eq!(reach_with_cold(&base, &cold, PARENT, candidate, readers),
                    reach(&full, PARENT, candidate, readers).map_err(MissingColdEvidence::Base));
            }
        }
        assert!(!base.root_objects.contains_key(&CHILD_ROOT));
        base.root_objects.insert(CHILD_ROOT, BTreeSet::new());
        assert!(cold.projected(&base, &miss, |view, _| std::ptr::eq(view, &base)).unwrap());
    }

    #[test]
    fn an_earlier_hit_does_not_excuse_an_unloaded_birth_manifest() {
        let hit = key("cold/wanted");
        let missing = key("cold/unloaded");
        let mut cold = ColdManifestInventory::default();
        cold.register_root_manifest(PARENT_ROOT, hit.clone(), BTreeSet::new());
        cold.birth_manifests.insert(BIRTH_ROOT, BTreeSet::from([missing.clone()]));
        let base = ReachEvidence::default();
        assert_eq!(reach_with_cold(&base, &cold, PARENT, &hit, ReachReaders::Any),
            Err(MissingColdEvidence::ColdManifestObjects(missing.clone())));
        assert_eq!(decide_cold_object_removal(
            PARENT, &hit, Coverage::Unknown, None, &dated(RootSet::default()), &base, &cold, &listed(Claims::default()), false,
            ReachReaders::Any,
        ), Err(MissingColdEvidence::ColdManifestObjects(missing)));
    }

    #[test]
    fn cold_manifest_and_cold_parquet_runs_remain_protected_across_forks_and_fail_closed_when_missing() {
        let manifest_key = key("tables/1/cold/m-0001.rcm");
        let parquet_data = key("tables/1/data/l02-r20240101-b05.parquet");
        let meta_arrow = key("tables/1/meta/l02-r20240101-b05.arrow");
        let patch_pages = key("data/db1/patches/0001.pages");
        let dead_parquet = key("tables/1/data/l02-r20230101-b01.parquet");

        let mut base = ReachEvidence::default();
        member(&mut base, PARENT, BTreeSet::from([PARENT_ROOT]));
        member(&mut base, CHILD, BTreeSet::from([CHILD_ROOT]));
        base.root_objects.insert(PARENT_ROOT, BTreeSet::new());
        base.root_objects.insert(CHILD_ROOT, BTreeSet::new());
        base.birth_historical_objects.insert(BIRTH_ROOT, rtdb_blob::Walked::default());
        base.outgoing_births.insert(PARENT, listed(vec![BirthReference { database: CHILD, root: BIRTH_ROOT }]));
        base.incoming_birth.insert(CHILD, BirthReference { database: PARENT, root: BIRTH_ROOT });

        // Parent dropped the cold manifest from PARENT_ROOT, but CHILD still references it via BIRTH_ROOT & CHILD_ROOT.
        let mut cold = ColdManifestInventory::default();
        let cold_objs = BTreeSet::from([parquet_data.clone(), meta_arrow.clone(), patch_pages.clone()]);
        cold.register_birth_manifest(BIRTH_ROOT, manifest_key.clone(), cold_objs.clone());
        cold.register_root_manifest(CHILD_ROOT, manifest_key.clone(), cold_objs);

        let claims = listed(Claims::default());
        let roots = dated(RootSet::default());

        for live_key in [&manifest_key, &parquet_data, &meta_arrow, &patch_pages] {
            assert_eq!(
                decide_cold_object_removal(
                    PARENT,
                    live_key,
                    Coverage::Known,
                    None,
                    &roots,
                    &base,
                    &cold,
                    &claims,
                    false,
                    ReachReaders::OtherThan(PARENT),
                ),
                Ok(RemovalDecision::Keep(KeepReason::ReachableBy(CHILD))),
                "fork child must protect {live_key}",
            );
        }

        // An unreferenced cold Parquet file may be deleted.
        assert!(matches!(
            decide_cold_object_removal(
                PARENT,
                &dead_parquet,
                Coverage::Known,
                None,
                &roots,
                &base,
                &cold,
                &claims,
                false,
                ReachReaders::Any,
            ),
            Ok(RemovalDecision::Delete(_)),
        ));

        // Missing manifest object projection aborts with MissingColdEvidence instead of returning Delete.
        let mut incomplete = ColdManifestInventory::default();
        incomplete.root_manifests.insert(CHILD_ROOT, BTreeSet::from([key("tables/1/cold/unloaded.rcm")]));
        assert_eq!(
            decide_cold_object_removal(
                PARENT,
                &dead_parquet,
                Coverage::Known,
                None,
                &roots,
                &base,
                &incomplete,
                &claims,
                false,
                ReachReaders::Any,
            ),
            Err(MissingColdEvidence::ColdManifestObjects(key("tables/1/cold/unloaded.rcm"))),
        );
    }
}
