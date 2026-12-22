//! O(1) compartment crypto-shredding retirement and cold-manifest lineage reachability accounting (Band 2 pure
//! decision kernel: no I/O, no `async`). A cold manifest's erase settlement is decided once, by
//! `rtdb_catalog::ColdEraseSettlement::settle`.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_blob::{Dated, Listing, key::ObjectKey};
use rtdb_value::{coord::Version, timestamp::Timestamp, unit_digest::UnitDigest};
use uuid::Uuid;

use crate::{
    evidence::{CatalogRoot, Claims, Coverage, RootSet},
    reach::{MissingEvidence, ReachEvidence, ReachReaders, reach},
    removal::{RemovalDecision, decide_object_removal},
};

/// Pure Band-2 projection of a table's cold manifest summary for compartment retirement.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ColdManifestRef {
    pub manifest_key: ObjectKey,
    pub min_system_from: Timestamp,
    pub max_system_from: Timestamp,
    pub min_recency: Timestamp,
    pub max_recency: Timestamp,
    pub run_count: u32,
    pub byte_len: u64,
    pub erase_settled_through: Version,
    /// Present when every run in the manifest belongs to a single erasure compartment unit.
    pub compartment: Option<UnitDigest>,
    /// Highest data-through version among runs in this manifest.
    pub max_through: Version,
}

impl ColdManifestRef {
    /// Whether this manifest is compartment-aligned to `compartment_unit` at or below `erase_cut`.
    pub fn matches_compartment(&self, compartment_unit: UnitDigest, erase_cut: Version) -> bool {
        self.compartment == Some(compartment_unit) && self.max_through <= erase_cut
    }
}

/// Decision for O(1) crypto-shredding retirement of compartment-aligned cold manifests.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CompartmentRetirementDecision {
    /// The compartment's `keyhome` unit key is not yet retired across every region; keep manifests live.
    AwaitKeyRetirement,
    /// No compartment-aligned cold manifests exist at or below `erase_cut`.
    NothingToRetire,
    /// Safe to retire these compartment-aligned cold manifests in O(1) without rewriting S3 data.
    RetireManifests(Vec<ObjectKey>),
}

/// Decides whether compartment-aligned cold manifests may be retired in O(1) after crypto-shredding.
///
/// Enforces `PunctureReachesEveryRegion`: manifests may leave the cold archive only after the
/// compartment's `keyhome` unit key is confirmed retired in all regions.
pub fn plan_compartment_retirement(
    manifests: &[ColdManifestRef],
    compartment_unit: UnitDigest,
    erase_cut: Version,
    key_retired_in_all_regions: bool,
) -> CompartmentRetirementDecision {
    if !key_retired_in_all_regions {
        return CompartmentRetirementDecision::AwaitKeyRetirement;
    }
    let retire: Vec<ObjectKey> = manifests
        .iter()
        .filter(|manifest| manifest.matches_compartment(compartment_unit, erase_cut))
        .map(|manifest| manifest.manifest_key.clone())
        .collect();
    if retire.is_empty() {
        CompartmentRetirementDecision::NothingToRetire
    } else {
        CompartmentRetirementDecision::RetireManifests(retire)
    }
}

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
        self.root_manifests
            .entry(root)
            .or_default()
            .insert(manifest_key.clone());
        self.manifest_objects
            .entry(manifest_key)
            .or_default()
            .extend(referenced_objects);
    }

    /// Registers an inherited cold manifest and every cold object it references under a fork `birth` root.
    pub fn register_birth_manifest(
        &mut self,
        birth: CatalogRoot,
        manifest_key: ObjectKey,
        referenced_objects: BTreeSet<ObjectKey>,
    ) {
        self.birth_manifests
            .entry(birth)
            .or_default()
            .insert(manifest_key.clone());
        self.manifest_objects
            .entry(manifest_key)
            .or_default()
            .extend(referenced_objects);
    }

    /// Projects all cold manifest objects and their referenced cold runs into `evidence`.
    ///
    /// Fails closed with [`MissingColdEvidence::ColdManifestObjects`] whenever a root or birth
    /// references a manifest whose object list is absent, so GC never deletes an uninspected cold run.
    pub fn project_into(&self, evidence: &mut ReachEvidence) -> Result<(), MissingColdEvidence> {
        for (root, manifests) in &self.root_manifests {
            for manifest_key in manifests {
                let objects = self
                    .manifest_objects
                    .get(manifest_key)
                    .ok_or_else(|| MissingColdEvidence::ColdManifestObjects(manifest_key.clone()))?;
                evidence.add_cold_manifest_for_root(*root, manifest_key.clone(), objects.iter().cloned());
            }
        }
        for (birth, manifests) in &self.birth_manifests {
            for manifest_key in manifests {
                let objects = self
                    .manifest_objects
                    .get(manifest_key)
                    .ok_or_else(|| MissingColdEvidence::ColdManifestObjects(manifest_key.clone()))?;
                evidence.add_cold_manifest_for_birth(*birth, manifest_key.clone(), objects.iter().cloned());
            }
        }
        Ok(())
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
    let _recheck = rtdb_effects::buggify!("reclaim.cold_erasure.recheck_reach", 150_000);
    let mut projected = evidence.clone();
    cold.project_into(&mut projected)?;
    reach(&projected, start, key, readers).map_err(MissingColdEvidence::Base)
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
    let mut projected = reach_evidence.clone();
    cold.project_into(&mut projected)?;
    decide_object_removal(
        database,
        key,
        coverage,
        retirement_at,
        roots,
        &projected,
        claims,
        ended,
        readers,
    )
    .map_err(MissingColdEvidence::Base)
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

    fn manifest_ref(
        name: &str,
        settled: u64,
        compartment: Option<UnitDigest>,
        max_through: u64,
    ) -> ColdManifestRef {
        ColdManifestRef {
            manifest_key: key(name),
            min_system_from: Timestamp(100),
            max_system_from: Timestamp(500),
            min_recency: Timestamp(200),
            max_recency: Timestamp(900),
            run_count: 16,
            byte_len: 1_048_576,
            erase_settled_through: Version(settled),
            compartment,
            max_through: Version(max_through),
        }
    }

    #[test]
    fn compartment_retirement_requires_all_region_key_retirement() {
        let tenant = UnitDigest::of(b"tenant-shred");
        let manifests = vec![
            manifest_ref("tables/1/cold/t1.rcm", 10, Some(tenant), 50),
            manifest_ref("tables/1/cold/t2.rcm", 10, Some(tenant), 90),
            manifest_ref("tables/1/cold/shared.rcm", 10, None, 50),
        ];
        assert_eq!(
            plan_compartment_retirement(&manifests, tenant, Version(60), false),
            CompartmentRetirementDecision::AwaitKeyRetirement,
        );
        assert_eq!(
            plan_compartment_retirement(&manifests, tenant, Version(60), true),
            CompartmentRetirementDecision::RetireManifests(vec![key("tables/1/cold/t1.rcm")]),
        );
        assert_eq!(
            plan_compartment_retirement(&manifests, UnitDigest::of(b"other"), Version(60), true),
            CompartmentRetirementDecision::NothingToRetire,
        );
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
        base.birth_index_pages.insert(BIRTH_ROOT, BTreeSet::new());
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
