//! Writer access to the domain's collection and erasure passes, and the cold-manifest inventory collection reads.
//! A cold run's erasure is the erase job's lineage successors; its settlement is the maintenance producer's
//! (`rtdb_erase_ledger::coverage::ErasureCoverage`, `spec/erasure.allium` `SettleColdErasure`).

use std::{collections::BTreeSet, sync::Arc};

pub use rtdb_fold_persisted::catalog::roots::SuccessorSource;

use rtdb_blob::{Dated, Listing, key::ObjectKey};
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::history::DbHead;
use rtdb_reclaim::{
    CatalogRoot, Claims, ColdManifestInventory, Coverage, KeepReason, MissingColdEvidence, ReachEvidence, ReachReaders,
    RemovalDecision, RootSet, Unneeded, decide_cold_object_removal, reach_with_cold,
};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

#[path = "reclaim_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reclaim_step;

/// What one pass of disposing an ended database reported (SHARD-v2 R1): [`Self::Gone`] once every segment drop settled,
/// cleanup finished and its permanent disposal receipt is published with its key leases past; otherwise [`Self::Pending`],
/// which a later pass finishes (a deferred step, a lease or retention not yet past).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DisposalProgress {
    Gone,
    Pending,
}

/// The collection and erase passes a writer asks for: after it raises its restorable floor, and once an erase it
/// admitted needs its pass.
#[async_trait::async_trait]
pub trait WriterReclaim: Send + Sync {
    /// Admit the exact catalog after installing its pending hold.
    async fn admit_pending(&self, db: Uuid, through: u64, digest: [u8; 32]) -> Result<()>;

    fn erase_retirement_windows(&self) -> Option<rtdb_erase_ledger::retirement::Windows>;

    /// Deletes what the roots of `log`'s database retired that nothing current in its lineage still reaches, as of
    /// `head`, the head the writer's floor raise returned.
    async fn collect(
        &self, log: &rtdb_log::DatabaseLog, head: &logkeeper_contract::Versioned<logkeeper_contract::Head>,
    ) -> Result<()>;

    /// Runs the erase jobs `issuer`'s erase ledger owes, judged on `time`.
    async fn run_erasures(&self, time: &rtdb_log::KeeperTime, issuer: Uuid) -> Result<()>;

    /// Records, for each erase of `issuer` past `masked` that has no receipt, that `database` is about to publish `root` over
    /// files written under masks that can lack it, with the erase's job only armed. Until an audit judged the root, each
    /// pass is due for the database, and no receipt or clean birth passes it. The root stays unpublished on an error.
    async fn owe_root(&self, issuer: Uuid, database: Uuid, root: (u64, [u8; 32]), masked: Option<u64>) -> Result<()>;

    /// Raises an incident where the suspended `database` keeps its records through `end` within the margin of `erase_by`, the
    /// earliest deadline of the erases it holds open.
    async fn page_kept_suspension(
        &self, time: &rtdb_log::KeeperTime, database: Uuid, end: u64, erase_by: rtdb_value::timestamp::Timestamp,
    );

    /// `database`'s physical removal against its deadlines (SHARD-v2 §5.1 K11), which its writer's admission reads and its
    /// removal job writes: the database's own, so a throttle never reaches another database.
    fn erasure_behind(&self, database: Uuid) -> Arc<rtdb_catalog::ErasureBehind>;

    /// Drives the disposal of `ended`, a database of `pool` whose log ended by a drop, through the one path every ended
    /// database takes: each segment dropped through the drop-intent journal, cleanup finished and the receipt published.
    /// Every step resumes after a crash, so the call is repeated until it answers [`DisposalProgress::Gone`].
    async fn dispose_ended(&self, pool: &rtdb_log::PoolLog, ended: rtdb_log::ended::LogEnded) -> Result<DisposalProgress>;
}

/// The domain's collection and erase passes, as a writer asks for them through [`WriterReclaim`],
/// and the successors its erase jobs recorded, which every database's heads and jobs read its files
/// through. Each call supplies a standalone [`crate::parked_floor::ParkedFloor`] reader so
/// collection reads a parked database's floor independently of the writer opener.
#[async_trait::async_trait]
pub trait DomainReclaim: SuccessorSource {
    async fn admit_pending(&self, floor: &crate::parked_floor::ParkedFloor, db: Uuid, through: u64, digest: [u8; 32]) -> Result<()>;

    fn erase_retirement_windows(&self) -> Option<rtdb_erase_ledger::retirement::Windows>;

    /// Deletes what `log`'s database's roots retired that nothing current in its lineage still reaches, as of `head`.
    async fn collect(
        &self, floor: &crate::parked_floor::ParkedFloor, log: &rtdb_log::DatabaseLog,
        head: &logkeeper_contract::Versioned<logkeeper_contract::Head>,
    ) -> Result<()>;

    /// Runs the erase jobs `issuer`'s erase ledger owes, judged on `time`.
    async fn run_erasures(&self, floor: &crate::parked_floor::ParkedFloor, time: &rtdb_log::KeeperTime, issuer: Uuid) -> Result<()>;

    /// [`WriterReclaim::owe_root`].
    async fn owe_root(
        &self, floor: &crate::parked_floor::ParkedFloor, issuer: Uuid, database: Uuid, root: (u64, [u8; 32]), masked: Option<u64>,
    ) -> Result<()>;

    /// [`WriterReclaim::page_kept_suspension`].
    async fn page_kept_suspension(
        &self, floor: &crate::parked_floor::ParkedFloor, time: &rtdb_log::KeeperTime, database: Uuid, end: u64,
        erase_by: rtdb_value::timestamp::Timestamp,
    );

    /// `database`'s physical removal against its deadlines (SHARD-v2 §5.1 K11). A domain that runs no removal job keeps no
    /// standing, so every database of it is on track and none is throttled.
    fn erasure_behind(&self, database: Uuid) -> Arc<rtdb_catalog::ErasureBehind>;

    /// [`WriterReclaim::dispose_ended`] over `floor`. A domain that disposes of no database leaves the disposal pending.
    async fn dispose_ended(
        &self, floor: &crate::parked_floor::ParkedFloor, pool: &rtdb_log::PoolLog, ended: rtdb_log::ended::LogEnded,
    ) -> Result<DisposalProgress>;
}

/// Partitioned removal decisions for one cold-aware garbage-collection pass.
#[derive(Debug, Default, Eq, PartialEq)]
pub struct ColdGcDecisions {
    pub delete: Vec<Unneeded>,
    pub keep: Vec<(ObjectKey, KeepReason)>,
}

impl ColdGcDecisions {
    fn record(&mut self, key: &ObjectKey, decision: RemovalDecision) {
        let decision = match decision {
            RemovalDecision::Delete(unneeded) => Ok(unneeded),
            RemovalDecision::Keep(reason) => Err((key.clone(), reason)),
        };
        reclaim_step::record(&mut self.delete, &mut self.keep, decision);
    }
}

/// Loads a complete [`ColdManifestInventory`] from `DbHead::cold_manifest_keys()` across all
/// retained catalog roots (`root_heads`) and fork birth roots (`birth_heads`).
///
/// Deduplicates immutable manifest reads across shared roots and fails closed on any missing or
/// unreadable manifest so garbage collection never deletes an uninspected cold Parquet run,
/// metadata file, or `PageView` patch object.
pub async fn load_cold_manifest_inventory(
    store: &UnitStore,
    memory: &Arc<MemoryBudget>,
    root_heads: &[(CatalogRoot, &DbHead)],
    birth_heads: &[(CatalogRoot, &DbHead)],
) -> Result<ColdManifestInventory> {
    let mut inventory = ColdManifestInventory::default();
    register_manifests(&mut inventory, store, memory, root_heads, ColdManifestInventory::register_root_manifest).await?;
    register_manifests(&mut inventory, store, memory, birth_heads, ColdManifestInventory::register_birth_manifest).await?;
    Ok(inventory)
}

/// Reads every manifest that `heads` name and hands each one to `register`. The first that cannot be read ends the pass.
async fn register_manifests(
    inventory: &mut ColdManifestInventory,
    store: &UnitStore,
    memory: &Arc<MemoryBudget>,
    heads: &[(CatalogRoot, &DbHead)],
    register: fn(&mut ColdManifestInventory, CatalogRoot, ObjectKey, BTreeSet<ObjectKey>),
) -> Result<()> {
    for &(root, head) in heads {
        for summary in head.archived_manifests() {
            let objects = summary.open(store, memory).await?.referenced_objects()?;
            register(inventory, root, summary.manifest_key.clone(), objects);
        }
    }
    Ok(())
}

fn missing_cold_evidence_anomaly(missing: MissingColdEvidence) -> Anomaly {
    Anomaly::from_code(
        crate::errors::ROOT_MISSING,
        format!("Cold reachability evidence is incomplete: {missing:?}"),
    )
}

/// Checks lineage reachability of `key` across both hot catalog roots and live cold manifests /
/// cold Parquet runs / `PageView` overlays via [`reach_with_cold`].
pub fn check_cold_object_reachability(
    evidence: &ReachEvidence,
    cold: &ColdManifestInventory,
    start: Uuid,
    key: &ObjectKey,
    readers: ReachReaders,
) -> Result<Option<Uuid>> {
    reach_with_cold(evidence, cold, start, key, readers).map_err(missing_cold_evidence_anomaly)
}

/// Evaluates whether one candidate object `key` may be deleted in the live garbage-collection
/// pass, accounting for every live cold manifest, Parquet data file, meta file, and `PageView`
/// patch file reachable across forks via [`decide_cold_object_removal`].
#[allow(clippy::too_many_arguments)]
pub fn decide_cold_gc_removal(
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
) -> Result<RemovalDecision> {
    decide_cold_object_removal(
        database,
        key,
        coverage,
        retirement_at,
        roots,
        reach_evidence,
        cold,
        claims,
        ended,
        readers,
    )
    .map_err(missing_cold_evidence_anomaly)
}

/// Evaluates a batch of garbage-collection candidate keys against `reach_evidence` and `cold`,
/// failing closed on any [`MissingColdEvidence`] before returning deletion candidates.
#[allow(clippy::too_many_arguments)]
pub fn evaluate_cold_gc_candidates(
    database: Uuid,
    candidates: &[ObjectKey],
    coverage: Coverage,
    retirement_at: Option<u64>,
    roots: &Dated<RootSet>,
    reach_evidence: &ReachEvidence,
    cold: &ColdManifestInventory,
    claims: &Listing<Claims>,
    ended: bool,
    readers: ReachReaders,
) -> Result<ColdGcDecisions> {
    let mut decisions = ColdGcDecisions::default();
    for key in candidates {
        let decision = decide_cold_gc_removal(
            database,
            key,
            coverage,
            retirement_at,
            roots,
            reach_evidence,
            cold,
            claims,
            ended,
            readers,
        )?;
        decisions.record(key, decision);
    }
    Ok(decisions)
}

#[cfg(test)]
mod tests {
    use rtdb_catalog::{ColdArchiveRoot, ColdManifest, ColdRunEntry, publish::ForkEdge, put_cold_manifest};
    use rtdb_fold_persisted::{history::BirthRoot, meta::HeadLimits};
    use rtdb_format::table_keys::TrieKey;
    use rtdb_reclaim::BirthReference;

    use rtdb_value::{
        calendar::CivilDate,
        id::TableRef,
        coord::{Cut as Basis, Lsn, SpaceId, TimedCut, Version},
        timestamp::Timestamp,
    };

    use super::*;

    fn listed<T>(value: T) -> Listing<T> {
        let mut pages = rtdb_blob::Gathering::begin(value);
        pages.take(Ok(rtdb_blob::ListPage { entries: Vec::new(), next: None }), None).unwrap();
        pages.finish(None).unwrap()
    }

    fn dated<T>(value: T) -> Dated<T> {
        let listing: Listing<()> = listed(());
        (*listing).clone().map(|()| value)
    }

    #[tokio::test]
    async fn cold_gc_pass_protects_cold_manifests_parquet_and_meta_across_forks_and_fails_closed() {
        let store = rtdb_unit_store::memory::writer();
        let memory = MemoryBudget::new(16 * 1024 * 1024);
        let table = TableRef::new("public", "orders");
        let parent_bytes = [1u8; 16];
        let child_bytes = [2u8; 16];
        let parent_id = Uuid::from_bytes(parent_bytes);
        let child_id = Uuid::from_bytes(child_bytes);

        let date = CivilDate::from_epoch_day(19_724).unwrap();
        let parquet_data = ObjectKey::new("~objects/l02-r20240101-b05.parquet").unwrap();
        let meta_arrow = ObjectKey::new("~objects/l02-r20240101-b05.arrow").unwrap();
        let dead_parquet = ObjectKey::new("~objects/l02-r20230101-b01.parquet").unwrap();
        let manifest_key = ObjectKey::new("~objects/m-fork.rcm").unwrap();

        let entry = ColdRunEntry {
            source: None,
            trie_key: TrieKey::new(2, Some(date), Vec::new(), Version(5)).unwrap(),
            data_key: parquet_data.clone(),
            meta_key: meta_arrow.clone(),
            min_system_from: Timestamp(100),
            max_system_from: Timestamp(200),
            min_recency: Timestamp(100),
            max_recency: Timestamp(250),
            byte_len: 131_072,
            meta_byte_len: Some(4_096),
            data_sha256: None,
            meta_sha256: None,
            first: Some(Version(1)),
            compartment_unit: None,
            erase_settled_through: Version(5),
            iids: None,
        };
        let manifest = ColdManifest::new(vec![entry]).unwrap();
        let summary = put_cold_manifest(&store, manifest_key.clone(), &manifest).await.unwrap();
        let mut archive = ColdArchiveRoot::default();
        archive.push_summary(summary).unwrap();

        let parent_birth_head = DbHead::genesis(parent_bytes)
            .advance(TimedCut { basis: Basis::new(parent_bytes, 5), system_time: Timestamp(300) })
            .unwrap()
            .with_cold_archive(table.clone(), archive)
            .unwrap();

        let edge = ForkEdge { predecessor: SpaceId([9; 32]), through: Lsn(5), frontier: Version(5), evidence: [7; 32] };
        let child_head = DbHead::fork_child_at_root_with_valid_time(
            &parent_birth_head,
            parent_bytes,
            child_bytes,
            Lsn(5),
            BirthRoot { version: Version(5), time: Timestamp(300) },
            Some(TimedCut { basis: Basis::new(parent_bytes, 3), system_time: Timestamp(180) }),
            None,
            None,
            edge,
            HeadLimits::default(),
        )
        .unwrap();

        // Parent later drops its cold archive while the fork child and birth root still reference it.
        let parent_current_head = parent_birth_head
            .with_cold_archive(table.clone(), ColdArchiveRoot::default())
            .unwrap();
        assert!(parent_current_head.cold_manifest_keys().is_empty());
        assert!(child_head.cold_manifest_keys().contains(&manifest_key));

        let birth_root: CatalogRoot = (parent_id, 5, [5; 32]);
        let parent_root: CatalogRoot = (parent_id, 8, [8; 32]);
        let child_root: CatalogRoot = (child_id, 9, [9; 32]);

        let cold_inventory = load_cold_manifest_inventory(
            &store,
            &memory,
            &[(parent_root, &parent_current_head), (child_root, &child_head)],
            &[(birth_root, &parent_birth_head)],
        )
        .await
        .unwrap();

        let mut base = ReachEvidence::default();
        base.member_roots.insert(parent_id, dated(BTreeSet::from([parent_root])));
        base.member_roots.insert(child_id, dated(BTreeSet::from([child_root])));
        base.outgoing_births.insert(child_id, listed(Vec::new()));
        base.root_objects.insert(parent_root, BTreeSet::new());
        base.root_objects.insert(child_root, BTreeSet::new());
        base.birth_historical_objects.insert(birth_root, rtdb_blob::Walked::default());
        base.outgoing_births
            .insert(parent_id, listed(vec![BirthReference { database: child_id, root: birth_root }]));
        base.incoming_birth
            .insert(child_id, BirthReference { database: parent_id, root: birth_root });

        for live in [&manifest_key, &parquet_data, &meta_arrow] {
            assert_eq!(
                check_cold_object_reachability(
                    &base,
                    &cold_inventory,
                    parent_id,
                    live,
                    ReachReaders::OtherThan(parent_id),
                )
                .unwrap(),
                Some(child_id),
            );
        }
        assert_eq!(
            check_cold_object_reachability(
                &base,
                &cold_inventory,
                parent_id,
                &dead_parquet,
                ReachReaders::Any,
            )
            .unwrap(),
            None,
        );

        let claims = listed(Claims::default());
        let candidates = vec![
            manifest_key.clone(),
            parquet_data.clone(),
            meta_arrow.clone(),
            dead_parquet.clone(),
        ];
        let decisions = evaluate_cold_gc_candidates(
            parent_id,
            &candidates,
            Coverage::Known,
            None,
            &dated(RootSet::default()),
            &base,
            &cold_inventory,
            &claims,
            false,
            ReachReaders::OtherThan(parent_id),
        )
        .unwrap();
        assert_eq!(decisions.delete.iter().map(Unneeded::object).collect::<Vec<_>>(), [&dead_parquet]);
        assert_eq!(
            decisions.keep,
            vec![
                (manifest_key.clone(), KeepReason::ReachableBy(child_id)),
                (parquet_data, KeepReason::ReachableBy(child_id)),
                (meta_arrow, KeepReason::ReachableBy(child_id)),
            ],
        );

        // Missing manifest object projection fails closed instead of authorizing deletion.
        let mut incomplete = cold_inventory;
        incomplete.manifest_objects.remove(&manifest_key);
        let err = evaluate_cold_gc_candidates(
            parent_id,
            &[dead_parquet],
            Coverage::Known,
            None,
            &dated(RootSet::default()),
            &base,
            &incomplete,
            &claims,
            false,
            ReachReaders::Any,
        )
        .unwrap_err();
        assert_eq!(err.code, crate::errors::ROOT_MISSING);
    }
}
