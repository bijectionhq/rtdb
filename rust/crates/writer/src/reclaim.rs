//! The writer's port to the domain's collection and erase passes (pass D owns the executors),
//! plus live cold-manifest erasure settlement, O(1) compartment crypto-shredding, and cold-aware
//! lineage garbage collection over `DbHead::cold_index()`.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use rtdb_blob::key::ObjectKey;
use rtdb_budget::memory::MemoryBudget;
use rtdb_catalog::{ColdManifestSummary, ColdRunEntry, TrieCatalog, read_cold_manifest};
use rtdb_fold_persisted::history::DbHead;
use rtdb_format::parquet::ParquetWriteOptions;
use rtdb_keys::CompartmentKeyScope;
use rtdb_maintenance::{
    ColdRunDescriptor, CompartmentId, DEFAULT_MAX_PATCH_RATIO_BPS, cold_manifest_ref,
    plan_compartment_shred, retire_shred_plan_compartments,
    unit_purge::{ColdFullRewriteRequest, ColdRunPatchEvidence, settle_cold_manifest_erasure},
};
use rtdb_reclaim::{
    CatalogRoot, Claims, ColdManifestInventory, ColdManifestRef, ColdRetirementVerification,
    CompartmentRetirementDecision, Coverage, KeepReason, MissingColdEvidence, ReachEvidence,
    ReachReaders, RemovalDecision, RootSet, decide_cold_object_removal,
    plan_cold_erasure_settlement, reach_with_cold, verify_cold_erasure_settlement,
};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::{
    coord::Version,
    error::{Anomaly, Result},
    id::TableRef,
    object::{ObjectName, ObjectSpace},
    unit_digest::UnitDigest,
};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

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
    fn erase_retirement_windows(&self) -> Option<rtdb_erase_ledger::retirement::Windows>;

    fn retires_erase_ledger(&self) -> bool { self.erase_retirement_windows().is_some() }

    /// Deletes what the roots of `log`'s database retired that nothing current in its lineage still reaches, as of
    /// `head`, the head the writer's floor raise returned.
    async fn collect(
        &self, log: &rtdb_log::DatabaseLog, head: &logkeeper_contract::Versioned<logkeeper_contract::Head>,
    ) -> Result<()>;

    /// Runs the erase jobs `issuer`'s erase ledger owes, judged on `time`.
    async fn run_erasures(&self, time: &rtdb_log::KeeperTime, issuer: Uuid) -> Result<()>;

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
pub trait DomainReclaim: rtdb_maintenance::jobs::SuccessorSource {
    fn erase_retirement_windows(&self) -> Option<rtdb_erase_ledger::retirement::Windows> { None }

    fn retires_erase_ledger(&self) -> bool { self.erase_retirement_windows().is_some() }

    /// Deletes what `log`'s database's roots retired that nothing current in its lineage still reaches, as of `head`.
    async fn collect(
        &self, floor: &crate::parked_floor::ParkedFloor, log: &rtdb_log::DatabaseLog,
        head: &logkeeper_contract::Versioned<logkeeper_contract::Head>,
    ) -> Result<()>;

    /// Runs the erase jobs `issuer`'s erase ledger owes, judged on `time`.
    async fn run_erasures(&self, floor: &crate::parked_floor::ParkedFloor, time: &rtdb_log::KeeperTime, issuer: Uuid) -> Result<()>;

    /// `database`'s physical removal against its deadlines (SHARD-v2 §5.1 K11). A domain that runs no removal job keeps no
    /// standing, so every database of it is on track and none is throttled.
    fn erasure_behind(&self, database: Uuid) -> Arc<rtdb_catalog::ErasureBehind> {
        let _ = database;
        Arc::default()
    }

    /// [`WriterReclaim::dispose_ended`] over `floor`. A domain that disposes of no database leaves the disposal pending.
    async fn dispose_ended(
        &self, floor: &crate::parked_floor::ParkedFloor, pool: &rtdb_log::PoolLog, ended: rtdb_log::ended::LogEnded,
    ) -> Result<DisposalProgress> {
        let _ = (floor, pool, ended);
        Ok(DisposalProgress::Pending)
    }
}

/// Tuning parameters for one live cold-manifest erasure settlement pass.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ColdErasureConfig {
    /// Erase cut version through which cold manifests are being settled.
    pub target_erase_cut: Version,
    /// Maximum cumulative patched Row-Group share in basis points (`0..=10_000`; default 25%).
    pub max_patch_ratio_bps: u32,
    /// Parquet write options used when encoding redacted Row Groups.
    pub parquet_options: ParquetWriteOptions,
}

impl ColdErasureConfig {
    pub const fn for_cut(target_erase_cut: Version) -> Self {
        Self {
            target_erase_cut,
            max_patch_ratio_bps: DEFAULT_MAX_PATCH_RATIO_BPS,
            parquet_options: ParquetWriteOptions::indexed_cold(),
        }
    }
}

/// Outcome of running one live cold-manifest erasure settlement pass over a [`DbHead`].
#[derive(Clone, Debug)]
pub struct ColdErasureReport {
    /// Updated [`DbHead`] reflecting O(1) compartment retirements (`retire_compartment_runs`)
    /// and replaced cold manifest summaries (`replace_cold_manifest`).
    pub head: DbHead,
    /// Manifests already at or past `target_erase_cut`, skipped in O(1) with zero object-store reads.
    pub skipped_settled_manifests: usize,
    /// Pure single-compartment cold manifests retired in O(1) via two-region key retirement with
    /// zero S3 Parquet data rewrites.
    pub retired_compartment_manifests: Vec<ObjectKey>,
    /// Total cold Parquet bytes erased via O(1) compartment crypto-shredding without rewriting data.
    pub bytes_avoided_by_crypto_shred: u64,
    /// Erased compartments whose key retirement has not yet settled in both serving and recovery
    /// regions (fail-closed `AwaitKeyRetirement`; their manifests stay live until settled).
    pub awaiting_key_retirement: BTreeSet<UnitDigest>,
    /// Shared cold manifests replaced via [`DbHead::replace_cold_manifest`] after in-place
    /// Row-Group `PageView` redaction or clean settlement advancement.
    pub replaced_manifests: Vec<(TableRef, ObjectKey, ColdManifestSummary)>,
    /// Sealed `PageView` patch unit keys uploaded for shared Parquet Row-Group redaction.
    pub published_patches: Vec<ObjectKey>,
    /// Shared cold runs that fell back to [`rtdb_maintenance::unit_purge::ParquetPatchOutcome::FullRewrite`]
    /// and are enqueued for full-file erasure rewrite.
    pub enqueued_full_rewrites: Vec<ColdFullRewriteRequest>,
    /// Per-table cold erasure settlement verification on the resulting `head`.
    pub verification: BTreeMap<TableRef, ColdRetirementVerification>,
}

/// Projects `table`'s [`rtdb_catalog::ColdArchiveRoot`] from `head.cold_index()` into pure
/// Band-2 [`ColdManifestRef`] records for `rtdb-reclaim` settlement planning and verification.
pub fn cold_manifest_refs_for_table(head: &DbHead, table: &TableRef) -> Vec<ColdManifestRef> {
    head.cold_index()
        .get(table)
        .map(|archive| archive.manifests.iter().map(cold_manifest_ref).collect())
        .unwrap_or_default()
}

/// Executes one live cold-manifest physical erasure pass over `head.cold_index()`:
///
/// 1. Projects each table's summaries from `head.cold_index()` into [`ColdManifestRef`]s and
///    invokes [`plan_cold_erasure_settlement`] so already-settled manifests
///    (`erase_settled_through >= target_erase_cut`) are skipped in O(affected manifests) with
///    zero S3 reads.
/// 2. For pure single-compartment manifests whose compartment unit is in `closed_units`, invokes
///    [`CompartmentKeyScope::retire_compartment_key`] and confirms two-region retirement via
///    [`CompartmentKeyScope::is_compartment_key_retired_in_all_regions`], then calls
///    [`retire_shred_plan_compartments`] and [`DbHead::retire_compartment_runs`] to retire those
///    manifests in O(1) without rewriting any S3 Parquet data (failing closed to
///    `awaiting_key_retirement` whenever the recovery region has not yet acknowledged the tombstone).
/// 3. For shared multi-subject cold Parquet runs needing erasure, invokes
///    [`settle_cold_manifest_erasure`] (which calls
///    [`rtdb_maintenance::unit_purge::publish_parquet_row_group_patch`]), replacing the manifest
///    summary via [`DbHead::replace_cold_manifest`] on `Patched`/`Unchanged` outcomes and
///    enqueuing [`ColdFullRewriteRequest`]s whenever `FullRewrite` is required.
#[allow(clippy::too_many_arguments)]
pub async fn run_cold_erasure_settlement<E, P, M, R>(
    head: &DbHead,
    store: &UnitStore,
    memory: &Arc<MemoryBudget>,
    compartment_keys: &CompartmentKeyScope,
    closed_units: &BTreeSet<UnitDigest>,
    config: ColdErasureConfig,
    mut load_evidence: E,
    mut next_patch_key: P,
    mut next_manifest_key: M,
    mut redact_row_group: R,
) -> Result<ColdErasureReport>
where
    E: FnMut(&TableRef, &ColdRunEntry) -> Result<ColdRunPatchEvidence>,
    P: FnMut(&TableRef, &ColdRunEntry) -> Result<ObjectKey>,
    M: FnMut(&TableRef, &ObjectKey) -> Result<ObjectKey>,
    R: FnMut(&TableRef, &ColdRunEntry, u32, arrow_array::RecordBatch) -> Result<arrow_array::RecordBatch>,
{
    let mut current_head = head.clone();
    let tables: Vec<TableRef> = current_head.cold_index().tables().keys().cloned().collect();

    let mut candidate_compartments = BTreeSet::new();
    for table in &tables {
        if let Some(archive) = current_head.cold_archive(table) {
            for summary in &archive.manifests {
                if !summary.needs_erasure_settlement(config.target_erase_cut) {
                    continue;
                }
                if let Some(unit) = summary.compartment
                    && closed_units.contains(&unit)
                    && summary.max_through <= config.target_erase_cut
                {
                    candidate_compartments.insert(unit);
                }
            }
        }
    }

    let mut retired_in_all_regions = BTreeSet::new();
    let mut awaiting_key_retirement = BTreeSet::new();
    for unit in candidate_compartments {
        // Attempt two-region retirement; if the recovery region is temporarily out of reach this
        // tombstones the primary and returns an error, and the subsequent fail-closed settle check
        // keeps the compartment out of `retired_in_all_regions` until both regions hold the tombstone.
        let _ = compartment_keys.retire_compartment_key(unit).await;
        if compartment_keys.is_compartment_key_retired_in_all_regions(unit).await? {
            retired_in_all_regions.insert(unit);
        } else {
            awaiting_key_retirement.insert(unit);
        }
    }

    let mut skipped_settled_manifests = 0usize;
    let mut retired_compartment_manifests = Vec::new();
    let mut bytes_avoided_by_crypto_shred = 0u64;
    let mut replaced_manifests = Vec::new();
    let mut published_patches = Vec::new();
    let mut enqueued_full_rewrites = Vec::new();
    let mut verification = BTreeMap::new();

    for table in tables {
        let Some(archive) = current_head.cold_archive(&table).cloned() else {
            continue;
        };
        let refs: Vec<ColdManifestRef> = archive.manifests.iter().map(cold_manifest_ref).collect();
        let settlement = plan_cold_erasure_settlement(
            &refs,
            config.target_erase_cut,
            &retired_in_all_regions,
        );
        skipped_settled_manifests = skipped_settled_manifests.saturating_add(settlement.skipped_settled);

        let descriptors: Vec<ColdRunDescriptor> = archive
            .manifests
            .iter()
            .enumerate()
            .map(|(idx, summary)| {
                let obj = ObjectName {
                    space: ObjectSpace::from_bytes(
                        Sha256::digest(summary.manifest_key.as_str().as_bytes()).into(),
                    ),
                    seq: idx as u64,
                };
                match summary.compartment {
                    Some(unit) => {
                        ColdRunDescriptor::single_compartment(obj, CompartmentId::new(unit), summary.byte_len)
                    }
                    None => ColdRunDescriptor::shared(
                        obj,
                        summary.needs_erasure_settlement(config.target_erase_cut),
                        summary.byte_len,
                    ),
                }
            })
            .collect();
        let shred_plan = plan_compartment_shred(&descriptors, closed_units);

        if !shred_plan.crypto_shred.is_empty() {
            let trie_catalog = TrieCatalog::default().with_cold_archive(table.clone(), archive.clone())?;
            let (_updated_catalog, decisions) = retire_shred_plan_compartments(
                &trie_catalog,
                &table,
                &shred_plan,
                config.target_erase_cut,
                &retired_in_all_regions,
            );
            for (compartment, decision, _) in decisions {
                match decision {
                    CompartmentRetirementDecision::RetireManifests(_) => {
                        let (next_head, retirement) = current_head.retire_compartment_runs(
                            &table,
                            compartment.0,
                            config.target_erase_cut,
                        );
                        current_head = next_head;
                        for retired_summary in retirement.retired_manifests {
                            bytes_avoided_by_crypto_shred =
                                bytes_avoided_by_crypto_shred.saturating_add(retired_summary.byte_len);
                            retired_compartment_manifests.push(retired_summary.manifest_key);
                        }
                    }
                    CompartmentRetirementDecision::AwaitKeyRetirement => {
                        awaiting_key_retirement.insert(compartment.0);
                    }
                    CompartmentRetirementDecision::NothingToRetire => {}
                }
            }
        }

        for old_manifest_key in settlement.walk_manifests {
            // Pure single-compartment manifests whose key retirement is still settling across
            // regions stay untouched here so the next pass retires them in O(1) without rewriting data.
            let waiting_on_compartment_shred = archive.manifests.iter().any(|summary| {
                summary.manifest_key == old_manifest_key
                    && summary.compartment.is_some_and(|unit| {
                        closed_units.contains(&unit)
                            && summary.max_through <= config.target_erase_cut
                            && !retired_in_all_regions.contains(&unit)
                    })
            });
            if waiting_on_compartment_shred {
                continue;
            }

            let new_manifest_key = next_manifest_key(&table, &old_manifest_key)?;
            let outcome = settle_cold_manifest_erasure(
                store,
                memory,
                &table,
                &old_manifest_key,
                new_manifest_key,
                config.target_erase_cut,
                closed_units,
                &retired_in_all_regions,
                config.max_patch_ratio_bps,
                config.parquet_options,
                |entry| load_evidence(&table, entry),
                |entry| next_patch_key(&table, entry),
                |entry, rg, batch| redact_row_group(&table, entry, rg, batch),
            )
            .await?;

            published_patches.extend(outcome.published_patches);
            enqueued_full_rewrites.extend(outcome.full_rewrites);

            if outcome.manifest_emptied {
                if let Some(mut updated_archive) = current_head.cold_archive(&table).cloned() {
                    updated_archive.remove_summary(&old_manifest_key);
                    current_head = current_head.with_cold_archive(table.clone(), updated_archive)?;
                }
            } else if let Some((_manifest, new_summary)) = outcome.replacement {
                current_head =
                    current_head.replace_cold_manifest(&table, &old_manifest_key, new_summary.clone())?;
                replaced_manifests.push((table.clone(), old_manifest_key, new_summary));
            }
        }

        let updated_refs = cold_manifest_refs_for_table(&current_head, &table);
        verification.insert(
            table,
            verify_cold_erasure_settlement(&updated_refs, config.target_erase_cut),
        );
    }

    Ok(ColdErasureReport {
        head: current_head,
        skipped_settled_manifests,
        retired_compartment_manifests,
        bytes_avoided_by_crypto_shred,
        awaiting_key_retirement,
        replaced_manifests,
        published_patches,
        enqueued_full_rewrites,
        verification,
    })
}

/// Partitioned removal decisions for one cold-aware garbage-collection pass.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ColdGcDecisions {
    pub delete: Vec<ObjectKey>,
    pub keep: Vec<(ObjectKey, KeepReason)>,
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
    let mut loaded_objects = BTreeMap::<ObjectKey, BTreeSet<ObjectKey>>::new();

    for &(root, head) in root_heads {
        for manifest_key in head.cold_manifest_keys() {
            let objects = match loaded_objects.get(&manifest_key) {
                Some(cached) => cached.clone(),
                None => {
                    let manifest = read_cold_manifest(store, &manifest_key, memory).await?;
                    let referenced = manifest.referenced_objects();
                    loaded_objects.insert(manifest_key.clone(), referenced.clone());
                    referenced
                }
            };
            inventory.register_root_manifest(root, manifest_key, objects);
        }
    }

    for &(birth, head) in birth_heads {
        for manifest_key in head.cold_manifest_keys() {
            let objects = match loaded_objects.get(&manifest_key) {
                Some(cached) => cached.clone(),
                None => {
                    let manifest = read_cold_manifest(store, &manifest_key, memory).await?;
                    let referenced = manifest.referenced_objects();
                    loaded_objects.insert(manifest_key.clone(), referenced.clone());
                    referenced
                }
            };
            inventory.register_birth_manifest(birth, manifest_key, objects);
        }
    }

    Ok(inventory)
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
    roots: &RootSet,
    reach_evidence: &ReachEvidence,
    cold: &ColdManifestInventory,
    claims: &Claims,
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
    roots: &RootSet,
    reach_evidence: &ReachEvidence,
    cold: &ColdManifestInventory,
    claims: &Claims,
    ended: bool,
    readers: ReachReaders,
) -> Result<ColdGcDecisions> {
    let mut decisions = ColdGcDecisions::default();
    for key in candidates {
        match decide_cold_gc_removal(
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
        )? {
            RemovalDecision::Delete => decisions.delete.push(key.clone()),
            RemovalDecision::Keep(reason) => decisions.keep.push((key.clone(), reason)),
        }
    }
    Ok(decisions)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    use bytes::Bytes;
    use futures::future::BoxFuture;
    use keyhome::{Key32, MemoryKeyBucket, MemoryKms};
    use logkeeper_proto::{Bucket, Condition, Objects, RegisterError, Tag, Versioning};
    use rtdb_blob::memory::MemoryBlobStore;
    use rtdb_catalog::{ColdArchiveRoot, ColdManifest, UnitSet, publish::ForkEdge, put_cold_manifest};
    use rtdb_fold_persisted::{history::BirthRoot, meta::HeadLimits};
    use rtdb_format::{
        EventFile,
        batch::{EventBatch, copy_compaction_batch},
        event::{EventPositionLayout, StoredEvent, StoredOperation},
        parquet::{PARQUET_FILE, write_parquet_pages},
        table_keys::TrieKey,
        zone_map::{PageDirectoryZoneMaps, PageZoneMap, unit_bit},
    };
    use rtdb_keys::{
        keyrings::{LineageSecrets, PublicationKeyHome, UnitKeyrings},
        memory::ManualLeaseClock,
        names::LineageId,
    };
    use rtdb_maintenance::unit_purge::RewriteReason;
    use rtdb_reclaim::BirthReference;
    use rtdb_unit_store::{
        memory::{publisher, units_of},
        page_view::{PageView, PatchPage},
        unit_name::UnitName,
    };
    use rtdb_value::{
        calendar::CivilDate,
        coord::{Cut as Basis, Lsn, SpaceId, TimedCut},
        id::Iid,
        logical::{LogicalType, ScalarType},
        ordered::StructFields,
        position::TxId,
        time::{EventPosition, Interval},
        timestamp::Timestamp,
        value::Value,
    };

    use super::*;

    struct RecoveryRefusingBucket {
        inner: MemoryKeyBucket,
        refusing: AtomicBool,
    }

    impl Objects for RecoveryRefusingBucket {
        fn get<'a>(
            &'a self,
            path: &'a str,
        ) -> BoxFuture<'a, std::result::Result<Option<(Bytes, Tag)>, RegisterError>> {
            self.inner.get(path)
        }

        fn put_if<'a>(
            &'a self,
            path: &'a str,
            bytes: Bytes,
            condition: Condition,
        ) -> BoxFuture<'a, std::result::Result<Tag, RegisterError>> {
            if path.contains("/keyrings/") && self.refusing.load(Ordering::SeqCst) {
                return Box::pin(async { Err(RegisterError::Busy) });
            }
            self.inner.put_if(path, bytes, condition)
        }
    }

    impl Bucket for RecoveryRefusingBucket {
        fn name(&self) -> &str {
            self.inner.name()
        }

        fn versioning(&self) -> BoxFuture<'_, std::result::Result<Versioning, RegisterError>> {
            self.inner.versioning()
        }

        fn list<'a>(
            &'a self,
            prefix: &'a str,
        ) -> BoxFuture<'a, std::result::Result<Vec<String>, RegisterError>> {
            self.inner.list(prefix)
        }

        fn delete<'a>(
            &'a self,
            path: &'a str,
        ) -> BoxFuture<'a, std::result::Result<(), RegisterError>> {
            self.inner.delete(path)
        }
    }

    fn build_parquet_rg(
        memory: &Arc<MemoryBudget>,
        rg: u8,
        redact: bool,
    ) -> arrow_array::RecordBatch {
        let put_fields = StructFields::from([
            ("_id".into(), LogicalType::Scalar(ScalarType::I64)),
            ("secret".into(), LogicalType::Scalar(ScalarType::Utf8)),
        ]);
        let events: Vec<StoredEvent> = (0..16usize)
            .map(|idx| {
                let mut iid_bytes = [0u8; 16];
                iid_bytes[0] = rg;
                iid_bytes[15] = idx as u8;
                let operation = if redact {
                    StoredOperation::Redacted
                } else {
                    let text = format!(
                        "reclaim-rg{rg}-row{idx:03}-{:016x}-{:016x}",
                        (idx as u64).wrapping_mul(999_983),
                        (rg as u64 + 1).wrapping_mul(2_654_435_761),
                    );
                    StoredOperation::Put(StructFields::from([
                        ("_id".into(), Value::I64((rg as i64) * 100 + idx as i64)),
                        ("secret".into(), Value::Utf8(text)),
                    ]))
                };
                StoredEvent {
                    admission: None,
                    position: Some(EventPosition {
                        transaction: TxId((rg as i64) * 100 + idx as i64 + 1),
                        ordinal: 0,
                    }),
                    origin: None,
                    commit_position: 0,
                    entity_key: None,
                    iid: Iid(iid_bytes),
                    system_from: Timestamp(1_000 + idx as i64),
                    valid_time: Interval::ALL,
                    recency: Some(Timestamp(2_000)),
                    operation,
                }
            })
            .collect();
        copy_compaction_batch(
            &events,
            Some(put_fields),
            None,
            true,
            true,
            Some(EventPositionLayout::Positioned),
            memory,
        )
        .unwrap()
        .as_record_batch()
        .clone()
    }

    #[tokio::test]
    async fn live_cold_erasure_pass_executes_o1_compartment_retirement_pageview_patch_and_full_rewrite_fallback() {
        let clock = Arc::new(ManualLeaseClock::default());
        let serving = Arc::new(MemoryKeyBucket::new("serving"));
        let recovery = Arc::new(RecoveryRefusingBucket {
            inner: MemoryKeyBucket::new("recovery"),
            refusing: AtomicBool::new(false),
        });
        let home = Arc::new(
            PublicationKeyHome::open("reclaim-cold", serving.clone(), recovery.clone())
                .await
                .unwrap(),
        );
        let kms = Arc::new(MemoryKms::new(Key32::new([19; 32])));
        let lineages = Arc::new(LineageSecrets::with_clock(home, kms, clock.clone()));
        let keyrings = Arc::new(UnitKeyrings::with_clock(lineages, clock));

        let db_id = [7u8; 16];
        let lineage = LineageId(db_id);
        let leaf = MemoryBlobStore::new("reclaim-cold-units");
        let base_units = units_of(&leaf, Arc::clone(&keyrings));
        let store = publisher(&base_units, lineage);
        let memory = MemoryBudget::new(64 * 1024 * 1024);
        let table = TableRef::new("public", "ledger");
        let scope = CompartmentKeyScope::new(Arc::clone(&keyrings), lineage);

        // 1. Provision a compartment key for tenant_shred (simulating a compartment-clustered cold run).
        let tenant_shred = UnitDigest::of(b"tenant-shred");
        let comp_data_key = ObjectKey::new("tables/1/data/l02-r20240101-b01.parquet").unwrap();
        let comp_pub = scope.compartment_unit_keyring(tenant_shred);
        comp_pub.assign(&comp_data_key).await.unwrap();
        comp_pub.publish().await.unwrap();

        // 2. Write one 4-Row-Group shared Parquet cold run into the sealed unit store.
        let options = ParquetWriteOptions::indexed_cold();
        let batches = [
            build_parquet_rg(&memory, 0, false),
            build_parquet_rg(&memory, 1, false),
            build_parquet_rg(&memory, 2, false),
            build_parquet_rg(&memory, 3, false),
        ];
        let parquet_bytes = write_parquet_pages(batches[0].schema_ref(), batches.iter(), options).unwrap();
        let shared_data_key = ObjectKey::new("tables/1/data/l02-r20240102-b02.parquet").unwrap();
        let shared_unit = UnitName::new(shared_data_key.clone()).unwrap();
        store
            .put_unit(&shared_unit, &PARQUET_FILE, Bytes::from(parquet_bytes))
            .await
            .unwrap();

        let salt = [0x33; 32];
        let unit_rg1 = UnitDigest::of(&[1]);
        let bit_rg1 = unit_bit(&salt, &unit_rg1.0);
        let unit_rg2 = (2u8..=255)
            .map(|b| UnitDigest::of(&[b]))
            .find(|u| unit_bit(&salt, &u.0) != bit_rg1)
            .expect("distinct bloom bit for rg2");
        let bit_rg2 = unit_bit(&salt, &unit_rg2.0);
        let unit_other = (2u8..=255)
            .map(|b| UnitDigest::of(&[b]))
            .find(|u| (unit_bit(&salt, &u.0) & (bit_rg1 | bit_rg2)) == 0)
            .expect("disjoint bloom bit for other rgs");
        let zm_of = |u: &UnitDigest| PageZoneMap {
            label_bloom_or_bitset: 0,
            erasure_unit_bloom: unit_bit(&salt, &u.0),
            all_erased_before_epoch: None,
            min_valid_from: 0,
            max_valid_to: 100,
            flags: 0,
            single_unit_salted_tag: None,
        };
        let zms = PageDirectoryZoneMaps {
            zone_map_salt: salt,
            pages: vec![zm_of(&unit_other), zm_of(&unit_rg1), zm_of(&unit_rg2), zm_of(&unit_other)],
        };
        let shared_unit_set = UnitSet::of_units([unit_rg1, unit_rg2, unit_other]);

        let date = CivilDate::from_epoch_day(19_724).unwrap();
        // Settled manifest: intentionally NOT persisted in `store` so any spurious S3 read fails.
        let settled_manifest_key = ObjectKey::new("tables/1/cold/settled.rcm").unwrap();
        let settled_summary = ColdManifestSummary {
            manifest_key: settled_manifest_key.clone(),
            min_system_from: Timestamp(10),
            max_system_from: Timestamp(20),
            min_recency: Timestamp(10),
            max_recency: Timestamp(30),
            run_count: 1,
            byte_len: 8_192,
            erase_settled_through: Version(200),
            compartment: None,
            max_through: Version(10),
        };

        // Pure single-compartment manifest: also NEVER read/rewritten during O(1) crypto-shredding.
        let comp_manifest_key = ObjectKey::new("tables/1/cold/compartment-a.rcm").unwrap();
        let comp_summary = ColdManifestSummary {
            manifest_key: comp_manifest_key.clone(),
            min_system_from: Timestamp(100),
            max_system_from: Timestamp(200),
            min_recency: Timestamp(100),
            max_recency: Timestamp(300),
            run_count: 4,
            byte_len: 524_288,
            erase_settled_through: Version(0),
            compartment: Some(tenant_shred),
            max_through: Version(50),
        };

        // Shared multi-subject manifest backed by our real sealed 4-RG Parquet file.
        let shared_manifest_key = ObjectKey::new("tables/1/cold/shared-01.rcm").unwrap();
        let shared_entry = ColdRunEntry {
            trie_key: TrieKey::new(2, Some(date), Vec::new(), Version(60)).unwrap(),
            data_key: shared_data_key.clone(),
            meta_key: ObjectKey::new("tables/1/meta/l02-r20240102-b02.arrow").unwrap(),
            min_system_from: Timestamp(400),
            max_system_from: Timestamp(500),
            min_recency: Timestamp(400),
            max_recency: Timestamp(600),
            byte_len: 65_536,
            meta_byte_len: None,
            data_sha256: None,
            meta_sha256: None,
            first: Some(Version(51)),
            compartment_unit: None,
            page_view: None,
            erase_settled_through: Version(0),
            iids: None,
        };
        let shared_manifest = ColdManifest::new(vec![shared_entry]).unwrap();
        let shared_summary = put_cold_manifest(&store, shared_manifest_key.clone(), &shared_manifest)
            .await
            .unwrap();

        let mut archive = ColdArchiveRoot::default();
        archive.push_summary(settled_summary).unwrap();
        archive.push_summary(comp_summary).unwrap();
        archive.push_summary(shared_summary).unwrap();

        let head = DbHead::genesis(db_id)
            .advance(TimedCut { basis: Basis::new(db_id, 100), system_time: Timestamp(1_000) })
            .unwrap()
            .with_cold_archive(table.clone(), archive)
            .unwrap();

        let seq = AtomicU64::new(1);

        // Pass 1: Recovery region offline -> compartment retirement fails closed (AwaitKeyRetirement),
        // settled manifest skipped in O(1), and shared Parquet manifest patched via PageView + replace_cold_manifest.
        recovery.refusing.store(true, Ordering::SeqCst);
        let closed_pass1 = BTreeSet::from([tenant_shred, unit_rg1]);
        let report1 = run_cold_erasure_settlement(
            &head,
            &store,
            &memory,
            &scope,
            &closed_pass1,
            ColdErasureConfig::for_cut(Version(100)),
            |_table, _entry| {
                Ok(ColdRunPatchEvidence {
                    zone_maps: Some(zms.clone()),
                    unit_set: Some(shared_unit_set.clone()),
                })
            },
            |_table, _entry| {
                let n = seq.fetch_add(1, Ordering::Relaxed);
                ObjectKey::new(format!("tables/1/patches/p-{n:04}.pages")).map_err(Anomaly::from)
            },
            |_table, _old| {
                let n = seq.fetch_add(1, Ordering::Relaxed);
                ObjectKey::new(format!("tables/1/cold/m-next-{n:04}.rcm")).map_err(Anomaly::from)
            },
            |_table, _entry, rg, _orig| {
                assert_eq!(rg, 1);
                Ok(build_parquet_rg(&memory, 1, true))
            },
        )
        .await
        .unwrap();

        assert_eq!(report1.skipped_settled_manifests, 1);
        assert!(report1.retired_compartment_manifests.is_empty());
        assert_eq!(report1.awaiting_key_retirement, BTreeSet::from([tenant_shred]));
        assert!(report1.head.cold_manifest_keys().contains(&comp_manifest_key));
        assert_eq!(report1.published_patches.len(), 1);
        assert_eq!(report1.replaced_manifests.len(), 1);
        assert!(report1.enqueued_full_rewrites.is_empty());
        let patched_manifest_key = report1.replaced_manifests[0].2.manifest_key.clone();
        assert_eq!(report1.replaced_manifests[0].2.erase_settled_through, Version(100));
        assert!(report1.head.cold_manifest_keys().contains(&patched_manifest_key));
        assert!(!report1.head.cold_manifest_keys().contains(&shared_manifest_key));
        assert_eq!(
            report1.verification.get(&table),
            Some(&ColdRetirementVerification::Pending {
                unsettled_manifests: vec![comp_manifest_key.clone()],
            }),
        );

        // Verify the replaced manifest carries the PageView and reads back with RG 1 redacted.
        let persisted_patched = read_cold_manifest(&store, &patched_manifest_key, &memory)
            .await
            .unwrap();
        let view = persisted_patched.entries[0]
            .page_view
            .as_ref()
            .expect("patched ColdRunEntry must carry PageView");
        let composed = store.read_view(view).await.unwrap();
        let mut reader = EventFile::open(Arc::from(composed.as_ref())).unwrap();
        let rg1 = EventBatch::new(reader.read_page(1).unwrap()).unwrap();
        assert!(matches!(rg1.read_event(0).unwrap().operation, StoredOperation::Redacted));

        // Pass 2: Recovery region returns -> compartment key settles in both regions and compartment
        // manifest retires in O(1) with zero S3 data rewrites while the 2 settled manifests are skipped.
        recovery.refusing.store(false, Ordering::SeqCst);
        let report2 = run_cold_erasure_settlement(
            &report1.head,
            &store,
            &memory,
            &scope,
            &closed_pass1,
            ColdErasureConfig::for_cut(Version(100)),
            |_table, _entry| panic!("no shared manifests should be walked in pass 2"),
            |_table, _entry| panic!("no patch key should be allocated in pass 2"),
            |_table, _old| panic!("no manifest replacement should run in pass 2"),
            |_table, _entry, _rg, _orig| panic!("no Parquet redaction should run in pass 2"),
        )
        .await
        .unwrap();

        assert_eq!(report2.skipped_settled_manifests, 2);
        assert_eq!(report2.retired_compartment_manifests, vec![comp_manifest_key.clone()]);
        assert_eq!(report2.bytes_avoided_by_crypto_shred, 524_288);
        assert!(report2.awaiting_key_retirement.is_empty());
        assert!(!report2.head.cold_manifest_keys().contains(&comp_manifest_key));
        assert_eq!(
            report2.verification.get(&table),
            Some(&ColdRetirementVerification::Settled),
        );

        // Pass 3: Next erase cut closes unit_rg2 (cumulative 2/4 = 50% > 25%) -> FullRewrite fallback.
        let closed_pass3 = BTreeSet::from([unit_rg2]);
        let report3 = run_cold_erasure_settlement(
            &report2.head,
            &store,
            &memory,
            &scope,
            &closed_pass3,
            ColdErasureConfig::for_cut(Version(150)),
            |_table, entry| {
                if entry.data_key == shared_data_key {
                    Ok(ColdRunPatchEvidence {
                        zone_maps: Some(zms.clone()),
                        unit_set: Some(shared_unit_set.clone()),
                    })
                } else {
                    Ok(ColdRunPatchEvidence::default())
                }
            },
            |_table, _entry| {
                let n = seq.fetch_add(1, Ordering::Relaxed);
                ObjectKey::new(format!("tables/1/patches/p-{n:04}.pages")).map_err(Anomaly::from)
            },
            |_table, _old| {
                let n = seq.fetch_add(1, Ordering::Relaxed);
                ObjectKey::new(format!("tables/1/cold/m-next-{n:04}.rcm")).map_err(Anomaly::from)
            },
            |_table, _entry, _rg, _orig| panic!("ratio check short-circuits before redacting"),
        )
        .await
        .unwrap();

        assert_eq!(report3.enqueued_full_rewrites.len(), 1);
        assert_eq!(report3.enqueued_full_rewrites[0].data_key, shared_data_key);
        assert_eq!(
            report3.enqueued_full_rewrites[0].reason,
            RewriteReason::PatchRatioExceeded {
                patched_pages: 2,
                total_pages: 4,
                max_ratio_bps: DEFAULT_MAX_PATCH_RATIO_BPS,
            },
        );
        assert!(matches!(
            report3.verification.get(&table),
            Some(ColdRetirementVerification::Pending { .. }),
        ));
    }

    #[tokio::test]
    async fn cold_gc_pass_protects_cold_manifests_parquet_meta_and_patches_across_forks_and_fails_closed() {
        let store = rtdb_unit_store::memory::writer();
        let memory = MemoryBudget::new(16 * 1024 * 1024);
        let table = TableRef::new("public", "orders");
        let parent_bytes = [1u8; 16];
        let child_bytes = [2u8; 16];
        let parent_id = Uuid::from_bytes(parent_bytes);
        let child_id = Uuid::from_bytes(child_bytes);

        let date = CivilDate::from_epoch_day(19_724).unwrap();
        let parquet_data = ObjectKey::new("tables/1/data/l02-r20240101-b05.parquet").unwrap();
        let meta_arrow = ObjectKey::new("tables/1/meta/l02-r20240101-b05.arrow").unwrap();
        let patch_pages = ObjectKey::new("tables/1/patches/p-0001.pages").unwrap();
        let dead_parquet = ObjectKey::new("tables/1/data/l02-r20230101-b01.parquet").unwrap();
        let manifest_key = ObjectKey::new("tables/1/cold/m-fork.rcm").unwrap();

        let page_view = PageView::new(
            parquet_data.clone(),
            BTreeMap::from([(1u32, PatchPage { patch: patch_pages.clone(), page: 0 })]),
        )
        .unwrap();
        let entry = ColdRunEntry {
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
            page_view: Some(page_view),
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

        let edge = ForkEdge { predecessor: SpaceId([9; 32]), through: Lsn(5), evidence: [7; 32] };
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
        base.member_roots.insert(parent_id, BTreeSet::from([parent_root]));
        base.member_roots.insert(child_id, BTreeSet::from([child_root]));
        base.root_objects.insert(parent_root, BTreeSet::new());
        base.root_objects.insert(child_root, BTreeSet::new());
        base.birth_index_pages.insert(birth_root, BTreeSet::new());
        base.birth_historical_objects.insert(birth_root, BTreeSet::new());
        base.outgoing_births
            .insert(parent_id, vec![BirthReference { database: child_id, root: birth_root }]);
        base.incoming_birth
            .insert(child_id, BirthReference { database: parent_id, root: birth_root });

        for live in [&manifest_key, &parquet_data, &meta_arrow, &patch_pages] {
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

        let candidates = vec![
            manifest_key.clone(),
            parquet_data.clone(),
            meta_arrow.clone(),
            patch_pages.clone(),
            dead_parquet.clone(),
        ];
        let decisions = evaluate_cold_gc_candidates(
            parent_id,
            &candidates,
            Coverage::Known,
            None,
            &RootSet::default(),
            &base,
            &cold_inventory,
            &Claims::default(),
            false,
            ReachReaders::OtherThan(parent_id),
        )
        .unwrap();
        assert_eq!(decisions.delete, vec![dead_parquet.clone()]);
        assert_eq!(
            decisions.keep,
            vec![
                (manifest_key.clone(), KeepReason::ReachableBy(child_id)),
                (parquet_data, KeepReason::ReachableBy(child_id)),
                (meta_arrow, KeepReason::ReachableBy(child_id)),
                (patch_pages, KeepReason::ReachableBy(child_id)),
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
            &RootSet::default(),
            &base,
            &incomplete,
            &Claims::default(),
            false,
            ReachReaders::Any,
        )
        .unwrap_err();
        assert_eq!(err.code, crate::errors::ROOT_MISSING);
    }
}
