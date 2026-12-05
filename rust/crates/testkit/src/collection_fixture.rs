use std::{sync::Arc, time::Duration};

use logkeeper_contract::{Head, Versioned};
use rtdb_fold_persisted::{catalog::roots::FollowedSuccessors, pages::Successors, table_catalog::Limits};
use rtdb_keys::keyrings::UnitKeyrings;
use rtdb_unit_store::{ObjectStore, unit_store::UnitStore};
use rtdb_log::{DatabaseLog, WitnessSource};
use rtdb_store::directory::{Registers, log_ended::LogEnded};
use rtdb_types::{LineageSecrets, MemoryBudget, Result, Timestamp};
use uuid::Uuid;
use rtdb_writer::{Collection, DomainId, DomainOptions, DomainStorage};
use rtdb_erasure::ByReachability;

use crate::local_key_service::LocalKeyService;

#[derive(Clone)]
pub struct WriterCollectionStorage(DomainStorage);

impl WriterCollectionStorage {
    pub fn storage(&self) -> &DomainStorage {
        &self.0
    }

    pub async fn dispose(&self, ended: LogEnded) -> Result<()> {
        ByReachability.dispose(&self.0, ended).await
    }

    pub async fn collect(&self, log: &DatabaseLog, head: &Versioned<Head>, witnesses: Option<&Arc<dyn WitnessSource>>) -> Result<()> {
        match witnesses {
            Some(witnesses) => ByReachability.collect(&self.0.clone().with_collection_witnesses(witnesses.clone()), log, head).await,
            None => ByReachability.collect(&self.0, log, head).await,
        }
    }

    pub async fn run_erasures(&self, issuer: Uuid) -> Result<()> {
        ByReachability.run_erasures(&self.0, issuer).await
    }

    pub async fn discharge_custody_destroys(&self, db: Uuid) -> Result<Vec<[u8; 16]>> {
        ByReachability.discharge_custody_destroys(&self.0, db).await
    }

    pub fn followed_successors(&self, store: Arc<dyn ObjectStore>, units: UnitStore, db: Uuid) -> Arc<dyn FollowedSuccessors> {
        ByReachability.followed_successors(store, units, db)
    }

    pub fn successors_through(&self, store: Arc<dyn ObjectStore>, units: UnitStore, db: Uuid, chain: &[Uuid]) -> Arc<dyn Successors> {
        ByReachability.successors_through(store, units, db, chain)
    }
}

/// The real erasure passes over the objects and keys a writer unit test has opened.
pub fn collection_fixture(
    store: Arc<dyn ObjectStore>,
    keyrings: Arc<UnitKeyrings>,
    memory: Arc<MemoryBudget>,
    clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
    lineage_secrets: Arc<dyn LineageSecrets>,
    marks: Registers,
    witnesses: Arc<dyn WitnessSource>,
) -> WriterCollectionStorage {
    let options = DomainOptions {
        runtime_clock: &crate::TestHostClock,
        drift_micros: 5,
        limits: Limits { unpublished_bytes: 64 << 20, l0_files_per_table: 64 },
        fold_meta_limits: Default::default(),
        flush_max_age: Duration::ZERO,
        cache_bytes: 1 << 20,
        memory,
        buffer_bytes: 1 << 20,
        clock,
        disposal_pace: Duration::from_secs(60),
        artefact_kinds: vec![Arc::new(rtdb_maintenance::EntityHistoryArtefacts)],
        search_audit: Arc::new(rtdb_search::SearchRunAudit),
        read_cache: None,
        plaintext_cache: None,
        lineage_secrets,
        adapter_erasure: Arc::new(rtdb_erasure::OrderedAdapterErasure),
        erase_backlog: rtdb_writer::DEFAULT_ERASE_BACKLOG,
        erase_ledger_bytes: rtdb_writer::DEFAULT_ERASE_LEDGER_BYTES,
        erase_audit_pages: rtdb_writer::DEFAULT_ERASE_AUDIT_PAGES,
        adapter_receipt_retention: rtdb_writer::DEFAULT_ADAPTER_RECEIPT_RETENTION,
        erase_inflight: rtdb_fold_persisted::meta::erase_inflight::EraseInflight::DEFAULT,
    };
    WriterCollectionStorage(DomainStorage::new(
        DomainId::new("test").unwrap(), store, Arc::new(LocalKeyService::default()), keyrings, options,
        Arc::new(rtdb_erasure::ByReachability),
    ).unwrap().with_witnesses(witnesses).with_masking_marks(marks))
}
