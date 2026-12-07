use std::sync::Arc;

use logkeeper_contract::Head;
use rtdb_log::log_error;
use rtdb_store::register::Db;

use crate::{databases::WriterDatabases, lifecycle::CellLifecycle};
use {
    rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp},
    rtdb_tx::{adapter_request::{AdapterHandoff, AdapterReceipt, AdapterWriter, Submit, SubmitSeal}},
    {rtdb_value::coord::TimedCut as Cut, rtdb_log::writer_seal::WriterSeal,
}};

use super::DatabaseHandle;

pub(super) struct ReaderScope {
    cell: Arc<CellLifecycle>,
    db: Db,
}

impl ReaderScope {
    async fn check(&self, writer_epoch: u64, pool: Option<&str>) -> Result<()> {
        self.cell.check_adapter_reader_scope(self.db, writer_epoch, pool).await
    }
}

impl CellLifecycle {
    pub async fn open_adapter_reader(
        self: &Arc<Self>, databases: &dyn WriterDatabases, db_id: rtdb_value::coord::DatabaseId,
    ) -> Result<DatabaseHandle> {
        let db = Db(db_id.uuid());
        self.registers().control_records().require_clear_quarantine(self.cell(), db).await?;
        let log = self.db_log(db);
        let head = log.head().await.map_err(log_error)?;
        let storage = databases.storage();
        let buffers = storage.buffers();
        let database = storage.reader_at_head(log, head, buffers.object_store().as_ref(), None).await?;
        Ok(DatabaseHandle::open_with_reader(database, Some(ReaderScope { cell: Arc::clone(self), db })))
    }

    async fn check_adapter_reader_scope(&self, db: Db, writer_epoch: u64, pool: Option<&str>) -> Result<()> {
        if pool.is_some_and(|pool| pool != self.pool().as_str()) {
            return Err(Anomaly::new(AnomalyCategory::Forbidden, "rtdb.auth/workload-grant",
                "The workload grant names a different writer pool"));
        }
        let log = self.db_log(db);
        let (head, epoch) = log.head_with_epoch().await.map_err(log_error)?;
        if matches!(head.value, Head::End { cause: logkeeper_contract::EndCause::Split { .. }, .. }) {
            return Err(Anomaly::ended());
        }
        if matches!(head.value, Head::End { .. }) {
            return Err(Anomaly::gone("The database has ended"));
        }
        self.registers().control_records().require_clear_quarantine(self.cell(), db).await?;
        self.registers().control_records().suspension_admission(self.cell(), db).await?.require_scope(&log.db, epoch, writer_epoch)
    }
}

impl DatabaseHandle {
    pub async fn adapter_writer(&self) -> Result<AdapterWriter> {
        self.writes.adapter_writer().await
    }

    pub async fn adapter_submit(
        &self, epoch: u64, principal: [u8; 32], submit: Submit, seal: SubmitSeal, grant_expiry: Option<Timestamp>,
    ) -> Result<(AdapterReceipt, Option<WriterSeal>)> {
        let (receipt, seal) = self.writes.adapter_submit(epoch, principal, submit, seal, grant_expiry).await?;
        Ok((AdapterReceipt {
            basis: receipt.basis, system_time: receipt.system_time, adapter: receipt.adapter,
        }, seal))
    }

    pub async fn adapter_handoff(&self, from_epoch: Option<u64>) -> Result<AdapterHandoff> {
        self.writes.adapter_handoff(from_epoch).await
    }

    pub async fn adapter_tip_seal(&self) -> Result<Option<WriterSeal>> {
        self.writes.adapter_tip_seal().await
    }

    pub async fn adapter_exact_seal(&self, position: u64) -> Result<Option<WriterSeal>> {
        self.writes.adapter_exact_seal(position).await
    }

    pub async fn adapter_frame_digest(&self, position: u64) -> Result<[u8; 32]> {
        self.writes.adapter_frame_digest(position).await
    }

    pub async fn adapter_cut_evidence(&self, position: u64) -> Result<Option<([u8; 32], WriterSeal)>> {
        self.writes.adapter_cut_evidence(position).await
    }

    pub async fn adapter_scope(&self, writer_epoch: u64, pool: Option<&str>) -> Result<()> {
        match &self.reader {
            Some(reader) => reader.check(writer_epoch, pool).await,
            None => self.writes.require_scope_in_pool(writer_epoch, pool).await,
        }
    }

    pub async fn hold_feed(&self, name: &str, after: u64, until: Timestamp) -> Result<Cut> {
        self.writes.hold_feed(name, after, until).await
    }

    /// The state of the erase recorded at `erased`: purged once this database's erase job covered its position, with
    /// the evidence the job recorded, and otherwise owed by the purge target and the legal bound from its commit time.
    /// `held` is the count of `sys.held` copies the erase's batch made, where that batch is still retained.
    pub async fn erase_status(&self, erased: Cut, observed: Timestamp, held: Option<u64>) -> Result<crate::lifecycle::ErasureState> {
        use crate::lifecycle::ErasureState;
        let site = self.writes.erase_site().await?;
        let position = erased.basis.position();
        let evidence = rtdb_erasure::progress::EraseProgressRecords::new(site.store.as_ref(), &site.domain)
            .evidence(site.database, position).await?;
        let target = rtdb_fold_core::erasure::purge_target(erased.system_time);
        let erase_by = rtdb_fold_core::erasure::legal_erase_by(erased.system_time);
        if !evidence.covered.contains_key(&site.database) {
            return Ok(ErasureState::Pending { erased, target, erase_by });
        }
        let databases: Vec<uuid::Uuid> = std::iter::once(site.database)
            .chain(evidence.covered.keys().copied().filter(|db| *db != site.database))
            .collect();
        let mut logged = 0u64;
        for database in &databases {
            let unlogged = rtdb_fold_persisted::ledger::erase_ledger::unlogged_punctures(site.store.as_ref(), &site.domain, site.database, *database).await?;
            if !unlogged.contains(position) {
                logged += 1;
            }
        }
        Ok(ErasureState::Purged { erased, observed, target, erase_by, evidence: purge_evidence(site.database, position, &evidence, &databases, logged, held) })
    }
}

/// The receipt evidence of a covered erase, from the job's records alone. Every digest is domain-separated and binds
/// the issuer, the position and the sorted facts it counts.
fn purge_evidence(
    issuer: uuid::Uuid, position: u64, evidence: &rtdb_erasure::progress::EraseEvidence, databases: &[uuid::Uuid], logged: u64,
    held: Option<u64>,
) -> crate::lifecycle::PurgeEvidence {
    use crate::lifecycle::{PurgeEvidence, StoreSurface, SurfaceLine, SurfaceState};
    use sha2::{Digest, Sha256};
    let digest = |tag: &str, parts: &mut dyn Iterator<Item = Vec<u8>>| -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update(format!("rtdb.purge.{tag}.v1").as_bytes());
        hash.update(issuer.as_bytes());
        hash.update(position.to_be_bytes());
        for part in parts {
            hash.update((part.len() as u64).to_be_bytes());
            hash.update(part);
        }
        hash.finalize().into()
    };
    let names = |set: &std::collections::BTreeSet<String>| set.iter().map(|name| name.as_bytes().to_vec()).collect::<Vec<_>>();
    let audit = digest("audit", &mut names(&evidence.audited).into_iter());
    let log_done = logged == databases.len() as u64;
    let objects_done = evidence.landings_judged();
    let line = |surface: StoreSurface, state: SurfaceState, deleted: u64, punctured: u64| {
        let counts = [format!("{surface:?}").into_bytes(), deleted.to_be_bytes().to_vec(), punctured.to_be_bytes().to_vec(), audit.to_vec()];
        SurfaceLine { surface, state, deleted, punctured, digest: digest("surface", &mut counts.into_iter()) }
    };
    let surfaces = vec![
        line(StoreSurface::Pages, SurfaceState::Deleted, evidence.patched, 0),
        line(StoreSurface::Log, if log_done { SurfaceState::Punctured } else { SurfaceState::Pending }, 0, logged),
        line(StoreSurface::Objects, if objects_done { SurfaceState::Punctured } else { SurfaceState::Pending }, 0, evidence.punctured),
        // Backups copy objects under the same keys: the object punctures cover them, and the job records no count of
        // its own for them.
        line(StoreSurface::Backups, if objects_done { SurfaceState::Punctured } else { SurfaceState::Pending }, 0, 0),
        line(StoreSurface::Derived, SurfaceState::Deleted, evidence.sketch_pages, 0),
    ];
    let key_posture = digest("keys", &mut names(&evidence.landed).into_iter()
        .chain(std::iter::once(b"judged".to_vec()))
        .chain(names(&evidence.judged))
        .chain(std::iter::once(logged.to_be_bytes().to_vec())));
    PurgeEvidence { surfaces, key_posture, databases: databases.to_vec(), held, audit }
}
