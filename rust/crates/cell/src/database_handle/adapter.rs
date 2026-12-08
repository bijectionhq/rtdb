use std::sync::Arc;

use logkeeper_contract::Head;
use rtdb_log::log_error;
use rtdb_store::register::Db;

use crate::{databases::WriterDatabases, lifecycle::seats::Seats};
use {
    rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp},
    rtdb_tx::{adapter_request::{AdapterHandoff, AdapterReceipt, AdapterWriter, Submit, SubmitSeal}},
    {rtdb_value::coord::TimedCut as Cut, rtdb_log::writer_seal::WriterSeal,
}};

use super::DatabaseHandle;

/// The scope check of an adapter reader opened on a database this node does not write: the head it reads, the
/// `Standing` its annex commits, and the writer epoch it names.
pub(super) struct ReaderScope {
    seats: Arc<Seats>,
    db: Db,
}

impl ReaderScope {
    async fn check(&self, writer_epoch: u64, pool: Option<&str>) -> Result<()> {
        if pool.is_some_and(|pool| pool != self.seats.pool().as_str()) {
            return Err(Anomaly::new(AnomalyCategory::Forbidden, "rtdb.auth/workload-grant",
                "The workload grant names a different writer pool"));
        }
        let observed = self.seats.observe(self.db).await?.ok_or_else(|| Anomaly::gone("The database does not exist"))?;
        if matches!(observed.head.value, Head::End { cause: logkeeper_contract::EndCause::Split { .. }, .. }) {
            return Err(Anomaly::ended());
        }
        if matches!(observed.head.value, Head::End { .. }) {
            return Err(Anomaly::gone("The database has ended"));
        }
        let log = self.seats.pool_log().database(self.db.0);
        let control = rtdb_log::DatabaseLog::control_annex(&observed.head).map_err(log_error)?;
        crate::standing::Standing::decode(&control)?.require_reader_scope(&log.db, observed.writer_epoch, writer_epoch)
    }
}

/// Opens an adapter reader of `db_id` at its current head, with the scope check its reads run.
pub async fn open_adapter_reader(
    seats: &Arc<Seats>, databases: &dyn WriterDatabases, db_id: rtdb_value::coord::DatabaseId,
) -> Result<DatabaseHandle> {
    let db = Db(db_id.uuid());
    let log = seats.pool_log().database(db.0);
    let head = log.head().await.map_err(log_error)?;
    rtdb_log::checked_head(&log, &head.value)?;
    let control = rtdb_log::DatabaseLog::control_annex(&head).map_err(log_error)?;
    crate::standing::Standing::decode(&control)?.require_unquarantined(db)?;
    let storage = databases.storage();
    let buffers = storage.buffers();
    let database = storage.reader_at_head(log, head, buffers.object_store().as_ref(), None).await?;
    Ok(DatabaseHandle::open_with_reader(database, Some(ReaderScope { seats: Arc::clone(seats), db })))
}

impl DatabaseHandle {
    pub async fn adapter_writer(&self) -> Result<AdapterWriter> {
        self.writes.adapter_writer().await
    }

    pub async fn adapter_submit(
        &self, epoch: u64, principal: [u8; 32], submit: Submit, seal: SubmitSeal, grant: Option<rtdb_tx::adapter_request::SubmitGrant>,
    ) -> Result<(AdapterReceipt, Option<WriterSeal>)> {
        let (receipt, seal) = self.writes.adapter_submit(epoch, principal, submit, seal, grant).await?;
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

    /// The state of the erase recorded at the batch `erased`, read at `head`: purged once this database's erase job
    /// covered its position, with the evidence the job recorded, and otherwise owed by the purge target and the legal
    /// deadline.
    /// The erase's admission time and legal deadline are those its ledger entry recorded before the erase was
    /// acknowledged, never recomputed here; a batch with no ledger entry recorded no erase, and is not found.
    /// `held` is the count of `sys.held` copies the erase's batch made, where that batch is still retained.
    pub async fn erase_status(
        &self, erased: rtdb_value::coord::Cut, head: &super::read_capture::CapturedHead, held: Option<u64>,
    ) -> Result<crate::adapter_lifecycle::ErasureState> {
        use crate::adapter_lifecycle::ErasureState;
        let observed = head.cut().system_time;
        let site = self.writes.erase_site().await?;
        let position = erased.position();
        let Some(entry) = rtdb_fold_persisted::ledger::erase_ledger::written_entry(site.store.as_ref(), &site.domain, site.database, position).await? else {
            return Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb.adapter/unknown-erasure", "No erase is recorded at this position"));
        };
        let erased = Cut { basis: erased, system_time: entry.t_e };
        let (target, erase_by) = (rtdb_fold_core::erasure::purge_target(entry.t_e), entry.erase_by);
        let evidence = rtdb_erasure::progress::EraseProgressRecords::new(site.store.as_ref(), &site.domain)
            .evidence(site.database, position).await?;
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
        let reach = PurgeReach { issuer: site.database, position, databases: &databases, logged, held, backups: head.pins_before(erased.system_time), observed };
        Ok(ErasureState::Purged { erased, observed, target, erase_by, evidence: purge_evidence(&evidence, &reach) })
    }
}

/// What the status read found beside the erase job's records.
struct PurgeReach<'a> {
    issuer: uuid::Uuid,
    position: u64,
    /// The fork family the erase reached, the issuer first.
    databases: &'a [uuid::Uuid],
    /// The databases of the family whose log punctures are logged.
    logged: u64,
    held: Option<u64>,
    /// The pins live at the read that hold history from before the erase.
    backups: u64,
    /// The time of the read.
    observed: Timestamp,
}

/// The receipt evidence of a covered erase, from the job's records and the read. Every digest is domain-separated
/// and binds the issuer, the position and the sorted facts it counts.
fn purge_evidence(evidence: &rtdb_erasure::progress::EraseEvidence, reach: &PurgeReach<'_>) -> crate::adapter_lifecycle::PurgeEvidence {
    use crate::adapter_lifecycle::{PurgeEvidence, StoreSurface, SurfaceLine, SurfaceState};
    use sha2::{Digest, Sha256};
    let (issuer, position, logged) = (reach.issuer, reach.position, reach.logged);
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
    let log_done = logged == reach.databases.len() as u64;
    let objects_done = evidence.landings_judged();
    // A surface the job settled is dated by the keeper-witnessed time its passing audit recorded; the log, which each
    // database's writer punctures, by the read that found every puncture logged.
    let settled = evidence.settled.map(Timestamp);
    let line = |surface: StoreSurface, done: Option<SurfaceState>, deleted: u64, punctured: u64, at: Option<Timestamp>| {
        let (state, settled) = match done {
            Some(state) => (state, at),
            None => (SurfaceState::Pending, None),
        };
        let counts = [
            format!("{surface:?}").into_bytes(), deleted.to_be_bytes().to_vec(), punctured.to_be_bytes().to_vec(),
            settled.map_or_else(Vec::new, |at| at.0.to_be_bytes().to_vec()), audit.to_vec(),
        ];
        SurfaceLine { surface, state, deleted, punctured, digest: digest("surface", &mut counts.into_iter()), settled }
    };
    let surfaces = vec![
        line(StoreSurface::Pages, Some(SurfaceState::Deleted), evidence.patched, 0, settled),
        line(StoreSurface::Log, log_done.then_some(SurfaceState::Punctured), 0, logged, Some(reach.observed)),
        line(StoreSurface::Objects, objects_done.then_some(SurfaceState::Punctured), 0, evidence.punctured, settled),
        // Backups are pins on the database's own history: the page patch rewrote the files each kept from before the
        // erase, and the object punctures cover the superseded copies, so the line counts those pins and settles with
        // the objects.
        line(StoreSurface::Backups, objects_done.then_some(SurfaceState::Punctured), reach.backups, 0, settled),
        line(StoreSurface::Derived, Some(SurfaceState::Deleted), evidence.sketch_pages, 0, settled),
    ];
    let key_posture = digest("keys", &mut names(&evidence.landed).into_iter()
        .chain(std::iter::once(b"judged".to_vec()))
        .chain(names(&evidence.judged))
        .chain(std::iter::once(logged.to_be_bytes().to_vec())));
    PurgeEvidence { surfaces, key_posture, databases: reach.databases.to_vec(), held: reach.held, audit }
}
