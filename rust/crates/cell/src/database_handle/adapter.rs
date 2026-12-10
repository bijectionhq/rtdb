use logkeeper_contract::{Head, Refusal};
use rtdb_log::{DatabaseLog, PoolLog, log_error};
use rtdb_typed::index::generation::RouterRetirement;
use rtdb_store::register::{Db, Pool};
use rtdb_writer::DatabaseOpener;

use {
    rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp},
    rtdb_tx::{adapter_request::{AdapterHandoff, AdapterReceipt, AdapterWriter, Submit, SubmitSeal}},
    {rtdb_value::coord::TimedCut as Cut, rtdb_log::writer_seal::WriterSeal,
}};

use super::DatabaseHandle;

/// The scope check of a followed reader of a database the reading process does not write: the pool the caller's
/// capability names, the head the database's own log reads now, the `Standing` its annex commits, and the writer epoch
/// it names. It reads only the database's log, never a seat, so a node and a follower check alike.
pub(super) struct ReaderScope {
    pool: Pool,
    log: DatabaseLog,
}

impl ReaderScope {
    async fn check(&self, writer_epoch: u64, pool: Option<&str>) -> Result<()> {
        if pool.is_some_and(|pool| pool != self.pool.as_str()) {
            return Err(Anomaly::from_code(rtdb_writer::errors::WORKLOAD_GRANT, "The workload grant names a different writer pool"));
        }
        let observed = match self.log.observe_head().await {
            Ok(observed) => observed,
            Err(Refusal::NotFound) => return Err(Anomaly::gone("The database does not exist")),
            Err(error) => return Err(log_error(error)),
        };
        rtdb_log::checked_head(&self.log, &observed.head.value)?;
        if matches!(observed.head.value, Head::End { cause: logkeeper_contract::EndCause::Split { .. }, .. }) {
            return Err(Anomaly::ended());
        }
        if matches!(observed.head.value, Head::End { .. }) {
            return Err(Anomaly::gone("The database has ended"));
        }
        let control = rtdb_log::DatabaseLog::control_annex(&observed.head).map_err(log_error)?;
        crate::standing::Standing::decode(&control)?.require_reader_scope(&self.log.db, observed.writer_epoch, writer_epoch)
    }
}

/// Follows `db_id` of `pool` for adapter reads from its current head in `log`, opened through `opener`, with the scope
/// check its reads run.
pub async fn open_adapter_reader(
    pool: &Pool, log: &PoolLog, opener: &DatabaseOpener, db_id: rtdb_value::coord::DatabaseId,
) -> Result<DatabaseHandle> {
    let db = Db(db_id.uuid());
    let read = log.database(db.0);
    let head = read.head().await.map_err(log_error)?;
    rtdb_log::checked_head(&read, &head.value)?;
    let control = rtdb_log::DatabaseLog::control_annex(&head).map_err(log_error)?;
    crate::standing::Standing::decode(&control)?.require_unquarantined(db)?;
    let buffers = opener.buffers();
    let database = opener.reader_at_head(read, head, buffers.object_store().as_ref(), None).await?;
    DatabaseHandle::followed(std::sync::Arc::new(database), Some(ReaderScope { pool: pool.clone(), log: log.database(db.0) })).await
}

impl DatabaseHandle {
    pub async fn adapter_writer(&self) -> Result<AdapterWriter> {
        self.writes.adapter_writer().await
    }

    pub async fn adapter_submit(
        &self, epoch: u64, principal: [u8; 32], submit: Submit, seal: SubmitSeal,
        grant: Option<rtdb_tx::adapter_request::SubmitGrant>, visibility: rtdb_value::labels::DecisionVisibility,
    ) -> Result<(AdapterReceipt, Option<rtdb_log::sealed_frame::SealedFrame>)> {
        let (receipt, seal) = self.writes.adapter_submit(epoch, principal, submit, seal, grant, visibility).await?;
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

    pub async fn adapter_cut_evidence(&self, position: u64) -> Result<Option<rtdb_log::sealed_frame::SealedFrame>> {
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

    /// Raises the database's history floor to the batch at `requested`, clamped below what still reads it
    /// (spec/history.allium `RaiseFloor`).
    pub async fn raise_floor(&self, requested: u64) -> Result<rtdb_writer::FloorRaise> {
        self.writes.raise_floor(requested).await
    }

    /// The state of the erase recorded at the batch `erased`, read at `head`: purged once this database's erase job
    /// covered its position and found the recovery region's copy of every keyring it punctured holding the punctures,
    /// with the evidence the job recorded, and otherwise owed by the purge target and the legal deadline. The serving
    /// region's punctures alone are not a purge: until every regional copy is gone the erase is pending, and overdue
    /// past its deadline (round 28 G4).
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
            return Err(Anomaly::from_code(crate::errors::UNKNOWN_ERASURE, "No erase is recorded at this position"));
        };
        let erased = Cut { basis: erased, system_time: entry.t_e };
        let (target, erase_by) = (rtdb_fold_core::erasure::purge_target(entry.t_e), entry.erase_by);
        // An erase by unit this database issued reaches every other live member of its fork family through that
        // member's own resolution: the family has masked it once every one resolved it in its own log.
        let family = if !entry.units.is_empty() && entry.resolves.is_empty() { rtdb_fold_persisted::ledger::erase_ledger::family_resolutions(site.store.as_ref(), &site.domain, site.database, position).await? } else { Vec::new() };
        let family_masked = family.iter().all(|(_, resolved)| resolved.is_some());
        let evidence = rtdb_erasure::progress::EraseProgressRecords::new(site.store.as_ref(), &site.domain)
            .evidence(site.database, position).await?;
        // A database of shards holds rows of its own in each shard's database, which its erase job covers like any other
        // database's: the erase is purged for it only once every shard's purge is done (SHARD-v2 R5c).
        let shards = entry.shards();
        if !evidence.covered.contains_key(&site.database) || !evidence.recovery_settled()
            || shards.iter().any(|shard| !evidence.covered.contains_key(shard))
        {
            return Ok(ErasureState::Pending { erased, target, erase_by, family_masked });
        }
        let Some(mut routers) = retired_routers(&site, site.database, position, &entry, &evidence).await? else {
            return Ok(ErasureState::Pending { erased, target, erase_by, family_masked });
        };
        let mut databases: Vec<uuid::Uuid> = std::iter::once(site.database)
            .chain(evidence.covered.keys().copied().filter(|db| *db != site.database))
            .collect();
        let mut logged = 0u64;
        for database in &databases {
            let unlogged = rtdb_fold_persisted::ledger::erase_ledger::unlogged_punctures(site.store.as_ref(), &site.domain, site.database, *database).await?;
            if !unlogged.contains(position) {
                logged += 1;
            }
        }
        // The erase is purged only once every member's resolution is purged in turn, its log puncture logged, and every
        // such member is a database the receipt names.
        let mut kept_totals = evidence.kept_totals.clone();
        kept_totals.extend(entry.kept_totals);
        let Some(members) = family_purged(&site, &family, &mut routers, &mut kept_totals).await? else {
            return Ok(ErasureState::Pending { erased, target, erase_by, family_masked });
        };
        logged += members.iter().filter(|(_, logged)| *logged).count() as u64;
        for (member, _) in members {
            if !databases.contains(&member) { databases.push(member); }
        }
        let reach = PurgeReach {
            issuer: site.database, position, databases: &databases, logged, held, backups: head.pins_before(erased.system_time),
            observed, routers: &routers, kept_totals,
        };
        Ok(ErasureState::Purged { erased, observed, target, erase_by, evidence: purge_evidence(&evidence, reach) })
    }
}

/// Each member of `family`, with whether its log carries the puncture of its resolution, once every one resolved the
/// erase and its own erase job purged that resolution in every region; `None` while one has not.
async fn family_purged(
    site: &rtdb_writer::EraseSite, family: &[(uuid::Uuid, Option<u64>)], routers: &mut std::collections::BTreeSet<RouterRetirement>,
    kept_totals: &mut std::collections::BTreeSet<rtdb_typed::index::kept_total::KeptTotalIdentity>,
) -> Result<Option<Vec<(uuid::Uuid, bool)>>> {
    let store = site.store.as_ref();
    let mut members = Vec::new();
    for (member, resolved) in family {
        let Some(at) = *resolved else { return Ok(None) };
        let evidence = rtdb_erasure::progress::EraseProgressRecords::new(store, &site.domain).evidence(*member, at).await?;
        // The member's resolution reached every shard's database too (SHARD-v2 R5c): it is purged once each is.
        let Some(entry) = rtdb_fold_persisted::ledger::erase_ledger::written_entry(store, &site.domain, *member, at).await? else {
            return Ok(None);
        };
        let shards = entry.shards();
        if !evidence.covered.contains_key(member) || !evidence.recovery_settled()
            || shards.iter().any(|shard| !evidence.covered.contains_key(shard))
        {
            return Ok(None);
        }
        let Some(retired) = retired_routers(site, *member, at, &entry, &evidence).await? else { return Ok(None) };
        routers.extend(retired);
        kept_totals.extend(evidence.kept_totals);
        kept_totals.extend(entry.kept_totals.iter().cloned());
        let logged = !rtdb_fold_persisted::ledger::erase_ledger::unlogged_punctures(store, &site.domain, *member, *member).await?.contains(at);
        members.push((*member, logged));
        for shard in shards {
            let logged = !rtdb_fold_persisted::ledger::erase_ledger::unlogged_punctures(store, &site.domain, *member, shard).await?.contains(at);
            members.push((shard, logged));
        }
    }
    Ok(Some(members))
}

async fn retired_routers(
    site: &rtdb_writer::EraseSite, issuer: uuid::Uuid, position: u64,
    entry: &rtdb_fold_persisted::ledger::erase_ledger::Entry, evidence: &rtdb_erasure::progress::EraseEvidence,
) -> Result<Option<std::collections::BTreeSet<RouterRetirement>>> {
    let models = rtdb_tx::typed::routers::router_models_table();
    if !entry.tables.iter().any(|(table, _)| *table == models) { return Ok(Some(Default::default())); }
    let (_, subjects) = rtdb_fold_persisted::ledger::erase_ledger::subjects(site.store.as_ref(), &site.domain, issuer, position).await?;
    let models = subjects.reach(&models).unwrap_or_default();
    // Every shard database that held a copy retires it: the purge waits on each, not on the first to report (SHARD-v2).
    let members: std::collections::BTreeSet<[u8; 16]> = std::iter::once(*issuer.as_bytes()).chain(entry.shards.iter().copied()).collect();
    Ok(evidence.retired_routers(&members, rtdb_value::coord::Version(position), models.into_keys()))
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
    routers: &'a std::collections::BTreeSet<RouterRetirement>,
    kept_totals: std::collections::BTreeSet<rtdb_typed::index::kept_total::KeptTotalIdentity>,
}

/// The receipt evidence of a covered erase, from the job's records and the read. Every digest is domain-separated
/// and binds the issuer, the position and the sorted facts it counts.
fn purge_evidence(evidence: &rtdb_erasure::progress::EraseEvidence, reach: PurgeReach<'_>) -> crate::adapter_lifecycle::PurgeEvidence {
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
    let mut surfaces = vec![
        line(StoreSurface::Pages, Some(SurfaceState::Deleted), evidence.patched, 0, settled),
        line(StoreSurface::Log, log_done.then_some(SurfaceState::Punctured), 0, logged, Some(reach.observed)),
        line(StoreSurface::Objects, objects_done.then_some(SurfaceState::Punctured), 0, evidence.punctured, settled),
        // Backups are pins on the database's own history: the page patch rewrote the files each kept from before the
        // erase, and the object punctures cover the superseded copies, so the line counts those pins and settles with
        // the objects.
        line(StoreSurface::Backups, objects_done.then_some(SurfaceState::Punctured), reach.backups, 0, settled),
        line(StoreSurface::Derived, Some(SurfaceState::Deleted), evidence.sketch_pages, 0, settled),
        // The page patch rewrites each index section an erased version's entries reached, its replaced copy punctured
        // with the data; the head's sections hide them under the erase mask from the erase cut, which the log line dates.
        line(StoreSurface::IndexSections, Some(SurfaceState::Deleted), evidence.index_sections, 0, settled),
        line(StoreSurface::IndexHead, Some(SurfaceState::Deleted), 0, 0, Some(reach.observed)),
    ];
    if !reach.routers.is_empty() {
        let mut routers = line(StoreSurface::IndexRouters, Some(SurfaceState::Deleted), reach.routers.len() as u64, 0, Some(reach.observed));
        routers.digest = digest("index-routers", &mut std::iter::once(routers.digest.to_vec()).chain(reach.routers.iter().map(|retirement| {
            [retirement.database.as_slice(), retirement.model.as_bytes(), &retirement.retired_at.0.to_be_bytes()].concat()
        })));
        surfaces.push(routers);
    }
    // The key posture binds both regions: the serving region's landings and their judgement, and the keyring set
    // whose recovery-region copies the job found holding the punctures.
    let key_posture = digest("keys", &mut names(&evidence.landed).into_iter()
        .chain(std::iter::once(b"judged".to_vec()))
        .chain(names(&evidence.judged))
        .chain(std::iter::once(logged.to_be_bytes().to_vec()))
        .chain(std::iter::once(b"recovery".to_vec()))
        .chain(std::iter::once(evidence.keyrings_digest().to_vec())));
    PurgeEvidence {
        surfaces, key_posture, databases: reach.databases.to_vec(), held: reach.held, audit, kept_totals: reach.kept_totals,
    }
}
