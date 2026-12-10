//! Node-side [`DueExecutor`] bridging [`DueRunner`](super::DueRunner) to [`LifecycleActs`],
//! [`PoolLog`], [`Registers`], Pass F's passive source probe/lease-release port, and node-level
//! pool maintenance work (Pass C §1.5, §3.3, T11, T11a, T34, T39a, X7-r', X12, Amendment 7).

use std::sync::Arc;

use async_trait::async_trait;
use logkeeper_contract::{EndCause, Head, KeeperId, KeyDigest, Member, Refusal, SegmentId, WriteError};
use rtdb_effects::WallClock;
use rtdb_format::log_record::shard::ShardId;
use rtdb_log::{KeeperTime, PoolLog, log_error, write_error};
use rtdb_log::ended::LogEnded;
use rtdb_store::fork_upload::staging::{ForkStagingPhase, staging_pending};
use rtdb_store::register::{Cell, Db, Millis, Pool};
use rtdb_value::error::{Anomaly, ConflictKind, IncorrectKind, Kind, NotFoundKind, Result};
use uuid::Uuid;

use super::{
    DueExecutor, Disposal, FireOutcome, RegisterDisposal, HeadFireState, LeaseReleaseOutcome, SourceProbeOutcome, UpstreamOutage,
    row_deadlines,
};
use crate::agent::disposal::DisposalRunner;
use crate::databases::WriterDatabases;
use rtdb_writer::reclaim::DomainReclaim as _;
use rtdb_shard::WriterShards as _;
use crate::decide::{Outcome, Place};
use crate::due::{AppDue, DuePurpose, DueTarget, PendingRelease, RowDeadlineDue, SourceDemand};
use crate::due_queue::SegmentSubject;
use crate::lifecycle::acts::LifecycleActs;
use crate::lifecycle::seats::SeatKind;
use crate::registers::Registers;
use crate::residency::TenancyState;
use crate::standing::{Service, Standing, TerminalDecision};
use rtdb_log::time::fresh_nonce;

/// Passive source-kind probe and lease-release port injected by the process root (`rtdb-source`'s
/// `SourceKinds` / `LeaseRelease`), keeping `rtdb-cell` decoupled from `rtdb-source` (Pass C §3.3,
/// Pass F X7-r', X12'''').
///
/// Neither method reads a database head: `DueRunner` enforces the `End{Dropped}` head gate on
/// `Release::AtEnd` before handing bare [`PendingRelease`] to `release_lease`, and probes read no
/// head (X12).
#[async_trait]
pub trait SourceDuePort: Send + Sync {
    async fn probe_source(
        &self,
        demand: &SourceDemand,
    ) -> std::result::Result<SourceProbeOutcome, UpstreamOutage>;

    async fn release_lease(
        &self,
        pending: &PendingRelease,
    ) -> std::result::Result<LeaseReleaseOutcome, String>;
}

/// Passive [`SourceDuePort`] for nodes without any installed source kinds (Pass F M7 / X12'''').
///
/// Matches `SourceKinds`: an uninstalled kind answers `Pending` on probe so placement surfaces
/// `KindNotInstalled`, and refuses lease release as unavailable so the item retries under backoff.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoSourceDuePort;

#[async_trait]
impl SourceDuePort for NoSourceDuePort {
    async fn probe_source(
        &self,
        _demand: &SourceDemand,
    ) -> std::result::Result<SourceProbeOutcome, UpstreamOutage> {
        Ok(SourceProbeOutcome::Pending)
    }

    async fn release_lease(
        &self,
        pending: &PendingRelease,
    ) -> std::result::Result<LeaseReleaseOutcome, String> {
        Err(format!("No source kinds installed to release {} lease generation {}", pending.kind, pending.lease.generation))
    }
}

/// The database whose head holds a row deadline's slot, resolved when the due fires (SHARD-v2 R4, R12).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DeadlineHolder {
    pub database: Db,
    /// The row's place moved to this database's shard after a shard armed the deadline, so its slot moved with the place
    /// (SHARD-v1 V8): a slot this database lacks is a fault, never a quiet end.
    pub moved: bool,
}

impl DeadlineHolder {
    /// A slot held where it was armed: no move since.
    pub fn at(database: Db) -> Self { Self { database, moved: false } }
}

/// Narrow passive port for pool-level storage, disposal, reclaim and segment-fencing work invoked
/// by [`NodeDueExecutor`].
#[async_trait]
pub trait PoolDueWork: Send + Sync {
    /// Pool-level erase job (`Collector::run_erasures`), waking no database.
    async fn erase(&self, db: Db) -> Result<()>;
    /// Drives the ordered resolution of one marked erase in its live family.
    async fn resolve_family(&self, issuer: Db, position: u64) -> Result<()>;
    /// Pool-level file collection pass, driving any writer work an explicit history raise still owes.
    async fn collect(&self, db: Db) -> Result<rtdb_erasure::Collected>;
    /// Pool-level disposal of a checked dropped `End` head. Returns `Some(next_at_ms)` if work remains.
    async fn dispose(&self, ended: LogEnded) -> Result<Option<Millis>>;
    /// Erasure verification reclaim pass on the writer currently held by this node.
    async fn reclaim(&self, db: Db) -> Result<()>;
    /// Closes an abandoned fork edge `parent -> child` from the parent's lineage manifest alone.
    async fn close_fork_edge(&self, parent: Db, child: Db) -> Result<()>;
    /// Drains and settles an abandoned fork staging attempt (T9a).
    async fn collect_fork_staging(&self, child: Db, attempt: Uuid) -> Result<()>;
    /// Fences `segment` for `db` (`orphan == true` skips own live writer and settles on `NotSilent`).
    /// Returns `Ok(true)` when the segment was fenced and `db`'s head still names it.
    async fn fence_segment(&self, db: Db, segment: &[u8], orphan: bool) -> Result<bool>;
    /// The database whose head holds the slot of the row deadline `row` of `home`, resolved now (SHARD-v2 R4, R11, R12).
    ///
    /// The arming target is a hint, including a due armed when home held every place. A split, merge or seat
    /// transfer can change where that due's slot lives while the invitation remains home's.
    async fn deadline_holder(&self, home: Db, row: &RowDeadlineDue) -> Result<DeadlineHolder>;
    /// Delivers successful source release evidence to an already seated writer.
    async fn record_source_lease_release(&self, db: Db, generation: u64) -> Result<()>;
    /// Runs an application-contributed [`AppDue`] entry.
    async fn run_app_due(&self, _db: Db, _app: &AppDue) -> Result<FireOutcome> {
        Ok(FireOutcome::Done)
    }
}

/// Encoded subject payload carried by [`DuePurpose::Fence`] and [`DuePurpose::Orphan`].
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SegmentDuePayload {
    pub segment_id: u128,
    pub subject: SegmentSubject,
}

/// Production [`PoolDueWork`] wired over node storage, [`DisposalRunner`], [`PoolLog`], and [`LifecycleActs`].
pub struct NodePoolDueWork {
    cell: Cell,
    pool: Pool,
    me: KeyDigest,
    registers: Registers,
    log: PoolLog,
    databases: Arc<dyn WriterDatabases>,
    disposal: DisposalRunner,
    acts: Arc<LifecycleActs>,
    family_peers: Option<Arc<crate::agent::mover::Mover>>,
}

/// The pool's fired-index check resolves a row's slot by the same placement owner a fire does (SHARD-v2 R4, R12).
#[async_trait]
impl crate::head_access::DeadlineOwners for NodePoolDueWork {
    async fn deadline_database(&self, home: Db, table: &rtdb_value::id::TableRef, row_key: &[u8]) -> Result<Option<Db>> {
        Ok(self.current_deadline_owner(home, table, row_key).await?.map(|(_, database)| database))
    }
}

impl NodePoolDueWork {
    /// Resolve from the seated writer where it is held here, or read the placement from the witnessed home log.
    async fn current_deadline_owner(
        &self, home: Db, table: &rtdb_value::id::TableRef, row_key: &[u8],
    ) -> Result<Option<(ShardId, Db)>> {
        if let Some(seated) = self.acts.residency().get(home).and_then(|tenancy| tenancy.held()) {
            return match seated.seat.writer().shard_reads().await? {
                Some(reads) => {
                    let owner = reads.deadline_owner(home.0, table, row_key)?;
                    Ok(Some((owner.shard, Db(owner.database))))
                }
                None => Ok(Some((ShardId::HOME, home))),
            };
        }

        let log = self.log.database(home.0);
        let observed = match log.head().await {
            Ok(observed) => observed,
            Err(Refusal::NotFound) => return Ok(None),
            Err(error) => return Err(log_error(error)),
        };
        if matches!(&observed.value, Head::Cold(_) | Head::End { .. }) {
            // Parking merges all shards into home; a terminal home has no live slots.
            return Ok(Some((ShardId::HOME, home)));
        }
        let opener = self.databases.opener();
        let buffers = opener.buffers();
        let writer = opener.reader_at_head(log, observed, buffers.object_store().as_ref(), None).await?;
        let head = rtdb_database::DatabaseHandle::open(Arc::new(writer)).current_head().await?;
        Ok(Some(crate::head_access::deadline_owner_at_head(&head, home.0, table, row_key)?))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new(
        wall: Arc<dyn WallClock>,
        cell: Cell,
        pool: Pool,
        me: KeyDigest,
        registers: Registers,
        log: PoolLog,
        databases: Arc<dyn WriterDatabases>,
        acts: Arc<LifecycleActs>,
    ) -> Self {
        let disposal = DisposalRunner::new(
            wall,
            cell.clone(),
            pool.clone(),
            registers.clone(),
            log.clone(),
            Arc::clone(&databases),
        );
        Self { cell, pool, me, registers, log, databases, disposal, acts, family_peers: None }
    }

    pub(crate) fn with_family_peers(mut self, peers: Arc<crate::agent::mover::Mover>) -> Self {
        self.family_peers = Some(peers);
        self
    }

    /// Checks the durable erase intent before allowing a peer's request to take a member's turn.
    pub(crate) async fn resolve_family_member(&self, member: Db, issuer: Db, position: u64) -> Result<()> {
        use rtdb_fold_persisted::ledger::erase_ledger;
        let opener = self.databases.opener();
        let store = opener.store().as_ref();
        let domain = opener.domain_name();
        if !self.family_erase_marked(issuer, position).await? {
            return Err(family_resolution_pending());
        }
        if opener.disposed(member.0).await? {
            return Ok(());
        }
        if !rtdb_unit_store::crypt::lineage::descendants(store, issuer.0).await?.contains(&member.0) {
            return Ok(());
        }
        if let Some(at) = erase_ledger::resolution(store, domain, member.0, issuer.0, position).await?
            && self.erase_mark_covers(member, at).await?
        {
            return Ok(());
        }
        let log = self.log.database(member.0);
        let head = log.head().await.map_err(log_error)?;
        rtdb_log::checked_head(&log, &head.value)?;
        if matches!(head.value, Head::End { cause: EndCause::Moved { .. }, .. }) {
            return Err(family_resolution_pending());
        }
        if matches!(head.value, Head::End { .. }) {
            return Ok(());
        }
        let peers = self.family_peers.as_ref().ok_or_else(family_resolution_pending)?;
        peers.resolve_family_here(member).await?;
        if let Some(at) = erase_ledger::resolution(store, domain, member.0, issuer.0, position).await?
            && self.erase_mark_covers(member, at).await?
        {
            return Ok(());
        }
        Err(family_resolution_pending())
    }

    async fn family_erase_marked(&self, issuer: Db, position: u64) -> Result<bool> {
        if !self.erase_mark_covers(issuer, position).await? {
            return Ok(false);
        }
        let opener = self.databases.opener();
        let entry = rtdb_fold_persisted::ledger::erase_ledger::written_entry(
            opener.store().as_ref(), opener.domain_name(), issuer.0, position,
        ).await?;
        Ok(entry.is_some_and(|entry| !entry.units.is_empty() && entry.resolves.is_empty()))
    }

    async fn erase_mark_covers(&self, issuer: Db, position: u64) -> Result<bool> {
        match self.databases.opener().masking_marks() {
            Some(marks) => Ok(marks.fresh(issuer.0).await?.erase.is_some_and(|at| at >= position)),
            None => Ok(true),
        }
    }

    async fn member_pool(&self, member: Db) -> Result<Pool> {
        let records = self.registers.control_records();
        if let Some(route) = records.read_route(&self.cell, member).await? {
            return Ok(route.value.pool);
        }
        if let Some(binding) = records.binding(&self.cell, member).await? {
            if let Some(pool) = binding.birth.fork_reservation_pool {
                if let Some(destination) = records.birth_pool(&self.cell, member).await? {
                    return Ok(destination);
                }
                return Ok(pool);
            }
            if let Some(provisioned) = binding.birth.provisioned {
                return Ok(provisioned.pool);
            }
        }
        Ok(self.pool.clone())
    }

    fn decode_members(subject: &SegmentSubject) -> Result<Vec<Member>> {
        subject
            .members
            .iter()
            .map(|member| {
                let keeper = u128::from_str_radix(&member.keeper, 16).map_err(|_| {
                    Anomaly::from_code(crate::errors::TIMER, format!("Segment due names malformed keeper {}", member.keeper))
                })?;
                let zone = logkeeper_contract::Zone::new(member.zone.clone()).ok_or_else(|| {
                    Anomaly::from_code(crate::errors::TIMER, format!("Segment due names malformed keeper zone {}", member.zone))
                })?;
                Ok(Member { keeper: KeeperId(keeper), zone })
            })
            .collect()
    }

    /// Once the existing erase pass has audited the model rows, commit their lifecycle retirement on the place owner.
    async fn retire_routers(&self, db: Db) -> Result<()> {
        use rtdb_erasure::progress::{EraseProgress, EraseProgressRecords};
        use rtdb_fold_persisted::ledger::erase_ledger;
        use rtdb_unit_store::{keyrings::PublicationKeys, publication::UploadTag};
        use rtdb_value::coord::Version;

        let opener = self.databases.opener();
        let store = opener.store();
        let domain = opener.domain_name();
        let progress = EraseProgressRecords::new(store.as_ref(), domain);
        let model_table = rtdb_tx::typed::routers::router_models_table();
        for position in erase_ledger::listed(store.as_ref(), domain, db.0).await? {
            let Some(entry) = erase_ledger::written_entry(store.as_ref(), domain, db.0, position).await? else { continue };
            if !entry.tables.iter().any(|(table, _)| *table == model_table) { continue; }
            let (_, subjects) = erase_ledger::subjects(store.as_ref(), domain, db.0, position).await?;
            let models = subjects.reach(&model_table).unwrap_or_default();
            let model_ids: Vec<rtdb_value::id::Iid> = models.keys().copied().collect();
            let evidence = progress.evidence(db.0, position).await?;
            let at = Version(position);
            // The issuer and every shard database the entry names each retire the models they hold (SHARD-v2): the
            // purge of the router surface waits on all of them.
            let members: std::collections::BTreeSet<uuid::Uuid> = std::iter::once(db.0).chain(entry.shards()).collect();
            let member_bytes: std::collections::BTreeSet<[u8; 16]> = members.iter().map(|member| *member.as_bytes()).collect();
            if evidence.retired_routers(&member_bytes, at, models.keys().copied()).is_some() {
                continue;
            }
            if members.iter().any(|member| !evidence.covered.contains_key(member))
                || !evidence.landings_judged() || !evidence.recovery_settled()
            {
                return Err(router_retirement_pending());
            }
            let mut seated = self.acts.residency().get(db).and_then(|tenancy| tenancy.held());
            if seated.is_none() {
                let _ = self.acts.wake(db, false, SeatKind::Erasure).await?;
                seated = self.acts.residency().get(db).and_then(|tenancy| tenancy.held());
            }
            let seated = seated.ok_or_else(router_retirement_pending)?;
            let result = async {
                let writer = seated.seat.writer();
                let head = writer.confirmed_head().await?;
                let retired = writer.retire_erased_routers(at, members, models.into_keys().collect()).await?;
                let keys = Arc::new(PublicationKeys::new(Arc::clone(opener.units().keys()), head.meta.lineage_id()));
                let marking = opener.units().sealing(Arc::clone(&keys), UploadTag::erase_job(Arc::clone(store), db.0, position));
                let progress = EraseProgressRecords::new(&marking, domain);
                for witness in retired {
                    progress.write(db.0, position, &EraseProgress::RouterRetired(witness)).await?;
                }
                keys.publish().await
            }.await;
            if seated.transient_erase() {
                let parking = self.acts.park(db).await;
                result?;
                parking?;
            } else {
                result?;
            }
            // A shard another node runs reports for itself ([`report_shard_routers`]): the purge waits for its witness,
            // and this job is asked again until it is recorded.
            if progress.evidence(db.0, position).await?.retired_routers(&member_bytes, at, model_ids.iter().copied()).is_none() {
                return Err(router_retirement_pending());
            }
        }
        Ok(())
    }

    /// Once an erase that kept payload-free totals is applied, record the carry confirmation of every shard database its
    /// entry names that a writer on this node holds (SHARD-v2 ix-guard, R28): each owner shard confirms the totals for the
    /// places it owns, and the purge receipt lists them and waits for every shard. A shard another node runs reports for
    /// itself ([`report_owed_shard_kept_totals`]); this job is asked again until it has.
    async fn confirm_kept_totals(&self, db: Db) -> Result<()> {
        use rtdb_erasure::progress::{EraseProgress, EraseProgressRecords};
        use rtdb_fold_persisted::ledger::erase_ledger;
        use rtdb_unit_store::{keyrings::PublicationKeys, publication::UploadTag};
        use rtdb_value::coord::Version;

        let opener = self.databases.opener();
        let store = opener.store();
        let domain = opener.domain_name();
        let progress = EraseProgressRecords::new(store.as_ref(), domain);
        for position in erase_ledger::listed(store.as_ref(), domain, db.0).await? {
            let Some(entry) = erase_ledger::written_entry(store.as_ref(), domain, db.0, position).await? else { continue };
            if entry.kept_totals.is_empty() || entry.shards.is_empty() { continue; }
            let shards: std::collections::BTreeSet<[u8; 16]> = entry.shards.iter().copied().collect();
            if progress.evidence(db.0, position).await?.confirmed_kept_totals(&shards, &entry.kept_totals).is_some() {
                continue;
            }
            let mut seated = self.acts.residency().get(db).and_then(|tenancy| tenancy.held());
            if seated.is_none() {
                let _ = self.acts.wake(db, false, SeatKind::Erasure).await?;
                seated = self.acts.residency().get(db).and_then(|tenancy| tenancy.held());
            }
            let seated = seated.ok_or_else(carry_confirmation_pending)?;
            let result = async {
                let writer = seated.seat.writer();
                let head = writer.confirmed_head().await?;
                let confirmed = writer.confirm_kept_totals(Version(position), entry.shards().into_iter().collect(), entry.kept_totals.clone()).await?;
                let keys = Arc::new(PublicationKeys::new(Arc::clone(opener.units().keys()), head.meta.lineage_id()));
                let marking = opener.units().sealing(Arc::clone(&keys), UploadTag::erase_job(Arc::clone(store), db.0, position));
                let progress = EraseProgressRecords::new(&marking, domain);
                for total in confirmed {
                    progress.write(db.0, position, &EraseProgress::KeptTotal(total)).await?;
                }
                keys.publish().await
            }.await;
            if seated.transient_erase() {
                let parking = self.acts.park(db).await;
                result?;
                parking?;
            } else {
                result?;
            }
            // A shard another node runs reports for itself: the purge waits for its confirmation.
            if progress.evidence(db.0, position).await?.confirmed_kept_totals(&shards, &entry.kept_totals).is_none() {
                return Err(carry_confirmation_pending());
            }
        }
        Ok(())
    }
}

/// What a node that runs a shard of `issuer`'s database does for an erase at `position` that names router models
/// (SHARD-v2 ix-routers): the shard retires the generations it holds in its own stream on this node, and records its
/// witness, naming `database`, the one its stream lives in, among the erase's progress records, where the erase job reads
/// every member's. No `rtdb.shard.v1` message carries it: the progress records are the delivery. Retryable while the shard
/// has not applied the erase; recording the same witnesses again writes the same records.
pub async fn report_shard_routers(
    opener: &rtdb_writer::DatabaseOpener, shard: &mut rtdb_shard::ShardWriter, database: Uuid, issuer: Db, position: u64,
    models: &std::collections::BTreeSet<rtdb_value::id::Iid>,
) -> Result<()> {
    use rtdb_erasure::progress::{EraseProgress, EraseProgressRecords};
    use rtdb_unit_store::{crypt::lineage_secrets, keyrings::PublicationKeys, publication::UploadTag};

    let witnesses = shard.router_witnesses(database, rtdb_value::coord::Version(position), models).await?;
    let store = opener.store();
    let lineage = lineage_secrets::lineage_of(store.as_ref(), issuer.0).await?;
    let keys = Arc::new(PublicationKeys::new(Arc::clone(opener.units().keys()), rtdb_keys::names::LineageId(*lineage.as_bytes())));
    let marking = opener.units().sealing(Arc::clone(&keys), UploadTag::erase_job(Arc::clone(store), issuer.0, position));
    let progress = EraseProgressRecords::new(&marking, opener.domain_name());
    for witness in witnesses {
        progress.write(issuer.0, position, &EraseProgress::RouterRetired(witness)).await?;
    }
    keys.publish().await
}

/// Every witness the node that seats `shard`, a shard of `issuer`'s database whose stream lives in `database`, still owes
/// (SHARD-v2 ix-routers): each erase entry of `issuer`'s ledger that names router models and lists `database` among its
/// shards, and for which `database` has no witness among the erase's progress records, is reported by
/// [`report_shard_routers`]. A shard host calls it when its shard folds an erase and again on wake, so a restart before
/// the report loses nothing: what is owed is read from the ledger and the progress records, never from what one process
/// happened to fold. A repeat records the same witnesses, keyed by the erase entry and the shard's database. An entry
/// whose erase the shard has not applied is refused retryably by the shard, and does not hold back the others.
pub async fn report_owed_shard_routers(
    opener: &rtdb_writer::DatabaseOpener, shard: &mut rtdb_shard::ShardWriter, database: Uuid, issuer: Db,
) -> Result<()> {
    use rtdb_erasure::progress::EraseProgressRecords;
    use rtdb_fold_persisted::ledger::erase_ledger;

    let store = opener.store();
    let domain = opener.domain_name();
    let progress = EraseProgressRecords::new(store.as_ref(), domain);
    let model_table = rtdb_tx::typed::routers::router_models_table();
    let own = std::collections::BTreeSet::from([*database.as_bytes()]);
    let mut pending = None;
    for position in erase_ledger::listed(store.as_ref(), domain, issuer.0).await? {
        let Some(entry) = erase_ledger::written_entry(store.as_ref(), domain, issuer.0, position).await? else { continue };
        if !entry.tables.iter().any(|(table, _)| *table == model_table) || !entry.shards().contains(&database) { continue; }
        let (_, subjects) = erase_ledger::subjects(store.as_ref(), domain, issuer.0, position).await?;
        let models: std::collections::BTreeSet<rtdb_value::id::Iid> = subjects.reach(&model_table).unwrap_or_default().keys().copied().collect();
        let evidence = progress.evidence(issuer.0, position).await?;
        if evidence.retired_routers(&own, rtdb_value::coord::Version(position), models.iter().copied()).is_some() { continue; }
        if let Err(error) = report_shard_routers(opener, shard, database, issuer, position, &models).await {
            pending.get_or_insert(error);
        }
    }
    pending.map_or(Ok(()), Err)
}

/// What a node that runs a shard of `issuer`'s database does for an erase at `position` that kept payload-free totals
/// (SHARD-v2 ix-guard, R28): the shard confirms the totals it holds for the places it owns, naming `database`, the one its
/// stream lives in, among the erase's progress records, where the purge status reads every shard's. No `rtdb.shard.v1`
/// message carries it: the progress records are the delivery. Retryable while the shard has not applied the erase;
/// recording the same confirmations again writes the same records.
pub async fn report_shard_kept_totals(
    opener: &rtdb_writer::DatabaseOpener, shard: &mut rtdb_shard::ShardWriter, database: Uuid, issuer: Db, position: u64,
    carried: &std::collections::BTreeSet<rtdb_index::kept_total::KeptTotalIdentity>,
) -> Result<()> {
    use rtdb_erasure::progress::{EraseProgress, EraseProgressRecords};
    use rtdb_unit_store::{crypt::lineage_secrets, keyrings::PublicationKeys, publication::UploadTag};

    let confirmed = shard.kept_total_witnesses(database, rtdb_value::coord::Version(position), carried).await?;
    let store = opener.store();
    let lineage = lineage_secrets::lineage_of(store.as_ref(), issuer.0).await?;
    let keys = Arc::new(PublicationKeys::new(Arc::clone(opener.units().keys()), rtdb_keys::names::LineageId(*lineage.as_bytes())));
    let marking = opener.units().sealing(Arc::clone(&keys), UploadTag::erase_job(Arc::clone(store), issuer.0, position));
    let progress = EraseProgressRecords::new(&marking, opener.domain_name());
    for total in confirmed {
        progress.write(issuer.0, position, &EraseProgress::KeptTotal(total)).await?;
    }
    keys.publish().await
}

/// Every carry confirmation the node that seats `shard`, a shard of `issuer`'s database whose stream lives in `database`,
/// still owes (SHARD-v2 ix-guard, R28): each erase entry of `issuer`'s ledger that kept totals and lists `database` among
/// its shards, and for which `database` has not confirmed every total among the erase's progress records, is reported by
/// [`report_shard_kept_totals`]. A shard host calls it with [`report_owed_shard_routers`], so a restart before the report
/// loses nothing: what is owed is read from the ledger and the progress records. An entry whose erase the shard has not
/// applied is refused retryably by the shard, and does not hold back the others.
pub async fn report_owed_shard_kept_totals(
    opener: &rtdb_writer::DatabaseOpener, shard: &mut rtdb_shard::ShardWriter, database: Uuid, issuer: Db,
) -> Result<()> {
    use rtdb_erasure::progress::EraseProgressRecords;
    use rtdb_fold_persisted::ledger::erase_ledger;

    let store = opener.store();
    let domain = opener.domain_name();
    let progress = EraseProgressRecords::new(store.as_ref(), domain);
    let own = std::collections::BTreeSet::from([*database.as_bytes()]);
    let mut pending = None;
    for position in erase_ledger::listed(store.as_ref(), domain, issuer.0).await? {
        let Some(entry) = erase_ledger::written_entry(store.as_ref(), domain, issuer.0, position).await? else { continue };
        if entry.kept_totals.is_empty() || !entry.shards.contains(database.as_bytes()) { continue; }
        if progress.evidence(issuer.0, position).await?.confirmed_kept_totals(&own, &entry.kept_totals).is_some() { continue; }
        if let Err(error) = report_shard_kept_totals(opener, shard, database, issuer, position, &entry.kept_totals).await {
            pending.get_or_insert(error);
        }
    }
    pending.map_or(Ok(()), Err)
}

fn carry_confirmation_pending() -> Anomaly {
    Anomaly::from_code(rtdb_writer::errors::KEPT_TOTAL_UNCONFIRMED, "The erase still needs its kept totals confirmed by every shard database")
}

fn family_resolution_pending() -> Anomaly {
    Anomaly::from_code(rtdb_writer::errors::FAMILY_ERASE_UNRESOLVED, "A live fork-family member still owes its ordered erase resolution")
}

fn router_retirement_pending() -> Anomaly {
    Anomaly::from_code(rtdb_index::errors::STAGED_INDEX_UNCOVERED, "The erase still needs its router retirements committed")
}

#[async_trait]
impl PoolDueWork for NodePoolDueWork {
    async fn record_source_lease_release(&self, db: Db, generation: u64) -> Result<()> {
        let peers = self.family_peers.as_ref().ok_or_else(|| {
            Anomaly::from_code(crate::errors::DUE_EXECUTOR, "No peer transport is installed for source lease settlement")
        })?;
        peers.record_source_lease_release(db, generation).await
    }

    async fn erase(&self, db: Db) -> Result<()> {
        let time = KeeperTime::new(&self.log.database(db.0));
        self.databases.collection().run_erasures(self.databases.opener(), &time, db.0).await?;
        self.retire_routers(db).await?;
        self.confirm_kept_totals(db).await
    }

    async fn resolve_family(&self, issuer: Db, position: u64) -> Result<()> {
        let opener = self.databases.opener();
        if opener.disposed(issuer.0).await? {
            return Ok(());
        }
        if !self.family_erase_marked(issuer, position).await? {
            return Err(family_resolution_pending());
        }
        let members = rtdb_fold_persisted::ledger::erase_ledger::family_resolutions(
            opener.store().as_ref(), opener.domain_name(), issuer.0, position,
        ).await?;
        let mut failure = None;
        for (database, at) in members {
            let member = Db(database);
            let resolved = async {
                if let Some(at) = at && self.erase_mark_covers(member, at).await? {
                    return Ok(());
                }
                let pool = self.member_pool(member).await?;
                if pool == self.pool {
                    let local = self.resolve_family_member(member, issuer, position).await;
                    if local.is_ok() || self.family_peers.is_none() {
                        return local;
                    }
                }
                let peers = self.family_peers.as_ref().ok_or_else(family_resolution_pending)?;
                peers.resolve_family_in_pool(&pool, member, issuer, position).await
            }.await;
            if let Err(error) = resolved {
                failure.get_or_insert(error);
            }
        }
        failure.map_or(Ok(()), Err)
    }

    async fn collect(&self, db: Db) -> Result<rtdb_erasure::Collected> {
        let collection = self.databases.collection();
        let opener = self.databases.opener();
        let collected = collection.collect_parked(opener, &self.log, db.0).await?;
        if collected.pending > 0 && let Some(mover) = &self.family_peers {
            let log = self.log.database(db.0);
            let head = match log.head().await {
                Ok(head) => head,
                Err(Refusal::NotFound) => return Ok(collected),
                Err(error) => return Err(log_error(error)),
            };
            if collection.history_writer_needed(opener, &log, &head).await? {
                mover.prune_history_here(db, matches!(head.value, Head::Cold(..))).await?;
            }
        }
        Ok(collected)
    }

    async fn dispose(&self, ended: LogEnded) -> Result<Option<Millis>> {
        self.disposal.dispose_until(ended).await
    }

    async fn reclaim(&self, db: Db) -> Result<()> {
        let Some(seated) = self.acts.residency().get(db).and_then(|tenancy| tenancy.held()) else {
            return Err(Anomaly::from_code(crate::errors::SWEEP_UNWRITTEN, format!("This node no longer writes {db}; the sweep fires again")));
        };
        seated.seat.writer().reclaim_keys().await
    }

    async fn deadline_holder(&self, home: Db, row: &RowDeadlineDue) -> Result<DeadlineHolder> {
        let Some((shard, database)) = self.current_deadline_owner(home, &row.table, &row.row_key).await? else {
            let _ = self.acts.wake(home, false, SeatKind::Serving).await?;
            return Err(Anomaly::from_code(
                crate::errors::ROW_DEADLINE_UNRESOLVED,
                format!("The head of {home} could not resolve the row deadline's owner"),
            ));
        };
        let armed_by = match row.target {
            DueTarget::Unsharded => ShardId::HOME,
            DueTarget::Shard(shard) => shard,
        };
        Ok(DeadlineHolder { database, moved: shard != armed_by })
    }

    async fn close_fork_edge(&self, parent: Db, child: Db) -> Result<()> {
        self.databases.collection().close_fork_edge(self.databases.opener(), &self.log.database(parent.0), child.0).await
    }

    async fn collect_fork_staging(&self, child: Db, attempt: Uuid) -> Result<()> {
        let stages = self.databases.collection().fork_staging(child)?;
        let Some(mut observed) = stages.observe(attempt).await? else {
            return Ok(());
        };
        if matches!(observed.value, ForkStagingPhase::Preparing { .. }) {
            return stages.settle(attempt, &observed).await;
        }
        if observed.value.deadline().is_some() {
            let log = self.log.database(child.0);
            let time = KeeperTime::new(&log).witness(fresh_nonce()).await?;
            stages.close_expired(attempt, time.lower().0.div_euclid(1_000)).await?;
        }
        if !matches!(observed.value, ForkStagingPhase::Finished) {
            stages.drain(attempt, self.databases.opener().store().as_ref()).await?;
            let Some(settled) = stages.observe(attempt).await? else {
                return Ok(());
            };
            observed = settled;
        }
        if let Some(crate::records::ForkDisposition::Discarding { .. }) =
            self.registers.control_records().fork_disposition(&self.pool, child).await?.map(|s| s.value)
        {
            if !self.acts.end_unbound(child).await? {
                return Err(staging_pending());
            }
        }
        if let Some(named) = self.registers.control_records().named(&self.cell, child).await?.map(|s| s.value)
            && let Some(source) = named.fork_source
            && matches!(
                self.registers.control_records().fork_disposition(&self.pool, child).await?.map(|s| s.value),
                Some(crate::records::ForkDisposition::Discarded { .. })
            )
        {
            self.close_fork_edge(source.parent, child).await?;
        }
        stages.settle(attempt, &observed).await
    }

    async fn fence_segment(&self, db: Db, segment: &[u8], orphan: bool) -> Result<bool> {
        let payload: SegmentDuePayload = serde_json::from_slice(segment).map_err(|error| {
            Anomaly::from_code(crate::errors::TIMER, format!("Malformed segment due payload: {error}"))
        })?;
        let id = SegmentId(payload.segment_id);
        let members = Self::decode_members(&payload.subject)?;
        let genesis = match self.log.segments.genesis(id, &members).await {
            Ok(seg) => seg,
            Err(Refusal::NotFound) => return Ok(false),
            Err(error) => return Err(log_error(error)),
        };
        if orphan
            && genesis.genesis.writer == self.me
            && self.acts.residency().get(db).and_then(|tenancy| tenancy.held()).is_some()
        {
            return Ok(false);
        }
        match self.log.maintenance.fence(&genesis).await {
            Ok(_) | Err(WriteError::Definite(Refusal::NotFound)) => {}
            Err(WriteError::Definite(Refusal::NotSilent { .. } | Refusal::NotWriter)) if orphan => {
                return Ok(false);
            }
            Err(error) => return Err(write_error(error)),
        }
        let log = self.log.database(db.0);
        match log.head().await {
            Ok(head) => {
                rtdb_log::checked_head(&log, &head.value)?;
                Ok(matches!(head.value, Head::Hot { segment: named, .. } if named == id))
            }
            Err(Refusal::NotFound) => Ok(false),
            Err(error) => Err(log_error(error)),
        }
    }
}

/// Construction parts for [`NodeDueExecutor`].
pub struct NodeDueParts {
    pub cell: Cell,
    pub pool: Pool,
    pub acts: Arc<LifecycleActs>,
    pub registers: Registers,
    pub log: PoolLog,
    pub sources: Arc<dyn SourceDuePort>,
    pub work: Arc<dyn PoolDueWork>,
    /// Where a claimed `register_disposal` invitation's registers are disposed: the control process
    /// ([`super::ControlRegisterDisposal`]), whose role holds the cell-scope deletes a node's does not.
    pub disposal: Arc<dyn RegisterDisposal>,
}

/// Passive node [`DueExecutor`] wired into [`DueRunner`](super::DueRunner).
pub struct NodeDueExecutor {
    cell: Cell,
    pool: Pool,
    acts: Arc<LifecycleActs>,
    registers: Registers,
    log: PoolLog,
    sources: Arc<dyn SourceDuePort>,
    work: Arc<dyn PoolDueWork>,
    disposal: Arc<dyn RegisterDisposal>,
}

impl NodeDueExecutor {
    pub fn new(parts: NodeDueParts) -> Self {
        Self {
            cell: parts.cell,
            pool: parts.pool,
            acts: parts.acts,
            registers: parts.registers,
            log: parts.log,
            sources: parts.sources,
            work: parts.work,
            disposal: parts.disposal,
        }
    }

    async fn classify_head(&self, db: Db) -> Result<HeadFireState> {
        let Some(view) = self.acts.heads().head_view(db).await? else {
            return Ok(HeadFireState::OtherEnd);
        };
        match &view.standing {
            Standing::Ended(TerminalDecision::Dropped { .. }) => Ok(HeadFireState::EndDropped),
            Standing::Ended(TerminalDecision::Moved { .. }) => Ok(HeadFireState::EndMoved),
            Standing::Ended(
                TerminalDecision::Sealed { .. }
                | TerminalDecision::Split { .. }
                | TerminalDecision::Lost { .. },
            ) => Ok(HeadFireState::OtherEnd),
            Standing::Live { service: Service::Suspended { .. } | Service::Suspending { .. }, .. } => {
                Ok(HeadFireState::Suspended)
            }
            Standing::Live { service: Service::Serving { .. } | Service::Resuming { .. }, .. } => {
                match self.acts.heads().locate(db).await? {
                    Some((_, Place::Here | Place::Writer(_))) => Ok(HeadFireState::Hot),
                    Some((_, Place::Parked { .. })) => Ok(HeadFireState::Cold),
                    Some((_, Place::Ended { .. })) | None => Ok(HeadFireState::OtherEnd),
                }
            }
        }
    }

    async fn park_if_held(&self, db: Db) -> Result<bool> {
        let held = self
            .acts
            .residency()
            .get(db)
            .is_some_and(|tenancy| matches!(tenancy.state(), TenancyState::Held(_)));
        if !held {
            return Ok(false);
        }
        match self.acts.park(db).await {
            Ok(_) => Ok(true),
            Err(error)
                if error.is(&Kind::Conflict(ConflictKind::HeadMoved))
                    || error.is_not_here()
                    || error.is(&Kind::Conflict(ConflictKind::StandingState))
                    || error.is(&Kind::NotFound(NotFoundKind::NoHead)) =>
            {
                Ok(false)
            }
            Err(error) => Err(error),
        }
    }

    async fn run_dispose(&self, db: Db) -> Result<FireOutcome> {
        let log = self.log.database(db.0);
        let head = match log.head().await {
            Ok(head) => {
                rtdb_log::checked_head(&log, &head.value)?;
                head.value
            }
            Err(Refusal::NotFound) => return Ok(FireOutcome::Superseded),
            Err(error) => return Err(log_error(error)),
        };
        match head {
            head @ Head::End { cause: EndCause::Terminal { .. } | EndCause::Split { .. }, .. } => {
                match LogEnded::read(self.registers.shared(), &self.cell, db.0, &head).await {
                    Ok(ended) => match self.work.dispose(ended).await? {
                        None => Ok(FireOutcome::Done),
                        Some(at) => Ok(FireOutcome::Later { at }),
                    },
                    Err(error)
                        if error.is(&Kind::Incorrect(IncorrectKind::NotEnded))
                            && self.registers.control_records().dropped(&self.pool, db).await?.is_none() =>
                    {
                        Ok(FireOutcome::Superseded)
                    }
                    Err(error) => Err(error),
                }
            }
            Head::Hot { .. } | Head::Cold(..) => Ok(FireOutcome::Failed {
                error: format!("{db} is armed for disposal but its drop has not sealed its head"),
            }),
            Head::End { .. } => Ok(FireOutcome::Superseded),
        }
    }
}

#[async_trait]
impl DueExecutor for NodeDueExecutor {
    async fn head_state(&self, db: Db) -> Result<HeadFireState> {
        self.classify_head(db).await
    }

    async fn wake_if_cold(&self, db: Db) -> Result<bool> {
        let Some(view) = self.acts.heads().head_view(db).await? else {
            return Ok(false);
        };
        let wakeable = matches!(
            view.standing,
            Standing::Live {
                service: Service::Serving { .. } | Service::Resuming { .. },
                quarantine: None,
            }
        );
        if !wakeable {
            return Ok(false);
        }
        if !matches!(self.acts.heads().locate(db).await?, Some((_, Place::Parked { .. }))) {
            return Ok(false);
        }
        Ok(matches!(self.acts.wake(db, false, SeatKind::Serving).await?, Outcome::Writing { .. }))
    }

    async fn park_if_idle(&self, db: Db) -> Result<()> {
        let _ = self.park_if_held(db).await?;
        Ok(())
    }

    async fn reseat(&self, db: Db) -> Result<()> {
        let serving_held = self.acts.residency().get(db).is_some_and(|tenancy| {
            matches!(tenancy.state(), TenancyState::Held(seated) if !seated.transient_erase())
        });
        if !serving_held {
            return Ok(());
        }
        if self.park_if_held(db).await? {
            let _ = self.acts.wake(db, false, SeatKind::Serving).await?;
        }
        Ok(())
    }

    async fn probe_source(
        &self,
        demand: &SourceDemand,
    ) -> std::result::Result<SourceProbeOutcome, UpstreamOutage> {
        self.sources.probe_source(demand).await
    }

    async fn release_lease(
        &self,
        pending: &PendingRelease,
    ) -> std::result::Result<LeaseReleaseOutcome, String> {
        self.sources.release_lease(pending).await
    }

    async fn record_source_lease_release(&self, db: Db, generation: u64) -> Result<()> {
        self.work.record_source_lease_release(db, generation).await
    }

    async fn fire_row_deadline(&self, db: Db, row: &RowDeadlineDue) -> Result<()> {
        let holder = self.work.deadline_holder(db, row).await?;
        let _ = row_deadlines::fire_due(&self.registers, &self.log, &self.pool, db, holder, row).await?;
        // A giver can still hold an old copy. The invitation must retry if the fire raced a change of holder.
        if self.work.deadline_holder(db, row).await?.database != holder.database {
            return Err(Anomaly::from_code(
                crate::errors::ROW_DEADLINE_UNRESOLVED,
                "The row deadline changed owner during the fire",
            ));
        }
        Ok(())
    }

    async fn run_purpose(&self, db: Db, purpose: &DuePurpose) -> Result<FireOutcome> {
        match purpose {
            DuePurpose::Erase { .. } => {
                self.work.erase(db).await?;
                Ok(FireOutcome::Done)
            }
            DuePurpose::ResolveFamily { position } => {
                self.work.resolve_family(db, *position).await?;
                Ok(FireOutcome::Done)
            }
            DuePurpose::Collect { .. } => {
                let collected = self.work.collect(db).await?;
                Ok(if collected.pending == 0 { FireOutcome::Done } else { FireOutcome::NotYet })
            }
            DuePurpose::PinExpiry { at_micros } => match self.classify_head(db).await? {
                HeadFireState::EndDropped | HeadFireState::EndMoved | HeadFireState::OtherEnd => {
                    Ok(FireOutcome::Superseded)
                }
                HeadFireState::Hot | HeadFireState::Cold | HeadFireState::Suspended => {
                    let (lo, _) = self.acts.heads().fork_time().await?;
                    if lo > *at_micros {
                        self.work.collect(db).await?;
                        Ok(FireOutcome::Done)
                    } else {
                        Ok(FireOutcome::NotYet)
                    }
                }
            },
            DuePurpose::Dispose { .. } => self.run_dispose(db).await,
            DuePurpose::Unbound { .. } => {
                if self.acts.end_unbound(db).await? {
                    Ok(FireOutcome::Done)
                } else {
                    Ok(FireOutcome::Superseded)
                }
            }
            DuePurpose::Fork { at_micros } => {
                let (lo, _) = self.acts.heads().fork_time().await?;
                if lo < *at_micros {
                    return Ok(FireOutcome::NotYet);
                }
                if self.acts.end_unbound(db).await? {
                    Ok(FireOutcome::Done)
                } else {
                    Ok(FireOutcome::Superseded)
                }
            }
            DuePurpose::ForkEdge { parent, .. } => {
                self.work.close_fork_edge(Db(*parent), db).await?;
                Ok(FireOutcome::Done)
            }
            DuePurpose::ForkStaging { attempt, .. } => {
                let attempt_id = Uuid::parse_str(attempt).map_err(|_| staging_pending())?;
                self.work.collect_fork_staging(db, attempt_id).await?;
                Ok(FireOutcome::Done)
            }
            DuePurpose::Fence { segment, .. } | DuePurpose::Orphan { segment, .. } => {
                let orphan = matches!(purpose, DuePurpose::Orphan { .. });
                if self.work.fence_segment(db, segment, orphan).await? {
                    let _ = self.acts.wake(db, true, SeatKind::Serving).await?;
                }
                Ok(FireOutcome::Done)
            }
            DuePurpose::Awake { .. } => match self.classify_head(db).await? {
                HeadFireState::Hot => match self.acts.wake(db, true, SeatKind::Serving).await? {
                    Outcome::Writing { .. } | Outcome::Redirect { .. } | Outcome::Done | Outcome::Created { .. } => {
                        Ok(FireOutcome::Done)
                    }
                    Outcome::Gone | Outcome::Elsewhere { .. } => Ok(FireOutcome::Superseded),
                },
                HeadFireState::Cold
                | HeadFireState::Suspended
                | HeadFireState::EndDropped
                | HeadFireState::EndMoved
                | HeadFireState::OtherEnd => Ok(FireOutcome::Superseded),
            },
            DuePurpose::Sweep { .. } => match self.classify_head(db).await? {
                HeadFireState::Hot | HeadFireState::Cold => {
                    match self.acts.wake(db, false, SeatKind::Serving).await? {
                        Outcome::Writing { db } => {
                            self.work.reclaim(db).await?;
                            Ok(FireOutcome::Done)
                        }
                        Outcome::Redirect { .. } | Outcome::Done | Outcome::Created { .. } => Ok(FireOutcome::Done),
                        Outcome::Gone | Outcome::Elsewhere { .. } => Ok(FireOutcome::Superseded),
                    }
                }
                HeadFireState::Suspended => Ok(FireOutcome::Deferred),
                HeadFireState::EndDropped | HeadFireState::EndMoved | HeadFireState::OtherEnd => {
                    self.work.collect(db).await?;
                    Ok(FireOutcome::Done)
                }
            },
            DuePurpose::RowExpiry { .. } => match self.classify_head(db).await? {
                HeadFireState::Cold => match self.acts.wake(db, false, SeatKind::Serving).await? {
                    Outcome::Writing { .. } | Outcome::Redirect { .. } => Ok(FireOutcome::Done),
                    Outcome::Done | Outcome::Created { .. } | Outcome::Gone | Outcome::Elsewhere { .. } => Ok(FireOutcome::Superseded),
                },
                HeadFireState::Hot => Ok(FireOutcome::NotYet),
                HeadFireState::Suspended => Ok(FireOutcome::Deferred),
                HeadFireState::EndDropped | HeadFireState::EndMoved | HeadFireState::OtherEnd => Ok(FireOutcome::Superseded),
            },
            DuePurpose::App(app) => self.work.run_app_due(db, app).await,
            DuePurpose::LeaseRelease(_) | DuePurpose::RowDeadline(_) | DuePurpose::Source(_) => {
                Err(Anomaly::from_code(crate::errors::DUE_EXECUTOR, "LeaseRelease, RowDeadline, and Source purposes are dispatched directly by DueRunner"))
            }
        }
    }

    async fn dispose_registers(&self, claimed: &crate::due_queue::DueMarker) -> Result<Disposal> {
        self.disposal.dispose(claimed).await
    }
}
