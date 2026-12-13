//! Node-side [`DueExecutor`] bridging [`DueRunner`](super::DueRunner) to [`LifecycleActs`],
//! [`PoolLog`], [`Registers`], and node-level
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
    DueExecutor, Disposal, FireOutcome, MaintenanceWork, RegisterDisposal, HeadFireState,
    row_deadlines,
};
use crate::agent::disposal::DisposalRunner;
use crate::databases::WriterDatabases;
use rtdb_writer::reclaim::DomainReclaim as _;
use rtdb_shard::WriterShards as _;
use crate::decide::{Outcome, Place};
use crate::due::{AfterErase, AppDue, DuePurpose, DueTarget, OwedAfterErase, OwedScope, RowDeadlineDue, ScopeJobDue};
use crate::due_queue::SegmentSubject;
use crate::head_access::SlotHolders;
use crate::lifecycle::acts::LifecycleActs;
use crate::lifecycle::seats::SeatKind;
use crate::registers::Registers;
use crate::residency::TenancyState;
use crate::standing::{Service, Standing, TerminalDecision};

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

/// ρ, the `HoldFenceClose` due's period (§2.10-H.2.5): Home's erase-turn renewal interval, in keeper microseconds.
const HOLD_FENCE_CLOSE_EVERY_MICROS: i64 = 500_000;

/// Narrow passive port for pool-level storage, disposal, reclaim and segment-fencing work invoked
/// by [`NodeDueExecutor`].
#[async_trait]
pub trait PoolDueWork: Send + Sync {
    /// Pool-level erase job (`Collector::run_erasures`), waking no database.
    async fn erase(&self, db: Db) -> Result<()>;
    /// Pool-level file collection pass, driving any writer work an explicit history raise still owes.
    async fn collect(&self, db: Db) -> Result<rtdb_erasure::Collected>;
    /// Pool-level disposal of a checked dropped `End` head. Returns `Some(next_at_ms)` if work remains.
    async fn dispose(&self, ended: LogEnded) -> Result<Option<Millis>>;
    /// Erasure verification reclaim pass on the writer currently held by this node.
    async fn reclaim(&self, db: Db) -> Result<()>;
    /// Executes the pass at the current writer on behalf of the durable due claim.
    async fn maintain(&self, db: Db, work: &MaintenanceWork) -> Result<FireOutcome>;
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
    /// Whether the follow-up `after` of an erase of `issuer` is still owed by its owner, read from the erase's ledger
    /// entry and progress records alone, waking no database (SHARD-v2 R52, R53): `false` once the owner's witness is
    /// recorded, so a due fired again does nothing. Refused retryably while the erase has not reached what it waits on.
    async fn after_erase_owed(&self, issuer: Db, after: &AfterErase) -> Result<bool>;
    /// Runs the follow-up `after` of an erase of `issuer` on the writer of `issuer` this node holds, and records what it
    /// witnessed among the erase's progress records (SHARD-v2 R52, R53). Refused retryably where no writer is held here,
    /// and while the owner's witness is not recorded: a shard another node runs reports its own.
    async fn after_erase(&self, issuer: Db, after: &AfterErase) -> Result<()>;
    /// Reads the owner's open freezes at its durable end.
    async fn scope_freeze_debt(&self, issuer: Db, due: &ScopeJobDue) -> Result<rtdb_shard::FreezeDebt>;
    /// Witnessed lower bound for judging when the next scope visit is due.
    async fn scope_now(&self, issuer: Db) -> Result<rtdb_value::timestamp::Timestamp>;
    /// Reads the scoped job's purge premise from the issuer's durable ledger and progress records.
    async fn scope_purge_ready(&self, issuer: Db, due: &ScopeJobDue) -> Result<bool>;
    /// Reads the current owner's sealed head and its authoritative root from Home's durable listing.
    async fn scope_compaction_debt(&self, issuer: Db, due: &ScopeJobDue) -> Result<rtdb_shard::CompactionDebt>;
    /// Runs the scoped-erase job `due` on the writer of `issuer` this node holds, at the shard that owes it (SHARD-v2 §5.1 R56):
    /// answers what it left to a later fire ([`ScopeJobLeft`]): nothing, work that comes due at an instant of the keeper-witnessed
    /// clock, or work with no instant of its own. Refused retryably where no writer is held here.
    async fn scope_job(&self, issuer: Db, due: &ScopeJobDue) -> Result<ScopeJobLeft>;
    /// Runs an application-contributed [`AppDue`] entry.
    async fn run_app_due(&self, _db: Db, _app: &AppDue) -> Result<FireOutcome> {
        Ok(FireOutcome::Done)
    }
}

/// What a scoped-erase job left to a later fire (SHARD-v2 §5.1 R56).
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub enum ScopeJobLeft {
    /// Nothing: the job's work is done.
    Nothing,
    /// Work is left that comes due at the instant, in microseconds of the keeper-witnessed clock.
    Until(i64),
    /// Work is left with no instant of its own.
    Waiting,
    /// The owner runs on another node and progresses its own work.
    Elsewhere,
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

/// The pool's fired-index check resolves a row's slots by the same placement holders a fire does (SHARD-v2 R4, R12, R73).
#[async_trait]
impl crate::head_access::DeadlineOwners for NodePoolDueWork {
    async fn deadline_holders(&self, home: Db, table: &rtdb_value::id::TableRef, row_key: &[u8]) -> Result<Option<SlotHolders>> {
        self.current_deadline_owner(home, table, row_key).await
    }
}

impl NodePoolDueWork {
    /// Resolve from the seated writer where it is held here, or read the placement from the witnessed home log.
    async fn current_deadline_owner(
        &self, home: Db, table: &rtdb_value::id::TableRef, row_key: &[u8],
    ) -> Result<Option<SlotHolders>> {
        if let Some(seated) = self.acts.residency().get(home).and_then(|tenancy| tenancy.held()) {
            return match seated.seat.writer().shard_reads().await? {
                Some(reads) => Ok(Some(SlotHolders::of(&reads.deadline_holders(home.0, table, row_key)?))),
                None => Ok(Some(SlotHolders::One(ShardId::HOME, home))),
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
            return Ok(Some(SlotHolders::One(ShardId::HOME, home)));
        }
        let opener = self.databases.opener();
        let buffers = opener.buffers();
        let writer = opener.reader_at_head(log, observed, buffers.object_store().as_ref(), None).await?;
        let head = rtdb_database::DatabaseHandle::open(Arc::new(writer)).current_head().await?;
        Ok(Some(crate::head_access::deadline_holders_at_head(&head, home.0, table, row_key)?))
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

    /// The router models the erase at `position` of `issuer` names, none where its entry names no router model.
    async fn erased_models(
        &self, issuer: Db, position: u64, entry: &rtdb_fold_persisted::ledger::erase_ledger::Entry,
    ) -> Result<std::collections::BTreeSet<rtdb_value::id::Iid>> {
        use rtdb_fold_persisted::ledger::erase_ledger;
        let model_table = rtdb_tx::typed::routers::router_models_table();
        if !entry.tables.iter().any(|(table, _)| *table == model_table) { return Ok(Default::default()); }
        let opener = self.databases.opener();
        let (_, subjects) = erase_ledger::subjects(opener.store().as_ref(), opener.domain_name(), issuer.0, position).await?;
        Ok(subjects.reach(&model_table).unwrap_or_default().into_keys().collect())
    }
}

/// Whether `after` is still owed: the database its owner's stream lives in has not recorded its retirement of every model
/// the erase names (`models`), or its confirmation of every total the erase kept (`kept`) (SHARD-v2 R52, R53). The witness
/// is keyed by the erase and the owner's database, so a follow-up fired again finds it and owes nothing.
pub(crate) fn owed_after_erase(
    after: &AfterErase, evidence: &rtdb_erasure::progress::EraseEvidence,
    models: &std::collections::BTreeSet<rtdb_value::id::Iid>,
    kept: &std::collections::BTreeSet<rtdb_index::kept_total::KeptTotalIdentity>,
) -> bool {
    let owner = std::collections::BTreeSet::from([*after.database.as_bytes()]);
    match after.owed {
        OwedAfterErase::RouterRetirement => {
            evidence.retired_routers(&owner, rtdb_value::coord::Version(after.position), models.iter().copied()).is_none()
        }
        OwedAfterErase::KeptTotals => evidence.confirmed_kept_totals(&owner, kept).is_none(),
        OwedAfterErase::OwnerFence => evidence.fenced_owners(&owner, rtdb_value::coord::Version(after.position)).is_none(),
        OwedAfterErase::PurgeLog => evidence.purge_log_owed(after.database.as_bytes()),
    }
}

/// The databases an erase of `issuer` reached, whose owners each retire the router models they hold: the issuer and
/// every shard database its ledger entry names (SHARD-v2 ix-routers I3).
fn erase_members(issuer: Db, entry: &rtdb_fold_persisted::ledger::erase_ledger::Entry) -> std::collections::BTreeSet<Uuid> {
    std::iter::once(issuer.0).chain(entry.shards()).collect()
}

/// Whether the erase reached what a router retirement waits on (SHARD-v2 ix-routers I3): it covered every database of
/// `members`, the issuer and each shard database its entry names, judged its landings and settled its recovery region.
pub(crate) fn retirement_ready(
    members: &std::collections::BTreeSet<Uuid>, evidence: &rtdb_erasure::progress::EraseEvidence,
) -> bool {
    members.iter().all(|member| evidence.covered.contains_key(member)) && evidence.landings_judged() && evidence.recovery_settled()
}

fn after_erase_pending(owed: OwedAfterErase) -> Anomaly {
    match owed {
        OwedAfterErase::RouterRetirement => router_retirement_pending(),
        OwedAfterErase::KeptTotals => carry_confirmation_pending(),
        OwedAfterErase::OwnerFence => owner_fence_pending(),
        OwedAfterErase::PurgeLog => purge_log_pending(),
    }
}

/// What a node that runs a shard of `issuer`'s database does for an erase at `position` that names router models
/// (SHARD-v2 ix-routers): the shard retires the generations it holds in its own stream on this node, and records its
/// witness, naming `database`, the one its stream lives in, among the erase's progress records, where its owner's
/// follow-up due ([`AfterErase`]) reads it. No `rtdb.shard.v1` message carries it: the progress records are the delivery. Retryable while the shard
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
    keys.publish().await?;
    super::scope_ground::after_settlement_input(opener, issuer.0, position, None).await?;
    Ok(())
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
    keys.publish().await?;
    super::scope_ground::after_settlement_input(opener, issuer.0, position, None).await?;
    Ok(())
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

/// What a node that runs a shard of `issuer`'s database does for an erase by unit at `position` (SHARD-v2 R52, R53): the
/// shard fences its writes and flush against the committed family mask, and records its witness, naming `database`, the one
/// its stream lives in, among the erase's progress records. Retryable while the shard has not applied the erase; recording
/// the same witness again writes the same record.
pub async fn report_shard_fence(
    opener: &rtdb_writer::DatabaseOpener, shard: &mut rtdb_shard::ShardWriter, database: Uuid, issuer: Db, position: u64,
) -> Result<()> {
    use rtdb_erasure::progress::{EraseProgress, EraseProgressRecords};
    use rtdb_unit_store::{crypt::lineage_secrets, keyrings::PublicationKeys, publication::UploadTag};

    let fence = shard.owner_fence_witness(database, rtdb_value::coord::Version(position)).await?;
    let store = opener.store();
    let lineage = lineage_secrets::lineage_of(store.as_ref(), issuer.0).await?;
    let keys = Arc::new(PublicationKeys::new(Arc::clone(opener.units().keys()), rtdb_keys::names::LineageId(*lineage.as_bytes())));
    let marking = opener.units().sealing(Arc::clone(&keys), UploadTag::erase_job(Arc::clone(store), issuer.0, position));
    EraseProgressRecords::new(&marking, opener.domain_name()).write(issuer.0, position, &EraseProgress::OwnerFenced(fence)).await?;
    keys.publish().await?;
    super::scope_ground::after_settlement_input(opener, issuer.0, position, None).await?;
    Ok(())
}

/// Every purge log the node that seats `shard`, a shard of `issuer`'s database whose stream lives in `database`, still owes
/// (R60 RE5(a)): for each erase entry of `issuer`'s ledger that closed units and lists `database` among its shards, the
/// completed purge passes whose claims named `database` among the placed owners that await a checkpoint and whose completion
/// it has not logged ([`rtdb_erasure::progress::EraseEvidence::owed_purge_logs`]). The shard logs them into its own head
/// ([`rtdb_shard::ShardWriter::log_purge_completions`]) and the marks are recorded among the erase's progress records; the
/// seat then writes its root, which a later pass of the erase job witnesses. A shard host calls it with
/// [`report_owed_shard_fences`], so a restart before the report loses nothing: what is owed is read from the ledger and the
/// progress records.
pub async fn report_owed_purge_logs(
    opener: &rtdb_writer::DatabaseOpener, shard: &mut rtdb_shard::ShardWriter, database: Uuid, issuer: Db,
) -> Result<()> {
    use rtdb_erasure::progress::{EraseProgress, EraseProgressRecords};
    use rtdb_fold_persisted::ledger::erase_ledger;
    use rtdb_unit_store::{crypt::lineage_secrets, keyrings::PublicationKeys, publication::UploadTag};

    let store = opener.store();
    let domain = opener.domain_name();
    let progress = EraseProgressRecords::new(store.as_ref(), domain);
    let mut pending = None;
    for position in erase_ledger::listed(store.as_ref(), domain, issuer.0).await? {
        let Some(entry) = erase_ledger::written_entry(store.as_ref(), domain, issuer.0, position).await? else { continue };
        // Only an erase by unit whose entry names this shard's database is rewritten there.
        let names_own = entry.shards.contains(database.as_bytes());
        if !names_own || entry.units.is_empty() { continue; }
        let passes = progress.evidence(issuer.0, position).await?.owed_purge_logs(database.as_bytes());
        if passes.is_empty() { continue; }
        let logged = async {
            let units = entry.units.iter().copied().collect();
            let marks = shard.log_purge_completions(database, issuer.0, rtdb_value::coord::Version(position), units, &passes).await?;
            let lineage = lineage_secrets::lineage_of(store.as_ref(), issuer.0).await?;
            let keys = Arc::new(PublicationKeys::new(Arc::clone(opener.units().keys()), rtdb_keys::names::LineageId(*lineage.as_bytes())));
            let marking = opener.units().sealing(Arc::clone(&keys), UploadTag::erase_job(Arc::clone(store), issuer.0, position));
            let records = EraseProgressRecords::new(&marking, domain);
            for mark in marks {
                records.write(issuer.0, position, &EraseProgress::PurgeLogged(mark)).await?;
            }
            keys.publish().await?;
            super::scope_ground::after_settlement_input(opener, issuer.0, position, None).await?;
            Ok::<(), Anomaly>(())
        }.await;
        if let Err(error) = logged {
            pending.get_or_insert(error);
        }
    }
    pending.map_or(Ok(()), Err)
}

/// Every mask fence the node that seats `shard`, a shard of `issuer`'s database whose stream lives in `database`, still owes
/// (SHARD-v2 R52, R53): each erase entry of `issuer`'s ledger that closed units and lists `database` among its shards, and
/// for which `database` has no witness among the erase's progress records, is reported by [`report_shard_fence`]. A shard
/// host calls it with [`report_owed_shard_kept_totals`], so a restart before the report loses nothing: what is owed is read
/// from the ledger and the progress records. An entry whose erase the shard has not applied is refused retryably by the
/// shard, and does not hold back the others.
pub async fn report_owed_shard_fences(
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
        if entry.units.is_empty() || !entry.shards.contains(database.as_bytes()) { continue; }
        if progress.evidence(issuer.0, position).await?.fenced_owners(&own, rtdb_value::coord::Version(position)).is_some() { continue; }
        if let Err(error) = report_shard_fence(opener, shard, database, issuer, position).await {
            pending.get_or_insert(error);
        }
    }
    pending.map_or(Ok(()), Err)
}

fn scope_job_pending(what: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::SCOPE_JOB_PENDING, format!("A scoped-erase job waits: {what}"))
}

fn owner_fence_pending() -> Anomaly {
    Anomaly::from_code(rtdb_writer::errors::OWNER_FENCE_PENDING, "The erase still needs every shard database to fence its writes and flush against the committed family mask")
}

fn carry_confirmation_pending() -> Anomaly {
    Anomaly::from_code(rtdb_writer::errors::KEPT_TOTAL_UNCONFIRMED, "The erase still needs its kept totals confirmed by every shard database")
}

fn purge_log_pending() -> Anomaly {
    Anomaly::from_code(rtdb_erasure::errors::ERASE_CHECKPOINT_PENDING,
        "The erase still needs each placed owner it rewrote to log the rewrite and a durable root of the owner to record it")
}

fn router_retirement_pending() -> Anomaly {
    Anomaly::from_code(rtdb_index::errors::STAGED_INDEX_UNCOVERED, "The erase still needs its router retirements committed")
}

#[async_trait]
impl PoolDueWork for NodePoolDueWork {
    async fn maintain(&self, db: Db, work: &MaintenanceWork) -> Result<FireOutcome> {
        let peers = self.family_peers.as_ref().ok_or_else(|| {
            Anomaly::from_code(crate::errors::DUE_EXECUTOR, "The maintenance claim has no writer route")
        })?;
        peers.maintain(db, work).await
    }

    async fn erase(&self, db: Db) -> Result<()> {
        let time = KeeperTime::new(&self.log.database(db.0));
        self.databases.collection().run_erasures(self.databases.opener(), &time, db.0).await.map(drop)
    }

    async fn after_erase_owed(&self, issuer: Db, after: &AfterErase) -> Result<bool> {
        use rtdb_erasure::progress::EraseProgressRecords;
        use rtdb_fold_persisted::ledger::erase_ledger;

        let opener = self.databases.opener();
        let store = opener.store();
        let domain = opener.domain_name();
        let Some(entry) = erase_ledger::written_entry(store.as_ref(), domain, issuer.0, after.position).await? else { return Ok(false) };
        let evidence = EraseProgressRecords::new(store.as_ref(), domain).evidence(issuer.0, after.position).await?;
        let models = match after.owed {
            OwedAfterErase::RouterRetirement => self.erased_models(issuer, after.position, &entry).await?,
            OwedAfterErase::KeptTotals | OwedAfterErase::OwnerFence | OwedAfterErase::PurgeLog => Default::default(),
        };
        if !owed_after_erase(after, &evidence, &models, &entry.kept_totals) {
            return Ok(false);
        }
        if after.owed == OwedAfterErase::RouterRetirement && !retirement_ready(&erase_members(issuer, &entry), &evidence) {
            return Err(router_retirement_pending());
        }
        // R60 RE5(a): a purge log is owed only while the erase's purge receipt has not landed, which a rewrite recorded at a
        // later position of the issuer may have settled.
        if after.owed == OwedAfterErase::PurgeLog {
            let site = opener.reader_database(issuer.0).await?.erase_site().await?;
            if rtdb_database::purge_landed(&site, after.position).await? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    async fn after_erase(&self, issuer: Db, after: &AfterErase) -> Result<()> {
        use rtdb_erasure::progress::{EraseProgress, EraseProgressRecords};
        use rtdb_fold_persisted::ledger::erase_ledger;
        use rtdb_unit_store::{keyrings::PublicationKeys, publication::UploadTag};
        use rtdb_value::coord::Version;

        let opener = self.databases.opener();
        let store = opener.store();
        let domain = opener.domain_name();
        let entry = erase_ledger::written_entry(store.as_ref(), domain, issuer.0, after.position).await?
            .ok_or_else(|| after_erase_pending(after.owed))?;
        let seated = self.acts.residency().get(issuer).and_then(|tenancy| tenancy.held())
            .ok_or_else(|| after_erase_pending(after.owed))?;
        let writer = seated.seat.writer();
        let head = writer.confirmed_head().await?;
        let keys = Arc::new(PublicationKeys::new(Arc::clone(opener.units().keys()), head.meta.lineage_id()));
        let marking = opener.units().sealing(Arc::clone(&keys), UploadTag::erase_job(Arc::clone(store), issuer.0, after.position));
        let progress = EraseProgressRecords::new(&marking, domain);
        let erased_at = Version(after.position);
        match after.owed {
            OwedAfterErase::RouterRetirement => {
                // The issuer and every shard database the entry names each retire the models they hold (SHARD-v2
                // ix-routers): the writer retires on every shard it runs, home included, and witnesses each database.
                let models = self.erased_models(issuer, after.position, &entry).await?;
                for witness in writer.retire_erased_routers(erased_at, erase_members(issuer, &entry), models).await? {
                    progress.write(issuer.0, after.position, &EraseProgress::RouterRetired(witness)).await?;
                }
            }
            OwedAfterErase::KeptTotals => {
                // Each owner shard confirms the totals for the places it owns (SHARD-v2 ix-guard, R28).
                let shards = entry.shards().into_iter().collect();
                for total in writer.confirm_kept_totals(erased_at, shards, entry.kept_totals.clone()).await? {
                    progress.write(issuer.0, after.position, &EraseProgress::KeptTotal(total)).await?;
                }
            }
            OwedAfterErase::OwnerFence => {
                // Each owner shard fences its writes and flush against the committed family mask once it applied the erase
                // (SHARD-v2 R52, R53), and witnesses it under the database its stream lives in.
                let shards = entry.shards().into_iter().collect();
                for fence in writer.fence_owners(erased_at, shards).await? {
                    progress.write(issuer.0, after.position, &EraseProgress::OwnerFenced(fence)).await?;
                }
            }
            OwedAfterErase::PurgeLog => {
                // R60 RE5(a): the owner logs each completed rewrite of it that awaits a checkpoint into its own head, the
                // writer roots it, and the log is recorded; a later pass of the erase job witnesses the root.
                let evidence = EraseProgressRecords::new(store.as_ref(), domain).evidence(issuer.0, after.position).await?;
                let passes = evidence.owed_purge_logs(after.database.as_bytes());
                if !passes.is_empty() {
                    let units = entry.units.iter().copied().collect();
                    let owed = std::collections::BTreeMap::from([(after.database, passes)]);
                    for mark in writer.log_purges(erased_at, units, owed).await? {
                        progress.write(issuer.0, after.position, &EraseProgress::PurgeLogged(mark)).await?;
                    }
                }
            }
        }
        keys.publish().await?;
        super::scope_ground::after_settlement_input(opener, issuer.0, after.position, None).await?;
        // A shard another node runs reports for itself ([`report_owed_shard_routers`], [`report_owed_shard_kept_totals`]):
        // the due stays owed until its owner's witness is recorded.
        if self.after_erase_owed(issuer, after).await? {
            return Err(after_erase_pending(after.owed));
        }
        Ok(())
    }

    async fn scope_freeze_debt(&self, issuer: Db, due: &ScopeJobDue) -> Result<rtdb_shard::FreezeDebt> {
        rtdb_shard::read_freeze_debt(self.databases.opener(), self.log.database(issuer.0), due).await
    }

    async fn scope_now(&self, issuer: Db) -> Result<rtdb_value::timestamp::Timestamp> {
        Ok(KeeperTime::new(&self.log.database(issuer.0)).witness().await?.lower())
    }

    async fn scope_purge_ready(&self, issuer: Db, due: &ScopeJobDue) -> Result<bool> {
        if due.job != OwedScope::Compaction {
            return Ok(true);
        }
        // A compaction follows the erase it was armed for, once its purge receipt landed: read from the ledger and the progress
        // records through a reader of the issuer, so a database that is parked stays so until the receipt is there.
        let site = self.databases.opener().reader_database(issuer.0).await?.erase_site().await?;
        rtdb_database::purge_landed(&site, due.erase).await
    }

    async fn scope_compaction_debt(&self, issuer: Db, due: &ScopeJobDue) -> Result<rtdb_shard::CompactionDebt> {
        rtdb_shard::read_compaction_debt(self.databases.opener(), self.log.database(issuer.0), due).await
    }

    async fn scope_job(&self, issuer: Db, due: &ScopeJobDue) -> Result<ScopeJobLeft> {
        let local = self.acts.residency().get(issuer).and_then(|tenancy| tenancy.held());
        let left = match (&local, &self.family_peers) {
            (Some(seated), _) => super::scope_ground::run(seated.seat.writer(), self.databases.opener(), issuer.0, due).await?,
            (None, Some(peers)) => peers.scope_job_at_home(issuer, due).await?,
            (None, None) => return Err(scope_job_pending("the due has no route to the current Home writer")),
        };
        if left != ScopeJobLeft::Elsewhere || due.owner == ShardId::HOME {
            return Ok(left);
        }
        let Some(peers) = &self.family_peers else { return Ok(left) };
        let placement = if let Some(seated) = local {
            let Some(reads) = seated.seat.writer().shard_reads().await? else { return Ok(left) };
            reads.placement
        } else {
            let log = self.log.database(issuer.0);
            let observed = log.head().await.map_err(log_error)?;
            if !matches!(&observed.value, Head::Hot { .. }) { return Ok(left) }
            let opener = self.databases.opener();
            let buffers = opener.buffers();
            let reader = opener.reader_at_head(log, observed, buffers.object_store().as_ref(), None).await?;
            reader.confirmed_head().await?.meta.shard_placement().clone()
        };
        if placement.stream_of(due.owner).is_none_or(|stream| stream.database() != due.database) {
            return Ok(left);
        }
        let (Some(node), Some(epoch)) = (placement.seat_of(due.owner), placement.epoch(due.owner))
            else { return Ok(left) };
        let owner = rtdb_maintenance::jobs::CatalogSeat { shard: due.owner, epoch, node: node.to_owned() };
        peers.scope_job_at_seat(issuer, owner, *due).await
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
        let Some(holders) = self.current_deadline_owner(home, &row.table, &row.row_key).await? else {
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
        match holders {
            SlotHolders::One(shard, database) => Ok(DeadlineHolder { database, moved: shard != armed_by }),
            // SHARD-v2 R73: a split reaction member place's custody slots are each custodian's own, and the due's event lies
            // in at most one of them: the due fires there. Where none holds it, its firing ended (consumed, covered, or
            // reconciled away by a handoff), a quiet end at the armer's custodian, or the first where the armer holds none.
            SlotHolders::Custodians(custodians) => {
                let timer = rtdb_fold_persisted::row_deadlines::RowDeadlineTimer::from(row);
                for (_, database) in &custodians {
                    if row_deadlines::holds_event(&self.registers, &self.log, &self.pool, *database, &timer).await? {
                        return Ok(DeadlineHolder::at(*database));
                    }
                }
                let quiet = custodians.iter().find(|(shard, _)| *shard == armed_by).or(custodians.first())
                    .map(|(_, database)| *database).unwrap_or(home);
                Ok(DeadlineHolder::at(quiet))
            }
        }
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
            let time = KeeperTime::new(&log).witness().await?;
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

/// A due handler supplied by the database runtime.
#[async_trait::async_trait]
pub trait DueExtension: Send + Sync {
    async fn fire(&self, executor: &NodeDueExecutor, issuer: Db, due: &ScopeJobDue) -> Result<FireOutcome>;
}

/// The existing placed scoped-erase handler.
pub struct PlacedScopeJobs;

#[async_trait::async_trait]
impl DueExtension for PlacedScopeJobs {
    async fn fire(&self, executor: &NodeDueExecutor, issuer: Db, due: &ScopeJobDue) -> Result<FireOutcome> {
        executor.fire_placed_scope_job(issuer, due).await
    }
}

/// Construction parts for [`NodeDueExecutor`].
pub struct NodeDueParts {
    pub extension: Option<&'static dyn DueExtension>,
    pub cell: Cell,
    pub pool: Pool,
    pub acts: Arc<LifecycleActs>,
    pub registers: Registers,
    pub log: PoolLog,
    pub work: Arc<dyn PoolDueWork>,
    /// Where a claimed `register_disposal` invitation's registers are disposed: the control process
    /// ([`super::ControlRegisterDisposal`]), whose role holds the cell-scope deletes a node's does not.
    pub disposal: Arc<dyn RegisterDisposal>,
}

/// Passive node [`DueExecutor`] wired into [`DueRunner`](super::DueRunner).
pub struct NodeDueExecutor {
    extension: Option<&'static dyn DueExtension>,
    cell: Cell,
    pool: Pool,
    acts: Arc<LifecycleActs>,
    registers: Registers,
    log: PoolLog,
    work: Arc<dyn PoolDueWork>,
    disposal: Arc<dyn RegisterDisposal>,
}

impl NodeDueExecutor {
    pub fn new(parts: NodeDueParts) -> Self {
        Self {
            extension: parts.extension,
            cell: parts.cell,
            pool: parts.pool,
            acts: parts.acts,
            registers: parts.registers,
            log: parts.log,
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

    /// Fires `after`, a follow-up the erase of `issuer` owes (SHARD-v2 R52, R53), at the writer of the owner that owes
    /// it: a follow-up whose owner's witness is recorded is done without waking anything; else the issuer's writer, which
    /// runs every shard of its process and home, is reached here, waking a cold or suspended database for it as a due that
    /// reaches a writer does, under a transient erase-only seat that parks again once the follow-up ran.
    async fn fire_after_erase(&self, issuer: Db, after: &AfterErase) -> Result<FireOutcome> {
        if !self.work.after_erase_owed(issuer, after).await? {
            return Ok(FireOutcome::Done);
        }
        match self.classify_head(issuer).await? {
            HeadFireState::EndDropped | HeadFireState::EndMoved | HeadFireState::OtherEnd => return Ok(FireOutcome::Superseded),
            HeadFireState::Hot | HeadFireState::Cold | HeadFireState::Suspended => {}
        }
        if self.acts.residency().get(issuer).and_then(|tenancy| tenancy.held()).is_none() {
            let _ = self.acts.wake(issuer, false, SeatKind::Erasure).await?;
        }
        let ran = self.work.after_erase(issuer, after).await;
        let transient = self.acts.residency().get(issuer).and_then(|tenancy| tenancy.held()).is_some_and(|seated| seated.transient_erase());
        if transient {
            let parking = self.acts.park(issuer).await;
            ran?;
            parking?;
        } else {
            ran?;
        }
        Ok(FireOutcome::Done)
    }

    /// Fires `due`, a scoped-erase job of `issuer` (SHARD-v2 §5.1 R56), at the writer of the owner that owes it: the issuer's writer,
    /// which runs every shard of its process and home, is reached here, waking a cold or suspended database for it as a due that
    /// reaches a writer does, under a transient erase-only seat that parks again once the job ran. A compaction whose erase has not
    /// purged waits before anything is woken. A job with work left asks again at the instant it comes due on the
    /// keeper-witnessed clock, or at the escalation ceiling where it has none.
    async fn fire_scope_job(&self, issuer: Db, due: &ScopeJobDue) -> Result<FireOutcome> {
        match self.classify_head(issuer).await? {
            HeadFireState::EndDropped | HeadFireState::EndMoved | HeadFireState::OtherEnd => return Ok(FireOutcome::Superseded),
            HeadFireState::Hot | HeadFireState::Cold | HeadFireState::Suspended => {}
        }
        if due.job == OwedScope::HoldFenceClose {
            return self.fire_hold_fence_close(issuer, due).await;
        }
        let extension = self.extension.ok_or_else(|| Anomaly::from_code(
            rtdb_writer::errors::SHARD_UNSUPPORTED, "The due work requires its runtime extension",
        ))?;
        extension.fire(self, issuer, due).await
    }

    async fn fire_placed_scope_job(&self, issuer: Db, due: &ScopeJobDue) -> Result<FireOutcome> {
        use rtdb_shard::{CompactionDebt, FreezeDebt};
        let compaction = due.job == OwedScope::Compaction;
        let already_clean = if compaction {
            match self.work.scope_compaction_debt(issuer, due).await {
                Ok(CompactionDebt::Superseded) => return Ok(FireOutcome::Superseded),
                Ok(CompactionDebt::AwaitingListing) => return Ok(FireOutcome::NotYet),
                Ok(CompactionDebt::Clean) => true,
                Ok(CompactionDebt::Owed | CompactionDebt::Reroot) => false,
                Err(error) => {
                    tracing::debug!(%issuer, erase = due.erase, code = error.code.name, "Scope job awaits the durable owner head and root");
                    return Ok(FireOutcome::NotYet);
                }
            }
        } else {
            match self.work.scope_freeze_debt(issuer, due).await {
                Ok(FreezeDebt::Superseded) => return Ok(FireOutcome::Superseded),
                Ok(FreezeDebt::AwaitingListing) | Err(_) => return Ok(FireOutcome::NotYet),
                Ok(FreezeDebt::Clean) => return Ok(FireOutcome::Done),
                Ok(FreezeDebt::DueAt(at)) if at > self.work.scope_now(issuer).await? => {
                    return Ok(FireOutcome::Later { at: crate::due_queue::pacing_millis(at.0) });
                }
                Ok(FreezeDebt::DueAt(_)) => false,
            }
        };
        match self.work.scope_purge_ready(issuer, due).await {
            Ok(true) => {}
            Ok(false) => return Ok(FireOutcome::NotYet),
            Err(error) => {
                tracing::debug!(%issuer, erase = due.erase, code = error.code.name, "Scope job awaits readable purge evidence");
                return Ok(FireOutcome::NotYet);
            }
        }
        if already_clean {
            return Ok(FireOutcome::Done);
        }
        if self.acts.residency().get(issuer).and_then(|tenancy| tenancy.held()).is_none() {
            self.acts.wake(issuer, false, SeatKind::Erasure).await?;
        }
        let ran = self.work.scope_job(issuer, due).await;
        let transient = self.acts.residency().get(issuer).and_then(|tenancy| tenancy.held()).is_some_and(|seated| seated.transient_erase());
        let left = if transient {
            let parking = self.acts.park(issuer).await;
            let left = ran?;
            parking?;
            left
        } else {
            ran?
        };
        if compaction && left == ScopeJobLeft::Nothing {
            return Ok(match self.work.scope_compaction_debt(issuer, due).await? {
                CompactionDebt::Superseded => FireOutcome::Superseded,
                CompactionDebt::Clean => FireOutcome::Done,
                CompactionDebt::Owed | CompactionDebt::Reroot | CompactionDebt::AwaitingListing => FireOutcome::NotYet,
            });
        }
        if !compaction && left == ScopeJobLeft::Nothing {
            return Ok(match self.work.scope_freeze_debt(issuer, due).await? {
                FreezeDebt::Superseded => FireOutcome::Superseded,
                FreezeDebt::Clean => FireOutcome::Done,
                FreezeDebt::DueAt(at) => FireOutcome::Later { at: crate::due_queue::pacing_millis(at.0) },
                FreezeDebt::AwaitingListing => FireOutcome::NotYet,
            });
        }
        if left == ScopeJobLeft::Elsewhere {
            return self.later_owner_scope_job(issuer).await;
        }
        Ok(match left {
            ScopeJobLeft::Nothing => FireOutcome::Done,
            ScopeJobLeft::Until(micros) => FireOutcome::Later { at: crate::due_queue::pacing_millis(micros) },
            ScopeJobLeft::Waiting | ScopeJobLeft::Elsewhere => FireOutcome::NotYet,
        })
    }

    /// §2.10-H.2.5: the issuer's Home runs its `HoldFenceClose` firing, woken for it under a transient erase-only seat where it is
    /// parked; while an instance of the issuer still stands, the due fires again after ρ. An ended issuer holds none (H.19 U7),
    /// so its due is superseded above.
    async fn fire_hold_fence_close(&self, issuer: Db, due: &ScopeJobDue) -> Result<FireOutcome> {
        // No purge receipt gates this job: the Home is woken for it at once (the instance it judges is the debt).
        let acts = &self.acts;
        if acts.residency().get(issuer).and_then(|tenancy| tenancy.held()).is_none() {
            acts.wake(issuer, false, SeatKind::Erasure).await?;
        }
        let ran = self.work.scope_job(issuer, due).await;
        let transient = self.acts.residency().get(issuer).and_then(|tenancy| tenancy.held()).is_some_and(|seated| seated.transient_erase());
        let left = if transient {
            let parking = self.acts.park(issuer).await;
            let left = ran?;
            parking?;
            left
        } else {
            ran?
        };
        Ok(match left {
            ScopeJobLeft::Nothing => FireOutcome::Done,
            ScopeJobLeft::Elsewhere => return self.later_owner_scope_job(issuer).await,
            ScopeJobLeft::Until(micros) => FireOutcome::Later { at: crate::due_queue::pacing_millis(micros) },
            ScopeJobLeft::Waiting => {
                let now = self.work.scope_now(issuer).await?;
                FireOutcome::Later { at: crate::due_queue::pacing_millis(now.0.saturating_add(HOLD_FENCE_CLOSE_EVERY_MICROS)) }
            }
        })
    }

    async fn later_owner_scope_job(&self, issuer: Db) -> Result<FireOutcome> {
        let now = self.work.scope_now(issuer).await?;
        Ok(FireOutcome::Later { at: crate::due_queue::pacing_millis(now.0.saturating_add(5_000_000)) })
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
    async fn holds_due_for_move(&self, db: Db) -> Result<bool> {
        if self.registers.control_records().holds_incoming_dues(&self.cell, &self.pool, db).await? {
            return Ok(true);
        }
        match self.log.database(db.0).head().await {
            Ok(head) => Ok(head.pool != self.log.scope.pool),
            Err(Refusal::NotFound) => Ok(false),
            Err(error) => Err(log_error(error)),
        }
    }

    async fn head_state(&self, db: Db) -> Result<HeadFireState> {
        self.classify_head(db).await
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

    async fn maintain(&self, db: Db, work: &MaintenanceWork) -> Result<FireOutcome> {
        match self.classify_head(db).await? {
            HeadFireState::Hot | HeadFireState::Cold => self.work.maintain(db, work).await,
            HeadFireState::Suspended => Ok(FireOutcome::Deferred),
            HeadFireState::EndMoved => Ok(FireOutcome::Rerouted),
            HeadFireState::EndDropped | HeadFireState::OtherEnd => Ok(FireOutcome::Superseded),
        }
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
            DuePurpose::AfterErase(after) => self.fire_after_erase(db, after).await,
            DuePurpose::ScopeJob { due, .. } => self.fire_scope_job(db, due).await,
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
            DuePurpose::RowDeadline(_) => {
                Err(Anomaly::from_code(crate::errors::DUE_EXECUTOR, "Row deadlines are dispatched directly by DueRunner"))
            }
        }
    }

    async fn dispose_registers(&self, claimed: &crate::due_queue::DueMarker) -> Result<Disposal> {
        self.disposal.dispose(claimed).await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use rtdb_erasure::progress::EraseEvidence;
    use rtdb_index::{generation::RouterRetirement, kept_total::KeptTotalIdentity};
    use rtdb_value::{coord::Version, id::{Iid, TableRef}};

    use super::*;

    fn after(owed: OwedAfterErase, database: Uuid) -> AfterErase {
        AfterErase { position: 9, owed, owner: DueTarget::Shard(ShardId(2)), placed: 7, database }
    }

    fn total(database: Uuid) -> KeptTotalIdentity {
        KeptTotalIdentity { database: *database.as_bytes(), table: TableRef::new("public", "t"), index: "count".into(), generation: 1, projection: [3; 32] }
    }

    #[test]
    fn a_replayed_router_retirement_is_settled_by_its_owners_witness_alone() {
        let (owner, other) = (Uuid::from_u128(2), Uuid::from_u128(3));
        let model = Iid([5; 16]);
        let models = BTreeSet::from([model]);
        let retirement = after(OwedAfterErase::RouterRetirement, owner);
        let mut evidence = EraseEvidence::default();
        assert!(owed_after_erase(&retirement, &evidence, &models, &BTreeSet::new()));
        evidence.router_retirements.insert(RouterRetirement { database: *other.as_bytes(), model, retired_at: Version(10) });
        assert!(owed_after_erase(&retirement, &evidence, &models, &BTreeSet::new()), "another database's witness is not the owner's");
        evidence.router_retirements.insert(RouterRetirement { database: *owner.as_bytes(), model, retired_at: Version(9) });
        assert!(owed_after_erase(&retirement, &evidence, &models, &BTreeSet::new()), "a retirement at the erase's own version is not after it");
        evidence.router_retirements.insert(RouterRetirement { database: *owner.as_bytes(), model, retired_at: Version(10) });
        assert!(!owed_after_erase(&retirement, &evidence, &models, &BTreeSet::new()), "the due fired again finds the witness: a no-op");
    }

    #[test]
    fn a_replayed_kept_total_confirmation_is_settled_by_its_owners_confirmation() {
        let owner = Uuid::from_u128(2);
        let kept = BTreeSet::from([total(Uuid::from_u128(1))]);
        let confirmation = after(OwedAfterErase::KeptTotals, owner);
        let mut evidence = EraseEvidence::default();
        assert!(owed_after_erase(&confirmation, &evidence, &BTreeSet::new(), &kept));
        evidence.kept_totals.insert(total(owner));
        assert!(!owed_after_erase(&confirmation, &evidence, &BTreeSet::new(), &kept), "the owner's confirmation settles it");
    }

    #[test]
    fn a_router_retirement_waits_for_every_member_covered_and_the_landings_judged() {
        let (issuer, shard) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let members = BTreeSet::from([issuer, shard]);
        let mut evidence = EraseEvidence::default();
        evidence.covered.insert(issuer, 4);
        assert!(!retirement_ready(&members, &evidence), "a shard database not covered yet");
        evidence.covered.insert(shard, 4);
        assert!(retirement_ready(&members, &evidence));
        evidence.landed.insert("landing".into());
        assert!(!retirement_ready(&members, &evidence), "an unjudged landing");
    }
}
