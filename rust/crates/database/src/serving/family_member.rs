//! Binding pages over one settled family member, under the ordinary answer lease.

use std::{collections::{BTreeMap, BTreeSet}, num::NonZeroU32, sync::Arc};

use rtdb_format::log_record::shard::ShardId;
use rtdb_history::certificate::Selection;
use rtdb_log::{DatabaseLog, log_error, restorable_floor::RestorableFloor};
use rtdb_shard::{
    FamilyMemberOwnerPage, FamilyMemberOwnerPoint, FamilyMemberOwnerPointRead, FamilyMemberOwnerRead,
    FamilyMemberPage, FamilyMemberPoint, FamilyMemberPoints, LogShardDatabases, ReadLease, ShardPort,
};
use rtdb_typed::{
    erase::binding::{self, BindingRef, DescendantBindingProbe, SubjectHit, SubjectScan, require_subject_routes},
    filter::Predicate,
    read::{ReadBinding, SubjectCandidatePosition},
};
use rtdb_unit_store::{HeldView, ReadContext};
use rtdb_value::{
    cell::{Cell, CellRange},
    coord::{Cut, DatabaseId, TimedCut, Version},
    error::{Anomaly, Code, Kind, Result, UnsupportedKind},
    hash::Digest,
    labels::{DecisionVisibility, ProtectedRowUnreadable, ReaderScope},
    timestamp::Timestamp,
};
use rtdb_writer::DatabaseOpener;
use tokio_util::sync::CancellationToken;

use crate::{
    ReadAdmission,
    feeds::{AdapterReadDelivery, certificate_bindings, family_subject_rows},
    read_capture::CapturedHead,
    read_files::DatabaseFiles,
    serving::HostedDatabase,
    visibility::visibility_at_cut,
};

pub const CROSS_POOL: Code = Code::new(
    "typed.family-subject-scan.cross-pool",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);

/// How this request reached the member. A dormant read has already opened its checked,
/// read-only head without installing a seat.
#[derive(Clone, Copy)]
pub enum MemberRead {
    Writer,
    Dormant,
}

#[derive(Clone, Debug, Default)]
pub struct MemberSubjectPosition {
    pub table: u32,
    pub part: u32,
    pub after: Option<SubjectCandidatePosition>,
}

pub enum MemberSubjectWork {
    Intake,
    Scan { ceiling: u64, position: MemberSubjectPosition, rows: NonZeroU32 },
}

#[derive(Default)]
pub struct MemberSubjectPage {
    pub ceiling: u64,
    pub hits: Vec<SubjectHit>,
    pub next: Option<MemberSubjectPosition>,
    pub custody_edep: Option<u64>,
    pub placed: bool,
    pub rows_scanned: u32,
}

/// The member's pool-scoped durable history, available even when it has no writer.
pub struct FamilySubjectHistory {
    opener: DatabaseOpener,
    log: DatabaseLog,
}

impl FamilySubjectHistory {
    pub fn new(opener: DatabaseOpener, log: DatabaseLog) -> Self {
        Self { opener, log }
    }
}

/// A grant already bound to this member and logical request by the receiving service.
#[async_trait::async_trait]
pub trait FamilySubjectGrant: Sync {
    fn reader_scope(&self) -> ReaderScope;
    fn mark_principal(&self) -> Option<Digest>;

    /// Check the delegated grant's lifetime and current member audience, tenant and pool.
    async fn check(&self) -> Result<()>;
}

/// Receiving authority for the signed Write delegation and its ordered binding keys.
#[async_trait::async_trait]
pub trait FamilyPointGrant: Sync {
    fn mark_principal(&self) -> Digest;

    async fn check_write(&self, ordinal: usize, binding: &BindingRef) -> Result<()>;
}

fn incomplete() -> Anomaly {
    Anomaly::from_code(
        rtdb_writer::errors::INCOMPLETE,
        "The family member has no settled coverage at its intake ceiling",
    )
}

fn require_floor(position: u64, floor: u64) -> Result<()> {
    if position < floor {
        return Err(Anomaly::from_code(
            rtdb_writer::errors::CUT_RETIRED,
            "The member cut is below the owner's live history floor",
        )
        .with_context("position", position.into())
        .with_context("floor", floor.into()));
    }
    Ok(())
}

async fn check_owner_floor(
    history: &FamilySubjectHistory, databases: &LogShardDatabases, database: uuid::Uuid, at: Version,
) -> Result<DatabaseLog> {
    let log = if database == history.log.database() {
        history.log.clone()
    } else {
        databases.log_of(database).await?
    };
    if log.db.pool != history.log.db.pool {
        return Err(Anomaly::from_code(CROSS_POOL, "A family member owner belongs to another pool"));
    }
    let observed = log.observe_head().await.map_err(log_error)?;
    rtdb_log::checked_head(&log, &observed.head.value)?;
    let floor = RestorableFloor::from_head(&observed.head).map_err(log_error)?;
    require_floor(at.0, floor.position)?;
    Ok(log)
}

/// Runs on the logical member's receiving node and opens the certified owner roots passively.
struct OwnerReader<'a> {
    history: &'a FamilySubjectHistory,
    databases: &'a LogShardDatabases,
    home: &'a CapturedHead,
    selection: &'a Selection,
    admission: &'a ReadAdmission,
    storage: &'a DatabaseFiles,
    context: &'a ReadContext,
    cut: TimedCut,
    after: Option<SubjectCandidatePosition>,
    rows: NonZeroU32,
}

#[async_trait::async_trait]
impl<'a> FamilyMemberOwnerRead for OwnerReader<'a> {
    type Delegation = &'a dyn FamilySubjectGrant;
    type Admission = (Arc<CapturedHead>, ReaderScope, TimedCut);
    type Page = crate::feeds::SubjectPart;

    async fn admit_owner(
        &self,
        grant: &Self::Delegation,
        page: &FamilyMemberOwnerPage<'_>,
    ) -> Result<Self::Admission> {
        grant.check().await?;
        if page.ceiling != self.cut.basis
            || self.selection.tables != [page.table]
            || !self
                .selection
                .windows
                .iter()
                .any(|window| window.covers(&page.window))
            || page.certificate.version() != page.ceiling.position()
            || page.certificate.owner_database(page.owner) != Some(page.owner_database)
        {
            return Err(ProtectedRowUnreadable.into());
        }
        let at = page.ceiling.version();
        self.admission.require_cut(at.0)?;
        // A composed merge can retain the old owner's rows in Home's root.
        let composed = self
            .home
            .shard_placement()
            .merged_stream(page.owner_database)
            .is_some_and(|merge| {
                at.0 < merge.place()
                    && (merge.ended().is_some()
                        || self
                            .home
                            .state()
                            .catalog()
                            .merge_composed(Version(merge.place())))
            });
        let storage_db = if composed {
            self.history.log.database()
        } else {
            page.owner_database
        };
        check_owner_floor(self.history, self.databases, storage_db, at).await?;
        let owner = self
            .databases
            .archive_owner_head(
                &self.history.opener,
                self.home.state(),
                page.certificate,
                page.owner,
            )
            .await?;
        let owner = Arc::new(self.admission.admit_owner(&owner.into()));
        owner.fold().meta.check_retained_version(at)?;
        owner.check_not_undone(at.0)?;
        let owner_context = self
            .context
            .clone()
            .with_held_view(HeldView::new(owner.clone()));
        let storage = self.storage.with_read_context(&owner_context);
        let system_time = storage
            .recorded_time(&owner, at.0)
            .await?
            .map_or(self.cut.system_time, |time| self.cut.system_time.max(time));
        if system_time < owner.history_floor() {
            return Err(Anomaly::from_code(
                rtdb_writer::errors::CUT_RETIRED,
                "The member cut is below the owner's retained history",
            )
            .with_context("position", at.0.into()));
        }
        let owner_basis = Cut::new(owner.cut().basis.database_id(), at.0);
        let predicate = &page.query.predicate;
        let table = predicate.table.table_ref();
        let visibility =
            visibility_at_cut(&owner, &table, owner_basis).map(|column| column.column.as_str());
        let scope = grant.reader_scope();
        require_subject_routes(&scope, visibility, &predicate.places, &predicate.families)?;
        Ok((
            owner,
            scope,
            TimedCut {
                basis: page.ceiling,
                system_time,
            },
        ))
    }

    async fn read_owner(
        &self,
        (owner, scope, cut): Self::Admission,
        page: &FamilyMemberOwnerPage<'_>,
    ) -> Result<Self::Page> {
        let context = self
            .context
            .clone()
            .with_held_view(HeldView::new(owner.clone()));
        let storage = self.storage.with_read_context(&context);
        family_subject_rows(
            self.home,
            &owner,
            &storage,
            cut,
            &scope,
            page.query.clone(),
            Some(page.window),
            self.after.clone(),
            self.rows,
        )
        .await
    }
}

type ProbeBasis = BTreeMap<DatabaseId, Version>;

struct PointReader<'a> {
    history: &'a FamilySubjectHistory,
    databases: &'a LogShardDatabases,
    home: &'a CapturedHead,
    admission: &'a ReadAdmission,
    storage: &'a DatabaseFiles,
    context: &'a ReadContext,
    bindings: &'a [BindingRef],
    birth: Version,
    basis: &'a ProbeBasis,
    cut: TimedCut,
    table_oid: u32,
    port: Option<Arc<dyn ShardPort>>,
    owners: tokio::sync::Mutex<BTreeMap<(ShardId, uuid::Uuid), Arc<PointHistory>>>,
}

struct PointHistory {
    head: Arc<CapturedHead>,
    retention: Option<ReadLease>,
}

impl PointReader<'_> {
    async fn require_batch_retained(self) -> Result<()> {
        let at = self.cut.basis.version();
        let owners = self.owners.into_inner();
        let databases = owners.keys().map(|&(_, database)| database)
            .chain(std::iter::once(self.history.log.database())).collect::<BTreeSet<_>>();
        for database in databases {
            check_owner_floor(self.history, self.databases, database, at).await?;
        }
        for history in owners.values() {
            if let Some(retention) = &history.retention {
                retention.require_held()?;
            }
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl<'a> FamilyMemberOwnerPointRead for PointReader<'a> {
    type Delegation = &'a dyn FamilyPointGrant;
    type Admission = (Arc<PointHistory>, &'a BindingRef);
    type Value = DescendantBindingProbe;

    async fn admit_point(
        &self, grant: &Self::Delegation, point: &FamilyMemberOwnerPoint<'_>,
    ) -> Result<Self::Admission> {
        let binding = self.bindings.get(point.ordinal).ok_or(ProtectedRowUnreadable)?;
        grant.check_write(point.ordinal, binding).await?;
        let table = binding::table().table_ref();
        if point.ceiling != self.cut.basis
            || point.table != self.table_oid
            || point.point.key != binding.key()
            || binding.intent.descendant() != Some(DatabaseId(self.cut.basis.database_id()))
            || point.certificate.version() != self.cut.basis.position()
            || point.certificate.owner_database(point.owner) != Some(point.owner_database)
            || rtdb_tx::typed::placer::declared_cell(self.home.state(), &table, &point.point.key) != Cell::At(point.point.cell)
        {
            return Err(ProtectedRowUnreadable.into());
        }
        let at = self.cut.basis.version();
        self.admission.require_cut(at.0)?;
        let owner_address = (point.owner, point.owner_database);
        let mut owners = self.owners.lock().await;
        let history = if let Some(history) = owners.get(&owner_address) {
            // Validate every singleton's custody, including other ranges of an already held owner.
            point.require_custody(self.home.state())?;
            Arc::clone(history)
        } else {
            let retention = match &self.port {
                Some(port) => Some(ReadLease::take(
                    Arc::clone(port), BTreeSet::from([point.owner, ShardId::HOME]), at,
                ).await?),
                None => None,
            };
            let owner_log = check_owner_floor(self.history, self.databases, point.owner_database, at).await?;
            let owner = self.databases.archive_family_member_point_head(
                &self.history.opener, self.home.state(), point, owner_log,
            ).await?;
            let owner = self.admission.admit_owner(&owner.into());
            owner.fold().meta.check_retained_version(at)?;
            owner.check_not_undone(at.0)?;
            let owner_cut = Cut::new(owner.cut().basis.database_id(), at.0);
            if visibility_at_cut(&owner, &table, owner_cut)
                .is_none_or(|column| column.column != rtdb_typed::model::PLACE)
            {
                return Err(ProtectedRowUnreadable.into());
            }
            let time = self.cut.system_time.max(owner.cut().system_time);
            if time < owner.history_floor() {
                return Err(Anomaly::from_code(rtdb_writer::errors::CUT_RETIRED,
                    "The binding point is below the owner's retained history")
                    .with_context("position", at.0.into()));
            }
            let history = Arc::new(PointHistory { head: Arc::new(owner), retention });
            owners.insert(owner_address, Arc::clone(&history));
            history
        };
        Ok((history, binding))
    }

    async fn read_point(
        &self, (history, binding): Self::Admission, point: &FamilyMemberOwnerPoint<'_>,
    ) -> Result<DescendantBindingProbe> {
        if let Some(retention) = &history.retention {
            retention.require_held()?;
        }
        let context = self.context.clone().with_held_view(HeldView::new(history.head.clone()));
        let storage = self.storage.with_read_context(&context);
        let mut budget = storage.read_budget()?;
        let verdict = rtdb_tx::transact::probe_descendant_binding_at_owner(
            history.head.state(), storage.engine_files(), &mut budget.0, binding,
            &point.point.key, point.point.cell, self.birth, self.cut.basis.version(), self.basis,
        ).await?;
        if let Some(retention) = &history.retention {
            retention.require_held()?;
        }
        Ok(verdict)
    }
}

impl HostedDatabase {
    /// Reads the member's binding points under one captured answer lease.
    pub async fn descendant_binding_probe(
        &self, source: MemberRead, history: &FamilySubjectHistory, grant: &dyn FamilyPointGrant,
        visibility: &DecisionVisibility, bindings: &[BindingRef], cancellation: &CancellationToken,
    ) -> Result<(Vec<DescendantBindingProbe>, Arc<dyn AdapterReadDelivery>)> {
        let member = DatabaseId(self.database_id());
        if *history.log.database().as_bytes() != member.0
            || bindings.is_empty()
            || bindings.iter().any(|binding| {
                binding.intent.descendant() != Some(member) || !visibility.admits_write_label(&binding.place)
            })
        {
            return Err(ProtectedRowUnreadable.into());
        }
        self.serve(async {
            cancellation.run_until_cancelled(async {
                let handle = &self.handle;
                if matches!(source, MemberRead::Writer) {
                    handle.confirm_linearizable().await?;
                }
                let site = handle.writes.erase_site().await?;
                let birth = rtdb_unit_store::crypt::lineage::lineage(&site.store, site.database).await?
                    .born_of.ok_or_else(incomplete)?;
                let birth = Version(birth.source_through);
                let admission = handle.admit_replica_read(None).await?;
                let mut head = match source {
                    MemberRead::Writer => handle.linearizable_head().await?,
                    MemberRead::Dormant => CapturedHead::from(handle.writes.replayed_head().await?.1),
                };
                let first_place = head.shard_placement().mark_fold_state().placed_from();
                let (at, port) = match source {
                    MemberRead::Writer if first_place != 0 => {
                        let reads = handle.shard_reads_under(&admission).await?.ok_or_else(incomplete)?;
                        let at = handle.mark_rounds.certify_for(&reads, Some(grant.mark_principal())).await?;
                        let home = reads.readers.get(&ShardId::HOME).ok_or_else(incomplete)?;
                        home.await_complete(at).await?;
                        head = handle.linearizable_head().await?;
                        (at, Some(home.port()))
                    }
                    MemberRead::Dormant if first_place != 0 => {
                        let mark = head.shard_placement().mark_w().ok_or_else(incomplete)?;
                        let at = head.cut().basis.version();
                        if at.0 > mark {
                            // Catalog publications may follow the final Mark, but a later batch or Place makes it stale.
                            let last = rtdb_fold_persisted::persisted::recorded_batch(
                                head.state(), self.storage.engine_files(), at,
                            ).await?;
                            if !head.shard_placement().held_by_home()
                                || head.shard_placement().placed_between(mark, at.0)
                                || last.is_some_and(|(version, _)| version.0 > mark)
                            {
                                return Err(incomplete());
                            }
                        }
                        (Version(mark), None)
                    }
                    MemberRead::Writer | MemberRead::Dormant => (head.cut().basis.version(), None),
                };
                admission.require_cut(at.0)?;
                let admission = &admission;
                let (probes, delivery) = handle.protected_answer(
                    Arc::clone(&self.memory), admission, std::future::ready(Ok(head)), None, None,
                    |head, ctx| async move {
                        let storage = self.storage.with_read_context(&ctx);
                        let fold = head.fold();
                        let table = binding::table().table_ref();
                        let ceiling = Cut::new(self.database_id(), at.0);
                        if fold.meta.table(&table).is_some()
                            && visibility_at_cut(&head, &table, head.cut().basis)
                                .is_none_or(|column| column.column != rtdb_typed::model::PLACE)
                        {
                            return Err(ProtectedRowUnreadable.into());
                        }
                        let placed = fold.meta.shard_placement().registers_units();
                        let form = admission.family_closure().applied_ledger_mark(member.0);
                        let basis = form.0.into_iter().filter_map(|(issuer, mark)| {
                            // Only the member's own ledger shares the ceiling's version space.
                            mark.map(|mark| (DatabaseId(issuer), Version(if issuer == member.0 { mark.min(at.0) } else { mark })))
                        }).collect();
                        if placed {
                            if visibility_at_cut(&head, &table, ceiling)
                                .is_none_or(|column| column.column != rtdb_typed::model::PLACE)
                            {
                                return Err(ProtectedRowUnreadable.into());
                            }
                            let time = storage.recorded_time(&head, at.0).await?.unwrap_or(Timestamp::MIN);
                            if time < head.history_floor() {
                                return Err(Anomaly::from_code(rtdb_writer::errors::CUT_RETIRED,
                                    "The binding point cut is below the member's retained history")
                                    .with_context("position", at.0.into()));
                            }
                            let cut = TimedCut { basis: ceiling, system_time: time };
                            let table_oid = fold.snapshot().table_catalog().entry(&table).ok_or_else(incomplete)?.oid;
                            let points = bindings.iter().map(|binding| {
                                let key = binding.key();
                                let Cell::At(cell) = rtdb_tx::typed::placer::declared_cell(fold, &table, &key) else {
                                    return Err(incomplete());
                                };
                                Ok(FamilyMemberPoint { cell, key })
                            }).collect::<Result<Vec<_>>>()?;
                            let databases = rtdb_shard::shard_databases(
                                &history.opener, history.log.database(), history.log.clone(),
                            ).await?;
                            let reader = PointReader {
                                history, databases: &databases, home: &head, admission,
                                storage: &self.storage, context: &ctx, bindings, birth, basis: &basis,
                                cut, table_oid, port, owners: Default::default(),
                            };
                            let request = FamilyMemberPoints { ceiling, table: table_oid, points: &points, delegation: &grant };
                            let probes = rtdb_shard::read_placed_family_member_points(databases.as_ref(), fold, request, &reader).await?;
                            reader.require_batch_retained().await?;
                            return Ok(probes);
                        }
                        for (ordinal, binding) in bindings.iter().enumerate() {
                            grant.check_write(ordinal, binding).await?;
                        }
                        let mut reads = rtdb_fold_persisted::catalog::Admission::read(&self.memory)?;
                        rtdb_tx::transact::probe_single_log_descendant_bindings(
                            fold, storage.engine_files(), &mut reads, visibility, bindings, birth, &basis,
                        ).await
                    },
                ).await?;
                Ok((probes, delivery as Arc<dyn AdapterReadDelivery>))
            }).await.ok_or_else(|| Anomaly::from_code(crate::errors::REQUEST_CANCELLED, "The request was cancelled"))?
        }).await
    }

    /// A placed member uses its certified intake cut for each owner page. A single-log member
    /// keeps its ordinary fresh read with issuance bounded by the intake position.
    pub async fn family_subject_page(
        &self,
        source: MemberRead,
        history: &FamilySubjectHistory,
        grant: &dyn FamilySubjectGrant,
        routes: &Predicate,
        subject: Digest,
        work: MemberSubjectWork,
        limit: u32,
        cancellation: &CancellationToken,
    ) -> Result<(MemberSubjectPage, Arc<dyn AdapterReadDelivery>)> {
        self.serve(async {
            cancellation
                .run_until_cancelled(async {
                    if *history.log.database().as_bytes() != self.database_id() {
                        return Err(ProtectedRowUnreadable.into());
                    }
                    let ceiling = match &work {
                        MemberSubjectWork::Intake => None,
                        MemberSubjectWork::Scan { ceiling, .. } => Some(*ceiling),
                    };
                    grant.check().await?;
                    let handle = &self.handle;
                    let admission = handle.admit_replica_read(ceiling).await?;
                    let mut head = match source {
                        MemberRead::Writer => {
                            handle.confirm_linearizable().await?;
                            handle.linearizable_head().await?
                        }
                        MemberRead::Dormant => {
                            CapturedHead::from(handle.writes.replayed_head().await?.1)
                        }
                    };
                    let first_place = head.shard_placement().mark_fold_state().placed_from();
                    let position = head.cut().basis.position();
                    let requested_ceiling = ceiling;
                    let ceiling = if matches!(source, MemberRead::Writer)
                        && first_place > 0
                        && ceiling.is_none_or(|at| at >= first_place)
                    {
                        let reads = handle
                            .shard_reads_under(&admission)
                            .await?
                            .ok_or_else(incomplete)?;
                        let at = match ceiling {
                            Some(at) => {
                                handle
                                    .mark_rounds
                                    .mark_for(&reads, Version(at), grant.mark_principal())
                                    .await?;
                                at
                            }
                            None => {
                                handle
                                    .mark_rounds
                                    .certify_for(&reads, grant.mark_principal())
                                    .await?
                                    .0
                            }
                        };
                        head = handle.linearizable_head().await?;
                        at
                    } else {
                        ceiling.unwrap_or(position)
                    };
                    let scope = grant.reader_scope();
                    let admission = &admission;
                    let (page, delivery) = handle
                        .protected_answer(
                            Arc::clone(&self.memory),
                            admission,
                            std::future::ready(Ok(head)),
                            None,
                            None,
                            |head, ctx| async move {
                                let storage = self.storage.with_read_context(&ctx);
                                let current = head.cut();
                                let placement = head.shard_placement();
                                let ceiling = if matches!(source, MemberRead::Dormant)
                                    && requested_ceiling.is_none()
                                    && placement.held_by_home()
                                    && let Some(mark) =
                                        placement.mark_w().filter(|mark| *mark < ceiling)
                                {
                                    // A parked or ended Home can have catalog records after its final Mark.
                                    // Use the Mark only if the composed history attests that it covers the last batch.
                                    let last = rtdb_fold_persisted::persisted::recorded_batch(
                                        head.state(),
                                        storage.engine_files(),
                                        Version(ceiling),
                                    )
                                    .await?;
                                    if last.is_some_and(|(version, _)| version.0 > mark) {
                                        return Err(incomplete());
                                    }
                                    mark
                                } else {
                                    ceiling
                                };
                                if ceiling
                                    > current
                                        .basis
                                        .position()
                                        .max(head.shard_placement().mark_w().unwrap_or_default())
                                {
                                    return Err(incomplete());
                                }
                                admission.require_cut(ceiling)?;
                                head.fold().meta.check_retained_version(Version(ceiling))?;
                                let placed = head.shard_placement().registers_units();
                                head.check_not_undone(ceiling)?;
                                let cut = if ceiling != current.basis.position() {
                                    let time = storage
                                        .recorded_time(&head, ceiling)
                                        .await?
                                        .unwrap_or(Timestamp::MIN);
                                    if time < head.history_floor() {
                                        return Err(Anomaly::from_code(
                                            rtdb_writer::errors::CUT_RETIRED,
                                            "The member cut is below its retained history",
                                        )
                                        .with_context("position", ceiling.into()));
                                    }
                                    TimedCut {
                                        basis: Cut::new(current.basis.database_id(), ceiling),
                                        system_time: time,
                                    }
                                } else {
                                    current
                                };
                                let tables = [binding::table(), binding::attachment_table()];
                                let mut readable = [false; 2];
                                for (index, name) in tables.iter().enumerate() {
                                    let table = name.table_ref();
                                    let exists = |basis: Cut| {
                                        head.fold().meta.definition_at_version(&table, basis.version())
                                            .is_some_and(|definition| !definition.dropped)
                                    };
                                    for basis in [current.basis, cut.basis] {
                                        if index != 0 && !exists(basis) { continue; }
                                        let label = visibility_at_cut(&head, &table, basis)
                                            .map(|column| column.column.as_str());
                                        if exists(basis) && label != Some(rtdb_typed::model::PLACE) {
                                            return Err(ProtectedRowUnreadable.into());
                                        }
                                        require_subject_routes(&scope, label, &routes.places, &routes.families)?;
                                    }
                                    readable[index] = exists(cut.basis);
                                }
                                let evidence = head.owner_read_evidence();
                                let placed_opening = first_place > 0 && ceiling >= first_place;
                                let custody_edep = if placed_opening {
                                    evidence.mask_covers().max()
                                } else {
                                    evidence.edep_at(cut.basis.version())?
                                };
                                let mut result = MemberSubjectPage { ceiling, custody_edep, placed: placed_opening, ..Default::default() };
                                let MemberSubjectWork::Scan { position, rows, .. } = work else { return Ok(result) };
                                let start = position.table as usize;
                                if start >= tables.len() { return Err(incomplete()); }
                                for index in start..tables.len() {
                                    if !readable[index] { continue; }
                                    let (part, after) = if index == start {
                                        (position.part, position.after.clone())
                                    } else {
                                        (0, None)
                                    };
                                    let scan = SubjectScan::for_table(
                                        tables[index].clone(),
                                        routes.places.clone(),
                                        routes.families.clone(),
                                        subject,
                                        Version(ceiling),
                                    ).ok_or_else(|| {
                                        Anomaly::from_code(
                                            rtdb_typed::errors::INVALID_PREDICATE,
                                            "Invalid family binding selection",
                                        )
                                    })?;
                                    let query = scan.page(limit, None);
                                    let (page, more) = if placed {
                                        let (tables, windows) =
                                            ReadBinding::coverage(&certificate_bindings(
                                                &head,
                                                std::slice::from_ref(&query),
                                                cut,
                                            )?);
                                        let selection = Selection {
                                            tables,
                                            windows: CellRange::coalesce(windows),
                                        };
                                        let databases = rtdb_shard::shard_databases(
                                            &history.opener,
                                            history.log.database(),
                                            history.log.clone(),
                                        )
                                        .await?;
                                        let reader = OwnerReader {
                                            history,
                                            databases: &databases,
                                            home: &head,
                                            selection: &selection,
                                            admission,
                                            storage: &self.storage,
                                            context: &ctx,
                                            cut,
                                            after,
                                            rows,
                                        };
                                        let request = FamilyMemberPage {
                                            ceiling: cut.basis,
                                            selection: &selection,
                                            query: &query,
                                            delegation: &grant,
                                            part: part as usize,
                                        };
                                        rtdb_shard::read_placed_family_member(
                                            databases.as_ref(),
                                            head.state(),
                                            request,
                                            &reader,
                                        )
                                        .await?
                                    } else {
                                        if part != 0 { return Err(incomplete()); }
                                        (family_subject_rows(
                                            &head, &head, &storage, cut, &scope, query, None, after, rows,
                                        ).await?, false)
                                    };
                                    result.hits = page.hits;
                                    result.rows_scanned = page.rows_scanned;
                                    result.custody_edep = result.custody_edep.max(page.custody_edep);
                                    let table = index as u32;
                                    result.next = if page.next.is_some() {
                                        Some(MemberSubjectPosition { table, part, after: page.next })
                                    } else if more {
                                        Some(MemberSubjectPosition { table, part: part + 1, after: None })
                                    } else if index == 0 && readable[1] {
                                        Some(MemberSubjectPosition { table: 1, part: 0, after: None })
                                    } else {
                                        None
                                    };
                                    break;
                                }
                                Ok(result)
                            },
                        )
                        .await?;
                    Ok((page, delivery as Arc<dyn AdapterReadDelivery>))
                })
                .await
                .ok_or_else(|| {
                    Anomaly::from_code(
                        crate::errors::REQUEST_CANCELLED,
                        "The request was cancelled",
                    )
                })?
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::labels::LabelScope;

    #[test]
    fn protected_member_routes_refuse_instead_of_filtering_out_units() {
        let routes = BTreeSet::from([b"descendant".to_vec()]);
        let scope = |label: &[u8]| {
            ReaderScope::scoped(LabelScope {
                read: BTreeSet::from([label.to_vec()]),
                write: BTreeSet::new(),
            })
        };
        assert!(
            require_subject_routes(
                &scope(b"descendant"),
                Some("_place"),
                &routes,
                &BTreeSet::new()
            )
            .is_ok()
        );
        assert!(
            require_subject_routes(&scope(b"root"), Some("_place"), &routes, &BTreeSet::new()).is_err()
        );
        assert!(
            require_subject_routes(
                &scope(b"descendant"),
                Some("_place"),
                &BTreeSet::new(),
                &routes
            )
            .is_err()
        );
        assert!(
            require_subject_routes(
                &scope(b"descendant"),
                Some("other"),
                &routes,
                &BTreeSet::new()
            )
            .is_err()
        );
    }
}
