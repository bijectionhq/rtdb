//! Home-side cell authorization for uncommon tenure-fence operations.

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU64,
    sync::{Arc, Mutex},
    time::Duration,
};

use rtdb_fold_persisted::history::{DbHead, FencesEnrolled};
use rtdb_store::register::{Cell, Db};
use rtdb_tx::founder_authority::FounderOpening;
use rtdb_tx::transact::{FenceAdmission, FenceEnrollment, FenceGate, GuardedWrite};
use rtdb_typed::{
    fence::{FenceIncarnation, FenceIssuer, FenceNamespace, FenceWrite, LineageStamp},
    submit::Mutation,
};
use rtdb_value::{coord::DatabaseId, error::{Anomaly, Result}};
use tokio_util::task::AbortOnDropHandle;
use uuid::Uuid;

/// Conditional cell registers used by the home while making an ordered decision.
#[async_trait::async_trait]
pub trait FenceRegisters: Send + Sync {
    async fn enroll(
        &self, cell: &Cell, namespace: FenceNamespace, ledger: DatabaseId, database: DatabaseId,
    ) -> Result<()>;

    async fn current_lineage(&self, cell: &Cell, namespace: FenceNamespace) -> Result<LineageStamp>;
}

/// Reads the signed issuer designation from Cell Control's authenticated register.
#[async_trait::async_trait]
pub trait FounderAuthorityReader: Send + Sync {
    async fn read_founder_authority(&self, cell: &Cell, founder: Db) -> Result<FounderOpening>;
}

/// The authenticated, complete Cell Control view used by the ordering task.
#[async_trait::async_trait]
pub trait PrincipalRevocationReader: Send + Sync {
    async fn read_principal_revocations(&self, cell: &Cell) -> Result<rtdb_value::principal_revocation::PrincipalRevocations>;
}

type EnrollmentMap = BTreeMap<(FenceNamespace, DatabaseId), FenceIssuer>;

#[derive(Default)]
struct OpenEnrollments {
    tags: EnrollmentMap,
    counts: BTreeMap<FenceNamespace, u64>,
}

/// Passive admission for a single-writer open. All keys are for this open's database and incarnation.
#[derive(Default)]
pub(super) struct FenceOpen {
    incarnation: Option<FenceIncarnation>,
    enrolled: Arc<Mutex<OpenEnrollments>>,
    tasks: BTreeMap<FenceNamespace, AbortOnDropHandle<()>>,
}

#[derive(Clone, Copy, Default)]
pub(super) struct FenceDrain {
    count: u64,
    rebuild: Option<Uuid>,
    completed: Option<Uuid>,
}

pub(super) struct CachedIssuerOpening {
    epoch: u64,
    opening: FounderOpening,
}

impl super::WriterCore {
    pub(super) async fn authorize_escrow_issuer(&self, request: GuardedWrite, head: &DbHead) -> Result<GuardedWrite> {
        if !request.opens_escrow_issuer() {
            return Ok(request);
        }
        match self.open_escrow_issuer(head.lineage_id().0).await {
            Ok(opening) => request.with_escrow_issuer(opening),
            Err(_) if request.allows_escrow_holder_release() => Ok(request),
            Err(error) => Err(error),
        }
    }

    pub(super) async fn recover_escrow_charge(
        &mut self, fresh: rtdb_log::FreshCut, epoch: u64, principal: [u8; 32], recovery: &rtdb_typed::escrow::ChargeRecovery,
    ) -> Result<super::writer::EscrowChargeRead> {
        use rtdb_typed::escrow::Refusal;

        self.write_view().require_adapter_epoch(epoch)?;
        self.seat_lifecycle().confirm_cut(fresh).await?;
        self.write_view().require_adapter_epoch(epoch)?;
        let head = if self.is_sharded() { self.plane().home_head(self).ok_or_else(registers_unavailable)? } else { self.head() };
        let cut = head.cut();
        let opening = self.open_escrow_issuer(head.meta.lineage_id().0).await?;
        if !opening.authority().term().is_some_and(|term| {
            term.database == cut.basis.database_id() && term.writer_epoch.get() == epoch && term.principal == principal
        }) || head.meta.principal_revocations().get(&principal).is_some() {
            return Ok((cut, Err(Refusal::Unauthorized)));
        }
        let retention = self.durable_transactions().adapter_receipt_retention();
        let state = rtdb_tx::transact::recover_charge(&head, &self.buffers, recovery, retention).await?;
        self.write_view().require_adapter_epoch(epoch)?;
        Ok((cut, state))
    }

    async fn open_escrow_issuer(&self, founder: [u8; 16]) -> Result<FounderOpening> {
        let reader = self.options.founder_authority.as_ref().ok_or_else(registers_unavailable)?;
        let seat = self.db_log.seat().ok_or_else(super::no_writer)?;
        let cell = Cell::new(seat.log.scope().cell.as_str());
        let epoch = seat.epoch.0;
        let cached = self.seat.issuer_opening.lock().expect("issuer opening cache").as_ref()
            .filter(|cached| cached.epoch == epoch && cached.opening.authority().founder() == founder)
            .map(|cached| cached.opening.clone());
        if let Some(opening) = cached
            && seat.log.advance_founder_revision(epoch, founder, opening.authority().revision_floor()).await.is_ok()
        {
            return Ok(opening);
        }
        let opening = reader.read_founder_authority(&cell, Db(Uuid::from_bytes(founder))).await?;
        self.install_issuer_opening(&cell, founder, opening).await
    }

    async fn install_issuer_opening(&self, cell: &Cell, founder: [u8; 16], opening: FounderOpening) -> Result<FounderOpening> {
        let seat = self.db_log.seat().ok_or_else(super::no_writer)?;
        let epoch = seat.epoch.0;
        let authority = opening.authority();
        if authority.cell().as_str() != cell.as_str() || authority.founder() != founder {
            return Err(registers_unavailable());
        }
        if authority.term().is_some_and(|term| {
            term.database == *seat.log.database().as_bytes() && term.writer_epoch.get() != epoch
        }) {
            return Err(super::adapter_submit::fenced(Some(epoch)));
        }
        seat.log.advance_founder_revision(epoch, founder, authority.revision_floor()).await?;
        *self.seat.issuer_opening.lock().expect("issuer opening cache") = Some(CachedIssuerOpening { epoch, opening: opening.clone() });
        Ok(opening)
    }

    /// The replay floor belongs to its original prefix. Join it into the live annex only after recovering that prefix.
    pub(super) async fn recover_issuer_floor(&self) -> Result<()> {
        let meta = &self.state().transactions.head().meta;
        let founder = meta.lineage_id().0;
        let seat = self.db_log.seat().ok_or_else(super::no_writer)?;
        let mut recovered: BTreeMap<_, _> = meta.historical_founder_revision().map(|floor| (founder, floor)).into_iter().collect();
        if self.options.founder_authority.is_some() {
            let predecessors: BTreeSet<_> = meta.ancestors().first().map(|parent| parent.database_id).into_iter()
                .chain(meta.succeeds_loss()).collect();
            for predecessor in predecessors {
                if let Ok(parent) = seat.log.sibling(Uuid::from_bytes(predecessor)).observe_head().await {
                    let annex = rtdb_log::head_annex::HeadAnnex::decode(&parent.head.annex).ok_or_else(registers_unavailable)?;
                    for (founder, candidate) in annex.founder_revisions {
                        if let Some(&known) = recovered.get(&founder) {
                            if candidate.revision < known.revision || !candidate.advances(known)? { continue; }
                        }
                        recovered.insert(founder, candidate);
                    }
                }
            }
        }
        if !recovered.is_empty() {
            let observed = seat.log.observe_head().await.map_err(rtdb_log::log_error)?;
            let annex = rtdb_log::head_annex::HeadAnnex::decode(&observed.head.annex).ok_or_else(registers_unavailable)?;
            for (founder, candidate) in recovered {
                if annex.founder_revisions.get(&founder).is_none_or(|known| known.revision <= candidate.revision) {
                    seat.log.advance_founder_revision(seat.epoch.0, founder, candidate).await?;
                }
            }
        }
        if let Some(reader) = &self.options.founder_authority {
            let cell = Cell::new(seat.log.scope().cell.as_str());
            let read = reader.read_founder_authority(&cell, Db(Uuid::from_bytes(founder)));
            if let Ok(Ok(opening)) = tokio::time::timeout(Duration::from_secs(2), read).await
                && opening.authority().term().is_some_and(|term| term.database == *seat.log.database().as_bytes())
            {
                let _ = self.install_issuer_opening(&cell, founder, opening).await;
            }
        }
        Ok(())
    }

    /// The counter must still match when an approval from the cell store reaches the ordered append.
    pub fn fence_drain_count(&self, namespace: FenceNamespace) -> u64 {
        self.seat.fence_drains.get(&namespace).map_or(0, |drain| drain.count)
    }

    fn begin_fence_read(&self, namespace: FenceNamespace) -> Result<u64> {
        if self.seat.fence_drains.get(&namespace).is_some_and(|drain| drain.rebuild.is_some()) {
            return Err(register_rebuilt());
        }
        Ok(self.fence_drain_count(namespace))
    }

    pub fn require_fence_drain_count(&self, namespace: FenceNamespace, read_count: u64) -> Result<()> {
        if self.begin_fence_read(namespace)? != read_count {
            return Err(register_rebuilt());
        }
        Ok(())
    }

    pub(super) async fn drain_fence_lineage(&mut self, namespace: FenceNamespace, rebuild: Uuid) -> Result<logkeeper_contract::Lsn> {
        if !self.is_sharded() {
            self.authority()?;
        }
        let drain = self.seat.fence_drains.entry(namespace).or_default();
        if drain.rebuild.is_some_and(|active| active != rebuild) {
            return Err(register_rebuilt());
        }
        if drain.rebuild.is_none() && drain.completed != Some(rebuild) {
            drain.count = drain.count.checked_add(1).ok_or_else(register_rebuilt)?;
            drain.rebuild = Some(rebuild);
            self.seat.fence_open.tasks.remove(&namespace);
            let mut ready = self.seat.fence_open.enrolled.lock().expect("fence enrollment lock");
            ready.counts.insert(namespace, drain.count);
            ready.tags.retain(|(ns, _), _| *ns != namespace);
        }
        if self.is_sharded() {
            return self.plane().drain_fence_lineage(self, namespace, rebuild).await;
        }
        Ok(self.state().head)
    }

    pub(super) async fn resume_fence_lineage(&mut self, namespace: FenceNamespace, rebuild: Uuid) -> Result<()> {
        let Some(drain) = self.seat.fence_drains.get(&namespace) else { return Ok(()) };
        if drain.completed == Some(rebuild) {
            return Ok(());
        }
        if drain.rebuild != Some(rebuild) {
            return Err(register_rebuilt());
        }
        self.seat.fence_drains.get_mut(&namespace).expect("an active drain").rebuild = None;
        if self.is_sharded() {
            if let Err(error) = self.plane().resume_fence_lineage(self, namespace, rebuild).await {
                self.seat.fence_drains.get_mut(&namespace).expect("resume retains its drain").rebuild = Some(rebuild);
                return Err(error);
            }
        }
        let drain = self.seat.fence_drains.get_mut(&namespace).expect("resume retains its drain");
        drain.completed = Some(rebuild);
        if !self.is_sharded() {
            let meta = Arc::clone(&self.durable_transactions().head().meta);
            if let Some(ledgers) = enrollment_namespaces(&meta).remove(&namespace) {
                self.start_fence_open_namespace(meta.fence_incarnation(), namespace, ledgers);
            }
        }
        Ok(())
    }

    /// Reads the tags the home's ordered FencesEnrolled global can carry for this open.
    pub async fn observe_fence_enrollment(&self, head: &DbHead) -> Result<FencesEnrolled> {
        let seat = self.db_log.seat().ok_or_else(super::no_writer)?;
        let open = NonZeroU64::new(seat.epoch.0).ok_or_else(super::no_writer)?;
        let incarnation = head.fence_incarnation();
        let mut tags = BTreeMap::new();
        let namespaces = enrollment_namespaces(head);
        if !namespaces.is_empty() {
            let registers = self.options.fence_registers.as_ref().ok_or_else(registers_unavailable)?;
            let cell = Cell::new(seat.log.scope().cell.as_str());
            for (namespace, ledgers) in namespaces {
                let count = self.begin_fence_read(namespace)?;
                let enrolled = enroll_open_namespace(&**registers, &cell, namespace, incarnation.database, &ledgers).await?;
                self.require_fence_drain_count(namespace, count)?;
                for (ledger, issuer) in enrolled {
                    tags.insert((namespace, ledger), issuer);
                }
            }
        }
        Ok(FencesEnrolled { incarnation, open, tags })
    }

    pub(super) fn start_fence_open(&mut self) {
        let head = &self.durable_transactions().head().meta;
        let incarnation = head.fence_incarnation();
        let namespaces = enrollment_namespaces(head);
        self.seat.fence_open = FenceOpen { incarnation: Some(incarnation), ..FenceOpen::default() };
        for (namespace, ledgers) in namespaces {
            self.start_fence_open_namespace(incarnation, namespace, ledgers);
        }
    }

    fn start_fence_open_namespace(
        &mut self, incarnation: FenceIncarnation, namespace: FenceNamespace, ledgers: Vec<(DatabaseId, Option<FenceIssuer>)>,
    ) {
        let (Some(registers), Some(seat)) = (self.options.fence_registers.clone(), self.db_log.seat()) else { return };
        let Ok(count) = self.begin_fence_read(namespace) else { return };
        let ready = Arc::clone(&self.seat.fence_open.enrolled);
        ready.lock().expect("fence enrollment lock").counts.insert(namespace, count);
        let cell = Cell::new(seat.log.scope().cell.as_str());
        let monotonic = self.monotonic();
        let task = tokio::spawn(async move {
            loop {
                match enroll_open_namespace(&*registers, &cell, namespace, incarnation.database, &ledgers).await {
                    Ok(enrolled) => {
                        for (ledger, issuer) in enrolled {
                            admit_open(&ready, namespace, ledger, issuer, count);
                        }
                        return;
                    }
                    Err(error) if error.retry() == rtdb_value::error::Retry::Never => return,
                    Err(_) => monotonic.sleep(Duration::from_secs(1)).await,
                }
            }
        });
        self.seat.fence_open.tasks.insert(namespace, AbortOnDropHandle::new(task));
    }

    pub(super) fn with_local_fence_gate(&self, request: GuardedWrite, head: &DbHead) -> Result<GuardedWrite> {
        let Some(premises) = request.fence_premises().filter(|premises| !premises.claims.is_empty())
        else { return Ok(request) };
        let incarnation = head.fence_incarnation();
        let open = &self.seat.fence_open;
        let ready = open.enrolled.lock().expect("fence enrollment lock");
        let pending = premises.claims.iter().map(|claim| claim.fence).find(|fence| {
            open.incarnation != Some(incarnation)
                || self.begin_fence_read(fence.namespace).is_err()
                || !ready.tags.get(&(fence.namespace, fence.key.lineage.ledger))
                    .is_some_and(|held| held.lineage == fence.key.lineage)
        });
        let enrollment = pending.map_or(FenceEnrollment::Enrolled, FenceEnrollment::Pending);
        request.with_fence_gate(FenceGate { incarnation, enrollment })
    }

    /// Authorizes the rare arms at the ordered predecessor. Claims and steady-state raises do no register I/O.
    pub async fn authorize_fence_writes(&self, request: GuardedWrite, head: &DbHead) -> Result<GuardedWrite> {
        let Some((principal, submit)) = request.adapter_submit() else { return Ok(request) };
        let namespace = FenceNamespace::of_principal(*principal);
        let operations: Vec<_> = submit.all_ops().filter_map(|op| match op {
            Mutation::Fence(write) if write.issuer().is_some() => Some(write),
            _ => None,
        }).collect();
        if operations.is_empty() || request.validates_only() {
            return Ok(request);
        }
        let registers = self.options.fence_registers.as_ref().ok_or_else(registers_unavailable)?;
        let seat = self.db_log.seat().ok_or_else(super::no_writer)?;
        let cell = Cell::new(seat.log.scope().cell.as_str());
        let database = DatabaseId::from_uuid(seat.log.database());
        let incarnation = head.fence_incarnation();
        let enrolled: BTreeSet<_> = operations.iter().filter_map(|op| {
            let ledger = op.ledger()?;
            let issued = op.issuer()?;
            let known = head.fence_floors().enrollment(namespace, ledger);
            let checked_open = self.seat.fence_open.enrolled.lock().expect("fence enrollment lock")
                .tags.contains_key(&(namespace, ledger));
            (known.is_none_or(|tag| tag.store_epoch != issued.store_epoch)
                || !checked_open).then_some(ledger)
        }).collect();

        for &ledger in &enrolled {
            registers.enroll(&cell, namespace, ledger, database).await?;
        }
        let drain_count = self.begin_fence_read(namespace)?;
        let current_lineage = registers.current_lineage(&cell, namespace).await?;
        self.require_fence_drain_count(namespace, drain_count)?;

        if operations.iter().any(|op| matches!(op, FenceWrite::Stamp { stamp, ledger: true } if
            stamp == &current_lineage && stamp.issuer().lineage.ledger == database))
        {
            seat.log.mark_lineage_stamp(seat.epoch.0, namespace.0).await.map_err(rtdb_log::write_error)?;
        }

        if !self.is_sharded() && self.seat.fence_open.incarnation == Some(incarnation) {
            for operation in operations {
                let Some(ledger) = operation.ledger() else { continue };
                if current_lineage.admit(operation, enrolled.contains(&ledger)).is_ok() {
                    admit_open(&self.seat.fence_open.enrolled, namespace, ledger, current_lineage.issuer(), drain_count);
                }
            }
        }
        self.require_fence_drain_count(namespace, drain_count)?;
        request.with_fence_admission(FenceAdmission { incarnation, namespace, enrolled, current_lineage })?
            .with_fence_read_count(drain_count)
    }
}

fn enrollment_namespaces(head: &DbHead) -> BTreeMap<FenceNamespace, Vec<(DatabaseId, Option<FenceIssuer>)>> {
    let mut namespaces = BTreeMap::<_, Vec<_>>::new();
    for (namespace, ledger, tag) in head.fence_floors().ledgers() {
        namespaces.entry(namespace).or_default().push((ledger, tag));
    }
    namespaces
}

fn admit_open(ready: &Mutex<OpenEnrollments>, namespace: FenceNamespace, ledger: DatabaseId, issuer: FenceIssuer, read_count: u64) {
    let mut held = ready.lock().expect("fence enrollment lock");
    if held.counts.get(&namespace).copied().unwrap_or_default() != read_count {
        return;
    }
    let tag = held.tags.entry((namespace, ledger)).or_insert(issuer);
    if issuer.edition() > tag.edition() {
        *tag = issuer;
    }
}

async fn enroll_open_namespace(
    registers: &dyn FenceRegisters, cell: &Cell, namespace: FenceNamespace, database: DatabaseId,
    ledgers: &[(DatabaseId, Option<FenceIssuer>)],
) -> Result<Vec<(DatabaseId, FenceIssuer)>> {
    for &(ledger, _) in ledgers {
        registers.enroll(cell, namespace, ledger, database).await?;
    }
    let current = registers.current_lineage(cell, namespace).await?.issuer();
    Ok(ledgers.iter().filter_map(|&(ledger, tag)| {
        tag.filter(|tag| tag.lineage == current.lineage).map(|_| (ledger, current))
    }).collect())
}

fn registers_unavailable() -> Anomaly {
    Anomaly::from_code(
        rtdb_typed::errors::FENCE_REGISTERS_UNAVAILABLE,
        "The cell fence registers are unavailable",
    )
}

fn register_rebuilt() -> Anomaly {
    Anomaly::from_code(rtdb_typed::errors::FENCE_REGISTER_REBUILT, "Fence lineage admission is drained for a cell rebuild")
}
