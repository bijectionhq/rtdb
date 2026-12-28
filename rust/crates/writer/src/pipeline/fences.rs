//! Home-side cell authorization for uncommon tenure-fence operations.

use std::{
    collections::{BTreeMap, BTreeSet},
    future::pending,
    num::NonZeroU64,
    sync::Arc,
    time::Duration,
};

use futures::future::BoxFuture;
use bijection_effects::Tick;
use rtdb_fold_persisted::history::{DbHead, FencesEnrolled};
use rtdb_store::register::Cell;
use rtdb_tx::transact::{FenceAdmission, FenceEnrollment, FenceGate, GuardedWrite, must_enroll};
use rtdb_typed_model::{
    fence::{FenceIncarnation, FenceIssuer, FenceNamespace, FenceWrite, LineageStamp}, submit::{Mutation, Submit},
};
use rtdb_storage_encoding::coord::DatabaseId;
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod drain_step;
pub(super) use drain_step::FenceDrain;
use drain_step::Turned;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod enrollment_step;
use enrollment_step::Opening;

/// Conditional cell registers used by the home while making an ordered decision.
#[async_trait::async_trait]
pub trait FenceRegisters: Send + Sync {
    async fn enroll(
        &self, cell: &Cell, namespace: FenceNamespace, ledger: DatabaseId, database: DatabaseId,
    ) -> Result<()>;

    async fn current_lineage(&self, cell: &Cell, namespace: FenceNamespace) -> Result<LineageStamp>;
}

/// The authenticated, complete Cell Control view used by the ordering task.
#[async_trait::async_trait]
pub trait PrincipalRevocationReader: Send + Sync {
    async fn read_principal_revocations(&self, cell: &Cell) -> Result<Arc<rtdb_domain::principal_revocation::PrincipalRevocations>>;
}

/// Admission at the current open. Claim tags live in the ordered fold.
#[derive(Default)]
pub(super) enum FenceOpen {
    #[default]
    Pending,
    RegistersUnavailable(FenceIncarnation),
    Enrolled(FenceIncarnation),
}

type EnrollmentNamespaces = BTreeMap<FenceNamespace, Vec<(DatabaseId, Option<FenceIssuer>)>>;

#[derive(Clone, PartialEq, Eq)]
struct EnrollmentBasis {
    incarnation: FenceIncarnation,
    open: NonZeroU64,
    namespaces: EnrollmentNamespaces,
    drains: BTreeMap<FenceNamespace, u64>,
}

pub(super) struct EnrollmentObservation {
    basis: EnrollmentBasis,
    record: Result<FencesEnrolled>,
}

/// Keeps the register read pending in the Home ordering task while ordinary work proceeds.
pub(super) struct FenceEnrollmentPoll {
    due: Tick,
    read: Option<(EnrollmentBasis, BoxFuture<'static, Result<FencesEnrolled>>)>,
}

impl FenceEnrollmentPoll {
    pub(super) fn new(now: Tick) -> Self {
        Self { due: now, read: None }
    }

    pub(super) async fn next(&mut self, database: &super::WriterCore) -> EnrollmentObservation {
        let clock = database.monotonic();
        let basis = database.fence_enrollment_basis();
        if enrollment_step::drops_read(self.read.as_ref().map(|(armed, _)| Some(armed) == basis.as_ref())) {
            self.read = None;
        }
        let (basis, read) = match &mut self.read {
            Some(armed) => armed,
            None => {
                let Some(basis) = basis else { return pending().await };
                clock.sleep_until(self.due).await;
                self.read.insert((basis.clone(), database.observe_fence_enrollment(basis)))
            }
        };
        let record = read.await;
        let basis = basis.clone();
        self.read = None;
        self.due = clock.now() + Duration::from_secs(1);
        EnrollmentObservation { basis, record }
    }
}

impl super::WriterCore {
    /// The counter must still match when an approval from the cell store reaches the ordered append.
    pub fn fence_drain_count(&self, namespace: FenceNamespace) -> u64 {
        enrollment_step::drains(self.seat.fence_drains.get(&namespace).map(|drain| drain.count))
    }

    fn begin_fence_read(&self, namespace: FenceNamespace) -> Result<u64> {
        self.seat.fence_drains.get(&namespace).copied().unwrap_or_default().read().ok_or_else(register_rebuilt)
    }

    pub fn require_fence_drain_count(&self, namespace: FenceNamespace, read_count: u64) -> Result<()> {
        if !enrollment_step::approval_stands(self.begin_fence_read(namespace)?, read_count) {
            return Err(register_rebuilt());
        }
        Ok(())
    }

    pub(super) async fn drain_fence_lineage(&mut self, namespace: FenceNamespace, rebuild: Uuid) -> Result<rtdb_log::physical::Lsn> {
        self.authority()?;
        let drain = self.seat.fence_drains.entry(namespace).or_default();
        match drain.begun(rebuild.as_u128()) {
            Turned::Refused => return Err(register_rebuilt()),
            Turned::Stands => {}
            Turned::To(closed) => {
                *drain = closed;
                self.seat.fence_open = FenceOpen::Pending;
            }
        }
        Ok(self.require_prefix()?.head)
    }

    pub(super) async fn resume_fence_lineage(&mut self, namespace: FenceNamespace, rebuild: Uuid) -> Result<()> {
        let Some(drain) = self.seat.fence_drains.get_mut(&namespace) else { return Ok(()) };
        match drain.ended(rebuild.as_u128()) {
            Turned::Refused => return Err(register_rebuilt()),
            Turned::Stands => {}
            Turned::To(open) => *drain = open,
        }
        Ok(())
    }

    pub(super) fn start_fence_open(&mut self) -> Result<()> {
        let head = &self.durable_transactions()?.head().meta;
        let untagged = head.fence_floors().ledgers().all(|(_, _, tag)| tag.is_none());
        let incarnation = head.fence_incarnation();
        self.seat.fence_open = match enrollment_step::opening(untagged, self.options.fence_registers.is_some()) {
            Opening::Enrolled => FenceOpen::Enrolled(incarnation),
            Opening::Unavailable => FenceOpen::RegistersUnavailable(incarnation),
            Opening::Pending => FenceOpen::Pending,
        };
        Ok(())
    }

    /// Whether a rebuild has a lineage closed.
    fn drains_fences(&self) -> bool {
        self.seat.fence_drains.values().any(|drain| drain.rebuild.is_some())
    }

    fn fence_enrollment_basis(&self) -> Option<EnrollmentBasis> {
        let open = NonZeroU64::new(self.authority().ok()?.epoch.0)?;
        let meta = &self.durable_transactions().ok()?.head().meta;
        let incarnation = meta.fence_incarnation();
        if !enrollment_step::may_observe(
            self.seat.phase.parking(), self.fences_enrolled(incarnation), self.options.fence_registers.is_some(), self.drains_fences(),
        ) {
            return None;
        }
        let namespaces = enrollment_namespaces(meta);
        if namespaces.is_empty() { return None; }
        let drains = self.seat.fence_drains.iter().map(|(&namespace, drain)| (namespace, drain.count)).collect();
        Some(EnrollmentBasis { incarnation, open, namespaces, drains })
    }

    fn observe_fence_enrollment(&self, basis: EnrollmentBasis) -> BoxFuture<'static, Result<FencesEnrolled>> {
        let registers = self.options.fence_registers.clone();
        let cell = self.db_log.seat().map(|seat| Cell::new(seat.log.scope().cell.as_str()));
        Box::pin(async move {
            let registers = registers.ok_or_else(registers_unavailable)?;
            let cell = cell.ok_or_else(super::no_writer)?;
            let mut tags = BTreeMap::new();
            for (&namespace, ledgers) in &basis.namespaces {
                for (ledger, issuer) in enroll_open_namespace(&*registers, &cell, namespace, basis.incarnation.database, ledgers).await? {
                    tags.insert((namespace, ledger), issuer);
                }
            }
            Ok(FencesEnrolled { incarnation: basis.incarnation, open: basis.open, tags })
        })
    }

    pub(super) async fn order_fence_enrollment(&mut self, observed: EnrollmentObservation) -> Result<()> {
        use rtdb_storage_encoding::schema::Schema;

        if self.fence_enrollment_basis().as_ref() != Some(&observed.basis) {
            return Ok(());
        }
        let record = match observed.record {
            Ok(record) => record,
            Err(error) => {
                tracing::warn!(code = %error.code, "Home could not observe the cell fence registers");
                self.seat.fence_open = FenceOpen::RegistersUnavailable(observed.basis.incarnation);
                return Ok(());
            }
        };
        self.refresh_for_write().await?;
        if self.fence_enrollment_basis().as_ref() != Some(&observed.basis) {
            return Ok(());
        }
        let authority = self.authority()?;
        let head = &self.durable_transactions()?.head().meta;
        record.fold(head.fence_floors(), observed.basis.incarnation)?;
        let inventory = rtdb_fold_persisted::catalog::roots::base_inventory();
        if let Some(admission) = head.admitted_schemas().lazy_admissions_for(&inventory, |family| family == FencesEnrolled::NAME)? {
            self.writes().append_sections(authority, rtdb_history::Entry::single(&admission)?).await?;
        }
        self.writes().append_sections(authority, rtdb_history::Entry::single(&record)?).await?;
        self.seat.fence_open = FenceOpen::Enrolled(observed.basis.incarnation);
        Ok(())
    }

    fn fences_enrolled(&self, incarnation: FenceIncarnation) -> bool {
        enrollment_step::is_current(match self.seat.fence_open {
            FenceOpen::Enrolled(current) => Some(current == incarnation),
            FenceOpen::Pending | FenceOpen::RegistersUnavailable(_) => None,
        })
    }

    /// Whether this home has no registers for a database that needs them.
    fn lacks_registers(&self, incarnation: FenceIncarnation) -> bool {
        enrollment_step::is_current(match self.seat.fence_open {
            FenceOpen::RegistersUnavailable(current) => Some(current == incarnation),
            FenceOpen::Pending | FenceOpen::Enrolled(_) => None,
        })
    }

    pub(super) fn with_local_fence_gate(&self, request: GuardedWrite, head: &DbHead) -> Result<GuardedWrite> {
        let Some(premises) = request.fence_premises().filter(|premises| enrollment_step::needs_gate(premises.claims.len()))
        else { return Ok(request) };
        let incarnation = head.fence_incarnation();
        if self.lacks_registers(incarnation) {
            return Err(registers_unavailable());
        }
        let pending = premises.claims.iter().map(|claim| claim.fence).find(|fence| {
            let held = head.fence_floors().claim_enrollment(fence.namespace, fence.key.lineage.ledger);
            enrollment_step::waits(self.fences_enrolled(incarnation), held.map(|held| held.lineage == fence.key.lineage))
        });
        let enrollment = pending.map_or(FenceEnrollment::Enrolled, FenceEnrollment::Pending);
        Ok(request.with_fence_gate(FenceGate { incarnation, enrollment })?)
    }

    /// The ledgers of `operations` that the register of the cell has to know before the decision reads it.
    fn ledgers_to_enroll(&self, operations: &[&FenceWrite], namespace: FenceNamespace, head: &DbHead) -> BTreeSet<DatabaseId> {
        let open = self.fences_enrolled(head.fence_incarnation());
        operations.iter().filter_map(|op| {
            let ledger = op.ledger();
            let issued = op.issuer()?;
            let confirmed = head.fence_floors().claim_enrollment(namespace, ledger).map(|tag| tag.store_epoch);
            must_enroll(issued.store_epoch, confirmed, open).then_some(ledger)
        }).collect()
    }

    /// Authorizes the rare arms at the ordered predecessor. Claims and steady-state raises do no register I/O.
    pub async fn authorize_fence_writes(&self, request: GuardedWrite, head: &DbHead) -> Result<GuardedWrite> {
        let Some((_, submit)) = request.adapter_submit() else { return Ok(request) };
        let operations = issued_fences(submit);
        if enrollment_step::passes_unasked(operations.len(), request.validates_only()) {
            return Ok(request);
        }
        // The decision refuses a caller without the right, or answers its retry. Neither enrolls, reads or marks a register.
        if !request.admits_fence_writes() {
            return Ok(request);
        }
        // The lineage is the bound stable actor's lineage of the submitted name, never a namespace or actor the caller sent.
        let namespace = request.fence_namespace().ok_or_else(unbound_lineage)?;
        let registers = self.options.fence_registers.as_ref().ok_or_else(registers_unavailable)?;
        let seat = self.db_log.seat().ok_or_else(super::no_writer)?;
        let cell = Cell::new(seat.log.scope().cell.as_str());
        let database = DatabaseId::from_uuid(seat.log.database());
        let incarnation = head.fence_incarnation();
        let enrolled = self.ledgers_to_enroll(&operations, namespace, head);

        for &ledger in &enrolled {
            registers.enroll(&cell, namespace, ledger, database).await?;
        }
        let drain_count = self.begin_fence_read(namespace)?;
        let current_lineage = registers.current_lineage(&cell, namespace).await?;
        self.require_fence_drain_count(namespace, drain_count)?;

        if operations.iter().any(|op| stamps_lineage(op, &current_lineage, database)) {
            seat.log.mark_lineage_stamp(seat.epoch, namespace.0).await.map_err(rtdb_log::write_error)?;
        }

        self.require_fence_drain_count(namespace, drain_count)?;
        Ok(request.with_fence_admission(FenceAdmission { incarnation, namespace, enrolled, current_lineage })?
            .with_fence_read_count(drain_count)?)
    }
}

/// The fence writes of `submit` that name the issuer they were made under.
fn issued_fences(submit: &Submit) -> Vec<&FenceWrite> {
    submit.all_ops().filter_map(|op| match op {
        Mutation::Fence(write) if write.issuer().is_some() => Some(write),
        _ => None,
    }).collect()
}

/// Whether `op` stamps `database` with the lineage that the register holds.
fn stamps_lineage(op: &FenceWrite, current: &LineageStamp, database: DatabaseId) -> bool {
    match op {
        FenceWrite::Stamp { stamp, ledger } =>
            enrollment_step::marks_lineage(*ledger, stamp == current, stamp.issuer().lineage.ledger == database),
        FenceWrite::Raise { .. } | FenceWrite::Seal { .. } | FenceWrite::Confirm { .. } => false,
    }
}

fn enrollment_namespaces(head: &DbHead) -> EnrollmentNamespaces {
    let mut namespaces = EnrollmentNamespaces::new();
    for (namespace, ledger, tag) in head.fence_floors().ledgers() {
        namespaces.entry(namespace).or_default().push((ledger, tag));
    }
    namespaces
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
        enrollment_step::is_current(tag.map(|tag| tag.lineage == current.lineage)).then_some((ledger, current))
    }).collect())
}

fn registers_unavailable() -> Anomaly {
    Anomaly::from_code(
        rtdb_typed_model::errors::FENCE_REGISTERS_UNAVAILABLE,
        "The cell fence registers are unavailable",
    )
}

fn unbound_lineage() -> Anomaly {
    Anomaly::from_code(
        rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid).code(),
        "A fence write requires its lineage name and the authenticated actor that owns it",
    )
}

fn register_rebuilt() -> Anomaly {
    Anomaly::from_code(rtdb_typed_model::errors::FENCE_REGISTER_REBUILT, "Fence lineage admission is drained for a cell rebuild")
}
