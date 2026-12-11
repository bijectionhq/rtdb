//! Home-side cell authorization for uncommon tenure-fence operations.

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU64,
    sync::{Arc, Mutex},
    time::Duration,
};

use rtdb_fold_persisted::history::{DbHead, FencesEnrolled};
use rtdb_store::register::Cell;
use rtdb_tx::transact::{FenceAdmission, FenceGate, GuardedWrite};
use rtdb_typed::{
    fence::{FenceIncarnation, FenceIssuer, FenceNamespace, FenceRegister, FenceWrite, LineageStamp},
    submit::Mutation,
};
use rtdb_value::{coord::DatabaseId, error::{Anomaly, Result}};
use tokio_util::task::AbortOnDropHandle;

/// Conditional cell registers used by the home while making an ordered decision.
#[async_trait::async_trait]
pub trait FenceRegisters: Send + Sync {
    async fn enroll(
        &self, cell: &Cell, namespace: FenceNamespace, ledger: DatabaseId, database: DatabaseId,
    ) -> Result<()>;

    async fn current_lineage(&self, cell: &Cell, namespace: FenceNamespace) -> Result<LineageStamp>;
}

type EnrollmentMap = BTreeMap<(FenceNamespace, DatabaseId), FenceIssuer>;

/// Passive admission for a single-writer open. All keys are for this open's database and incarnation.
#[derive(Default)]
pub(super) struct FenceOpen {
    incarnation: Option<FenceIncarnation>,
    enrolled: Arc<Mutex<EnrollmentMap>>,
    _task: Option<AbortOnDropHandle<()>>,
}

impl super::WriterCore {
    pub async fn cold_fence_floors(&self, image: &rtdb_fold_persisted::placed_roots::ColdRoot) -> Result<FenceRegister> {
        let opened = rtdb_tx::replay::Committed::from_cold(
            self.options.database, &self.catalogs, self.options.adapter_receipt_retention, image,
        ).await?;
        Ok(opened.transactions.head().meta.fence_floors().clone())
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
                for (ledger, issuer) in enroll_open_namespace(&**registers, &cell, namespace, incarnation.database, &ledgers).await? {
                    tags.insert((namespace, ledger), issuer);
                }
            }
        }
        Ok(FencesEnrolled { incarnation, open, tags })
    }

    pub(super) fn start_fence_open(&mut self) {
        let head = &self.durable_transactions().head().meta;
        let incarnation = head.fence_incarnation();
        let mut open = FenceOpen { incarnation: Some(incarnation), ..FenceOpen::default() };
        let namespaces = enrollment_namespaces(head);
        if !namespaces.is_empty()
            && let Some(registers) = self.options.fence_registers.clone()
            && let Some(seat) = self.db_log.seat()
        {
            let ready = Arc::clone(&open.enrolled);
            let cell = Cell::new(seat.log.scope().cell.as_str());
            let monotonic = self.monotonic();
            open._task = Some(AbortOnDropHandle::new(tokio::spawn(async move {
                let enrollments = namespaces.into_iter().map(|(namespace, ledgers)| {
                    let (registers, ready, cell, monotonic) =
                        (Arc::clone(&registers), Arc::clone(&ready), cell.clone(), Arc::clone(&monotonic));
                    async move {
                        loop {
                            let enrolled = enroll_open_namespace(&*registers, &cell, namespace, incarnation.database, &ledgers)
                                .await;
                            match enrolled {
                                Ok(enrolled) => {
                                    for (ledger, issuer) in enrolled {
                                        admit_open(&ready, namespace, ledger, issuer);
                                    }
                                    break;
                                }
                                Err(error) if error.retry() == rtdb_value::error::Retry::Never => break,
                                Err(_) => monotonic.sleep(Duration::from_secs(1)).await,
                            }
                        }
                    }
                });
                futures::future::join_all(enrollments).await;
            })));
        }
        self.seat.fence_open = open;
    }

    pub(super) fn with_local_fence_gate(&self, request: GuardedWrite, head: &DbHead) -> Result<GuardedWrite> {
        let Some(premises) = request.fence_premises().filter(|premises| !premises.claims.is_empty())
        else { return Ok(request) };
        let incarnation = head.fence_incarnation();
        let open = &self.seat.fence_open;
        let ready = open.enrolled.lock().expect("fence enrollment lock");
        let pending = premises.claims.iter().map(|claim| claim.fence).find(|fence| {
            open.incarnation != Some(incarnation)
                || !ready.get(&(fence.namespace, fence.key.lineage.ledger))
                    .is_some_and(|held| held.lineage == fence.key.lineage)
        });
        request.with_fence_gate(FenceGate { incarnation, enrolled: pending.is_none(), pending })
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
            let ledger = op.ledger();
            let issued = op.issuer()?;
            let known = head.fence_floors().enrollment(namespace, ledger);
            let checked_open = self.seat.fence_open.enrolled.lock().expect("fence enrollment lock")
                .contains_key(&(namespace, ledger));
            (known.is_none_or(|tag| tag.store_epoch != issued.store_epoch)
                || !checked_open).then_some(ledger)
        }).collect();

        for &ledger in &enrolled {
            registers.enroll(&cell, namespace, ledger, database).await?;
        }
        let current_lineage = registers.current_lineage(&cell, namespace).await?;

        if operations.iter().any(|op| matches!(op, FenceWrite::Stamp { stamp, ledger: true } if
            stamp == &current_lineage && stamp.issuer().lineage.ledger == database))
        {
            seat.log.mark_lineage_stamp(seat.epoch.0, namespace.0).await.map_err(rtdb_log::write_error)?;
        }

        if !self.is_sharded() && self.seat.fence_open.incarnation == Some(incarnation) {
            for operation in operations {
                let ledger = operation.ledger();
                if current_lineage.admit(operation, enrolled.contains(&ledger)).is_ok() {
                    admit_open(&self.seat.fence_open.enrolled, namespace, ledger, current_lineage.issuer());
                }
            }
        }
        request.with_fence_admission(FenceAdmission { incarnation, namespace, enrolled, current_lineage })
    }
}

fn enrollment_namespaces(head: &DbHead) -> BTreeMap<FenceNamespace, Vec<(DatabaseId, Option<FenceIssuer>)>> {
    let mut namespaces = BTreeMap::<_, Vec<_>>::new();
    for (namespace, ledger, tag) in head.fence_floors().ledgers() {
        namespaces.entry(namespace).or_default().push((ledger, tag));
    }
    namespaces
}

fn admit_open(ready: &Mutex<EnrollmentMap>, namespace: FenceNamespace, ledger: DatabaseId, issuer: FenceIssuer) {
    let mut held = ready.lock().expect("fence enrollment lock");
    let tag = held.entry((namespace, ledger)).or_insert(issuer);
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
