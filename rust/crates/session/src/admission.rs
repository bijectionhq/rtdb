use std::sync::Arc;

use {
    rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp, coord::Cut as Basis},
    rtdb_budget::memory::{MemoryBudget, MemoryReservation},
    rtdb_log::selection::At,
    rtdb_tx::transaction_api::{NativeReceipt, NativeTxStatus, request, workload::{Authority, denied}},
};
use tokio_util::sync::CancellationToken;

use rtdb_auth::{GrantKind, GrantView, Permit, Principal, Verb};
use crate::{
    AppointmentAccess, NativeWrite, QueryView, ServingScope, StatementRead, TransactionWriter, WorkloadAction,
    WorkloadReply, WorkloadRequest,
    connection::Caller,
    cut::{QuerySource, Reads},
    feeds::{ChangePage, Changes, WorkloadReadCut},
    node_runtime::{Database, Node},
};

pub enum Admitted<'a> {
    Unscoped(Ports<'a>),
    Labelled(Ports<'a>, ServingScope),
    Workload(Ports<'a>, GrantView<'a>),
}

pub struct Ports<'a> {
    database: &'a Arc<Database>,
    node: &'a Node,
    principal: &'a Principal,
    cancellation: &'a CancellationToken,
}

pub enum AdmittedStatus {
    Unscoped(NativeTxStatus),
    Labelled(NativeTxStatus),
    Workload(NativeReceipt),
}

/// Passive admission gate installed once across gRPC services (Pass N §2, §3.3).
/// Maps `(principal, verb, database)` to an admitted database attachment using live access checks.
#[derive(Clone)]
pub struct ServiceAdmission {
    node: Node,
}

impl ServiceAdmission {
    pub fn new(node: Node) -> Self {
        Self { node }
    }

    pub fn admit_database<'a>(
        &'a self,
        caller: &'a Caller<Principal>,
        database: &'a Arc<Database>,
        verb: Verb,
        cancellation: &'a CancellationToken,
    ) -> Result<Admitted<'a>> {
        admit(caller, database, verb, &self.node, cancellation)
    }

    pub fn resolve_and_check(
        &self,
        principal: &Principal,
        database_name: &str,
        verb: Verb,
        cancellation: &CancellationToken,
    ) -> Result<Arc<Database>> {
        let database = self.node.catalog().database(database_name)?;
        let _ = principal.permits(verb, Some(database.name()))?;
        check_attachment(principal, &database, &self.node, cancellation)?;
        Ok(database)
    }
}

pub fn admit<'a>(
    caller: &'a Caller<Principal>, database: &'a Arc<Database>, verb: Verb,
    node: &'a Node, cancellation: &'a CancellationToken,
) -> Result<Admitted<'a>> {
    let ports = Ports { database, node, principal: &caller.principal, cancellation };
    let admitted = match caller.principal.permits(verb, Some(database.name()))? {
        Permit::Unscoped => Admitted::Unscoped(ports),
        Permit::Labelled(scope) => {
            scope.admit(database.name(), database.database_id())?;
            Admitted::Labelled(ports, ServingScope {
                labels: scope.labels().clone(),
                receipt_namespace: scope.receipt_namespace(),
                hold: None,
            })
        }
        Permit::Workload(grant) => Admitted::Workload(ports, grant),
    };
    admitted.check_still_attached()?;
    Ok(admitted)
}

pub fn check_attachment(
    principal: &Principal, database: &Arc<Database>, node: &Node, cancellation: &CancellationToken,
) -> Result<()> {
    database.serving().authorize_provisioned(principal.user_id())?;
    if let Some(scope) = principal.label_scope() {
        scope.revalidate(node.now())?;
    }
    if cancellation.is_cancelled() { return Err(interrupted()); }
    node.catalog().with_current_attachment(database, || Ok(())).map_err(|_| {
        Anomaly::new(AnomalyCategory::Unavailable, "rtdb/unavailable", "Database attachment changed during the request")
    })
}

impl Admitted<'_> {
    fn ports(&self) -> &Ports<'_> {
        match self {
            Self::Unscoped(ports) | Self::Labelled(ports, _) | Self::Workload(ports, _) => ports,
        }
    }

    pub fn scope(&self) -> Option<&ServingScope> {
        match self {
            Self::Labelled(_, scope) => Some(scope),
            _ => None,
        }
    }

    pub fn scope_mut(&mut self) -> Option<&mut ServingScope> {
        match self {
            Self::Labelled(_, scope) => Some(scope),
            _ => None,
        }
    }

    pub fn check_still_attached(&self) -> Result<()> {
        let ports = self.ports();
        check_attachment(ports.principal, ports.database, ports.node, ports.cancellation)?;
        if let Self::Workload(_, grant) = self {
            grant.check_attachment(ports.database.database_id(), ports.node.now())?;
        }
        Ok(())
    }

    pub fn workload_binding(&self) -> Result<Option<([u8; 32], [u8; 32])>> {
        let Self::Workload(ports, grant) = self else { return Ok(None); };
        let grant = grant.grant();
        let (authority, _, _) = grant.assignment(ports.database.name(), ports.database.database_id(), ports.node.now())?;
        let binding = authority.assignment_binding()?.ok_or_else(denied)?;
        Ok(Some((grant.receipt_namespace(), binding)))
    }

    pub async fn workload_cut(&self) -> Result<WorkloadReadCut> {
        let Self::Workload(ports, grant) = self else { return Err(denied()); };
        self.check_still_attached()?;
        let grant = grant.grant();
        let (authority, point, expires_at) = grant.assignment(ports.database.name(), ports.database.database_id(), ports.node.now())?;
        let cut = ports.database.serving().write().read_workload_cut(
            point, grant.receipt_namespace(), expires_at, authority, ports.cancellation,
        ).await?;
        self.check_still_attached()?;
        Ok(cut)
    }

    pub async fn query(&self, source: QuerySource, track_labels: bool, now: Timestamp) -> Result<QueryView> {
        let ports = self.ports();
        self.check_still_attached()?;
        let query = ports.database.serving().query();
        match self {
            Self::Unscoped(_) => query.open(source, false, now, ports.cancellation).await,
            Self::Labelled(_, scope) => query.query_scoped(source, track_labels, now, scope, ports.cancellation).await,
            Self::Workload(_, _) => {
                let cut = self.workload_cut().await?;
                query.query_workload_root(source, cut, now, ports.cancellation).await
            }
        }
    }

    pub async fn check_query_delivery(
        &self, basis: Basis, generation: Option<u64>,
    ) -> Result<()> {
        self.check_still_attached()?;
        if let Self::Workload(..) = self {
            let cut = self.workload_cut().await?;
            if basis.database_id() != cut.basis.database_id() || basis > cut.basis {
                return Err(Anomaly::unsupported("rtdb/unsupported", "managed-workload.read-root"));
            }
        }
        if generation.is_some() {
            let ports = self.ports();
            ports.database.serving().query().check_read_delivery(generation, ports.cancellation).await?;
        }
        self.check_still_attached()
    }

    pub async fn changes(&self, change: Changes, memory: &Arc<MemoryBudget>) -> Result<(ChangePage, StatementRead)> {
        let ports = self.ports();
        self.check_still_attached()?;
        let database = ports.database;
        let feed = database.serving().feed();
        let cancellation = ports.cancellation;
        match self {
            Self::Unscoped(_) => {
                let context = cancellation.run_until_cancelled(
                    ports.node.wire_query_context(database.name(), ports.principal, false, cancellation),
                ).await.ok_or_else(interrupted)??;
                self.check_still_attached()?;
                feed.changes_with_delivery(change, context, cancellation).await
            }
            Self::Labelled(_, scope) => {
                let now = ports.node.now();
                let page = feed.changes_scoped(change, scope, cancellation).await?;
                let read = StatementRead::from_view(
                    database.name(), &database.query_files(), None, Arc::clone(memory), now, cancellation,
                )?;
                Ok((page, read.with_plaintext()))
            }
            Self::Workload(_, _) => {
                let (page, cut) = change.poll_workload(feed, ports.node.monotonic().as_ref(), cancellation, || async {
                    self.workload_cut().await
                }, std::convert::identity, interrupted).await?;
                let now = ports.node.now();
                let source = QuerySource::new(At::Exactly(cut.basis), Reads::Tables(change.read_tables()));
                let view = database.serving().query().query_workload_root(source, cut, now, cancellation).await?;
                let read = StatementRead::from_view(
                    database.name(), &database.query_files(), Some(view.snapshot), Arc::clone(memory), now, cancellation,
                )?;
                Ok((page, read.with_plaintext()))
            }
        }
    }

    pub async fn transact(&self, request: NativeWrite) -> Result<NativeReceipt> {
        let ports = self.ports();
        self.check_still_attached()?;
        let receipt = self.transaction_writer()?.transact(request, ports.cancellation).await?;
        self.check_still_attached()?;
        Ok(receipt)
    }

    pub async fn execute_workload(
        &self, authority: Authority, key: Vec<u8>, transaction: Option<request::Transact>,
        digest: [u8; 32], memory: Arc<MemoryReservation>,
    ) -> Result<(WorkloadReply, [u8; 32])> {
        let Self::Workload(ports, grant) = self else { return Err(denied()); };
        self.check_still_attached()?;
        let grant = grant.grant();
        let (granted, point, expires_at) = grant.assignment(
            ports.database.name(), ports.database.database_id(), ports.node.now(),
        )?;
        let request = WorkloadAction::authorize(authority, granted)?
            .request(point, grant.receipt_namespace(), expires_at, key, transaction, digest, memory)?;
        let namespace = request.namespace();
        let reply = ports.database.serving().write().execute(request, ports.cancellation).await?;
        self.check_still_attached()?;
        Ok((reply, namespace))
    }

    /// `TxStatus` for `key`, its receipt read at the shard owning the place `anchor` names (SHARD-v1 §7), at `Home`
    /// where it names none. A workload's receipt is home-keyed, so its status names no anchor.
    pub async fn tx_status(
        &self, key: Vec<u8>, anchor: Option<request::Anchor>, decision_owner: Option<[u8; 32]>, appointment_owner: Option<[u8; 32]>,
    ) -> Result<AdmittedStatus> {
        let ports = self.ports();
        self.check_still_attached()?;
        if anchor.is_some() && matches!(self, Self::Workload(..)) {
            return Err(Anomaly::incorrect(rtdb_tx::transact::ANCHOR_UNSUPPORTED, "A workload's receipt is not anchored at a place"));
        }
        let writer = ports.database.serving().write();
        let status = match self {
            Self::Workload(_, grant) if grant.kind() == GrantKind::FundedAppointment => {
                let appointment = AppointmentAccess::from_grant(
                    grant.grant(), ports.database.name(), ports.database.database_id(), ports.node.now(),
                )?;
                let status = writer.appointment_status(&appointment, &key, ports.cancellation).await?;
                AdmittedStatus::Unscoped(status)
            }
            Self::Workload(_, grant) => {
                let (authority, point, expires_at) = grant.grant().assignment(
                    ports.database.name(), ports.database.database_id(), ports.node.now(),
                )?;
                let request = WorkloadRequest::receipt_status(point, expires_at, authority, key)?;
                let WorkloadReply::Receipt(receipt) = writer.execute(request, ports.cancellation).await? else {
                    return Err(denied());
                };
                AdmittedStatus::Workload(receipt)
            }
            _ => {
                let status = self.transaction_writer()?
                    .tx_status(&key, anchor.as_ref(), decision_owner, appointment_owner, ports.cancellation).await?;
                match self {
                    Self::Labelled(..) => AdmittedStatus::Labelled(status),
                    _ => AdmittedStatus::Unscoped(status),
                }
            }
        };
        self.check_still_attached()?;
        Ok(status)
    }

    fn transaction_writer(&self) -> Result<TransactionWriter<'_>> {
        let writer = self.ports().database.serving().write();
        match self {
            Self::Unscoped(_) => Ok(TransactionWriter::Unscoped(writer)),
            Self::Labelled(_, scope) => Ok(TransactionWriter::Scoped { writer, scope: scope.clone() }),
            Self::Workload(..) => Err(denied()),
        }
    }
}

fn interrupted() -> Anomaly {
    Anomaly::new(AnomalyCategory::Interrupted, "rtdb/request-cancelled", "The request was cancelled")
}
