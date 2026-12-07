use std::sync::Arc;

use {
    rtdb_budget::memory::MemoryBudget,
    rtdb_effects::WallTime,
    rtdb_tx::transaction_api::{NativeReceipt, NativeTxStatus, request},
    rtdb_value::{coord::Cut as Basis, error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp},
};
use tokio_util::sync::CancellationToken;

use rtdb_auth::{LabelCoverage, Principal, Right};
use crate::{
    NativeWrite, QueryView, ServingScope, StatementRead, TransactionWriter,
    connection::Caller,
    cut::QuerySource,
    feeds::{ChangePage, Changes},
    node_runtime::{Database, Node},
};

pub enum Admitted<'a> {
    Unscoped(Ports<'a>),
    Labelled(Ports<'a>, ServingScope),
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
    caller: &'a Caller<Principal>,
    database: &'a Arc<Database>,
    right: Right,
    node: &'a Node,
    cancellation: &'a CancellationToken,
) -> Result<Admitted<'a>> {
    caller.principal.authorize_right(database.name(), right)?;
    let ports = Ports { database, node, principal: &caller.principal, cancellation };
    let admitted = match caller.principal.labels_on(database.name()) {
        LabelCoverage::All => Admitted::Unscoped(ports),
        LabelCoverage::Only(labels) => Admitted::Labelled(
            ports,
            ServingScope {
                labels: labels.clone(),
                receipt_namespace: caller
                    .principal
                    .receipt_namespace_for(database.database_id(), &[], &LabelCoverage::Only(labels.clone()))
                    .into_bytes(),
                hold: None,
            },
        ),
    };
    admitted.check_still_attached()?;
    Ok(admitted)
}

pub fn check_attachment(
    principal: &Principal,
    database: &Arc<Database>,
    node: &Node,
    cancellation: &CancellationToken,
) -> Result<()> {
    database.serving().authorize_provisioned(principal.user_id())?;
    if let Some(capability) = principal.capability() {
        capability.check(WallTime::from_micros(node.now().0))?;
    }
    if cancellation.is_cancelled() {
        return Err(interrupted());
    }
    node.catalog().with_current_attachment(database, || Ok(())).map_err(|_| {
        Anomaly::new(AnomalyCategory::Unavailable, "rtdb/unavailable", "Database attachment changed during the request")
    })
}

impl Admitted<'_> {
    fn ports(&self) -> &Ports<'_> {
        match self {
            Self::Unscoped(ports) | Self::Labelled(ports, _) => ports,
        }
    }

    pub fn scope(&self) -> Option<&ServingScope> {
        match self {
            Self::Labelled(_, scope) => Some(scope),
            Self::Unscoped(_) => None,
        }
    }

    pub fn scope_mut(&mut self) -> Option<&mut ServingScope> {
        match self {
            Self::Labelled(_, scope) => Some(scope),
            Self::Unscoped(_) => None,
        }
    }

    pub fn check_still_attached(&self) -> Result<()> {
        let ports = self.ports();
        check_attachment(ports.principal, ports.database, ports.node, ports.cancellation)
    }

    pub async fn query(&self, source: QuerySource, track_labels: bool, now: Timestamp) -> Result<QueryView> {
        let ports = self.ports();
        self.check_still_attached()?;
        let query = ports.database.serving().query();
        match self {
            Self::Unscoped(_) => query.open(source, false, now, ports.cancellation).await,
            Self::Labelled(_, scope) => query.query_scoped(source, track_labels, now, scope, ports.cancellation).await,
        }
    }

    pub async fn check_query_delivery(&self, _basis: Basis, generation: Option<u64>) -> Result<()> {
        self.check_still_attached()?;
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
                let context = cancellation
                    .run_until_cancelled(ports.node.wire_query_context(
                        database.name(),
                        ports.principal,
                        false,
                        cancellation,
                    ))
                    .await
                    .ok_or_else(interrupted)??;
                self.check_still_attached()?;
                feed.changes_with_delivery(change, context, cancellation).await
            }
            Self::Labelled(_, scope) => {
                let now = ports.node.now();
                let page = feed.changes_scoped(change, scope, cancellation).await?;
                let read = StatementRead::from_view(
                    database.name(),
                    &database.query_files(),
                    None,
                    Arc::clone(memory),
                    now,
                    cancellation,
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

    /// `TxStatus` for `key`, its receipt read at the shard owning the place `anchor` names (SHARD-v1 §7), at `Home`
    /// where it names none.
    pub async fn tx_status(
        &self,
        key: Vec<u8>,
        anchor: Option<request::Anchor>,
        decision_owner: Option<[u8; 32]>,
        appointment_owner: Option<[u8; 32]>,
    ) -> Result<AdmittedStatus> {
        let ports = self.ports();
        self.check_still_attached()?;
        let status = self
            .transaction_writer()?
            .tx_status(&key, anchor.as_ref(), decision_owner, appointment_owner, ports.cancellation)
            .await?;
        self.check_still_attached()?;
        Ok(match self {
            Self::Labelled(..) => AdmittedStatus::Labelled(status),
            Self::Unscoped(_) => AdmittedStatus::Unscoped(status),
        })
    }

    fn transaction_writer(&self) -> Result<TransactionWriter<'_>> {
        let writer = self.ports().database.serving().write();
        match self {
            Self::Unscoped(_) => Ok(TransactionWriter::Unscoped(writer)),
            Self::Labelled(_, scope) => Ok(TransactionWriter::Scoped { writer, scope: scope.clone() }),
        }
    }
}

fn interrupted() -> Anomaly {
    Anomaly::new(AnomalyCategory::Interrupted, "rtdb/request-cancelled", "The request was cancelled")
}
