use rtdb_database::feeds::{ChangePage, Changes};
use std::sync::Arc;

use {
    rtdb_budget::memory::MemoryBudget,
    rtdb_database::read_selector::ReadSelector,
    rtdb_effects::WallTime,
    rtdb_tx::transaction_api::{NativeReceipt, request},
    rtdb_value::{coord::Cut as Basis, error::{Anomaly, Kind, Result, UnavailableKind}, timestamp::Timestamp},
};
use tokio_util::sync::CancellationToken;

use rtdb_auth::{AccessTarget, LabelCoverage, Principal, Right};
use rtdb_value::labels::ReaderScope;
use crate::{
    AdmittedQuery, NativeWrite, ServingScope, StatementRead, TransactionWriter,
    connection::Caller,
    node_runtime::{Database, Node},
};

pub enum Admitted<'a> {
    Unscoped { ports: Ports<'a>, receipt_namespace: [u8; 32] },
    Labelled(Ports<'a>, ServingScope),
}

pub struct Ports<'a> {
    database: &'a Arc<Database>,
    node: &'a Node,
    principal: &'a Principal,
    cancellation: &'a CancellationToken,
}

pub enum AdmittedStatus {
    Unscoped(NativeReceipt),
    Labelled(NativeReceipt),
}

/// Passive admission gate installed once across gRPC services (Pass N §2, §3.3).
/// Maps `(principal, right, database)` to an admitted database attachment using live access checks.
#[derive(Clone)]
pub struct ServiceAdmission {
    node: Node,
}

/// The immutable target and enrollment fence verified by an exact-replica resolver.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExactReplicaTarget {
    pub database: String,
    pub id: [u8; 16],
    pub birth_key: Vec<u8>,
    pub cell: String,
    pub installation: uuid::Uuid,
    pub instance: uuid::Uuid,
}

impl ServiceAdmission {
    pub fn new(node: Node) -> Self {
        Self { node }
    }

    pub fn admit_database<'a>(
        &'a self,
        caller: &'a Caller<Principal>,
        database: &'a Arc<Database>,
        right: Right,
        cancellation: &'a CancellationToken,
    ) -> Result<Admitted<'a>> {
        admit(caller, database, right, &self.node, cancellation)
    }

    pub fn admit_exact_replica(
        &self, principal: &Principal, target: &ExactReplicaTarget, cancellation: &CancellationToken,
    ) -> Result<ReaderScope> {
        if cancellation.is_cancelled() {
            return Err(Anomaly::from_code(crate::errors::CONNECTION_CANCELLED, "The replica read was cancelled"));
        }
        if let Some(capability) = principal.capability() {
            let access = AccessTarget::Database {
                id: target.id, birth_key: &target.birth_key, labels: capability.label_coverage(),
            };
            if capability.cell().as_str() != target.cell
                || !capability.rights_on(access, WallTime::from_micros(self.node.now().0))?.contains(Right::Read)
            {
                return Err(Anomaly::from_code(rtdb_auth::errors::CAPABILITY_TARGET, "The capability cannot read the enrolled replica target"));
            }
            Ok(capability.reader_scope())
        } else {
            principal.authorize_scoped(&target.database, Right::Read)
        }
    }

    /// Resolves a database name under the caller's authority and current attachment grant.
    pub fn resolve_and_check(
        &self,
        principal: &Principal,
        database_name: &str,
        right: Right,
        cancellation: &CancellationToken,
    ) -> Result<Arc<Database>> {
        self.node.ensure_open()?;
        if cancellation.is_cancelled() { return Err(interrupted()); }
        let now = self.node.clock().now();
        authorize_database_request(principal, database_name, right, Timestamp(now.as_micros()))?;
        let database = self.node.catalog().database(database_name).map_err(|_| catalog_not_admitted())?;
        if let Some(capability) = principal.capability() {
            let (pool, birth_key) = database.serving().placed().capability_scope().ok_or_else(catalog_not_admitted)?;
            if capability.pool().as_str() != pool { return Err(catalog_not_admitted()); }
            principal.authorize_capability(
                AccessTarget::Database { id: database.database_id(), birth_key, labels: capability.label_coverage() },
                rtdb_auth::RightSet::only(right), now,
            ).map_err(|_| catalog_not_admitted())?;
        }
        check_attachment(principal, &database, &self.node, cancellation).map_err(|_| catalog_not_admitted())?;
        Ok(database)
    }
}

pub(crate) fn catalog_not_admitted() -> Anomaly {
    Anomaly::from_code(rtdb_auth::errors::DATABASE_NOT_GRANTED, "The database is not available to this reader")
}

/// Checks the part of a named request's authority that does not depend on an attachment.
pub(crate) fn authorize_database_request(principal: &Principal, name: &str, right: Right, now: Timestamp) -> Result<()> {
    let result = if let Some(capability) = principal.capability() {
        capability.check(WallTime::from_micros(now.0)).and_then(|()| {
            if capability.rights().contains(right) { Ok(()) } else { Err(catalog_not_admitted()) }
        })
    } else {
        principal.authorize_scoped(name, right).map(|_| ())
    };
    result.map_err(|error| {
        if error.code == rtdb_auth::errors::READ_ONLY_GRANT { error } else { catalog_not_admitted() }
    })
}

pub(crate) fn authorize_principal(
    principal: &Principal,
    database: &Database,
    right: Right,
    now: Timestamp,
) -> Result<ReaderScope> {
    if let Some(capability) = principal.capability() {
        let (pool, birth_key) = database.serving().placed().capability_scope().ok_or_else(catalog_not_admitted)?;
        if capability.pool().as_str() != pool { return Err(catalog_not_admitted()); }
        principal.authorize_capability(
            AccessTarget::Database { id: database.database_id(), birth_key, labels: capability.label_coverage() },
            rtdb_auth::RightSet::only(right), WallTime::from_micros(now.0),
        )?;
        Ok(capability.reader_scope())
    } else {
        principal.authorize_scoped(database.name(), right)
    }
}

pub fn admit<'a>(
    caller: &'a Caller<Principal>,
    database: &'a Arc<Database>,
    right: Right,
    node: &'a Node,
    cancellation: &'a CancellationToken,
) -> Result<Admitted<'a>> {
    let reader_scope = authorize_principal(&caller.principal, database, right, node.now())?;
    let principal = &caller.principal;
    let coverage = principal.labels_on(database.name());
    let receipt_namespace = match coverage {
        LabelCoverage::All => principal.receipt_namespace(),
        LabelCoverage::Only(_) => {
            let birth_key = database.serving().placed().feed_key().ok_or_else(|| {
                Anomaly::from_code(Kind::Unavailable(UnavailableKind::KeyMissing).code(),
                    "The database's authenticated birth key is unavailable")
            })?;
            principal.receipt_namespace_for(database.database_id(), birth_key, coverage)
        }
    }.into_bytes();
    let ports = Ports { database, node, principal, cancellation };
    let admitted = match coverage {
        LabelCoverage::All => Admitted::Unscoped { ports, receipt_namespace },
        LabelCoverage::Only(labels) => {
            let mut labels = labels.clone();
            if reader_scope == ReaderScope::PublicOnly {
                labels.read.clear();
            }
            Admitted::Labelled(ports, ServingScope { labels, receipt_namespace, hold: None })
        }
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
    rtdb_database::serving::check_attachment(
        database.as_ref(), principal.tenant_member(), || {
            if let Some(capability) = principal.capability() {
                capability.check(WallTime::from_micros(node.now().0))?;
            }
            Ok(())
        },
        cancellation,
        || node.catalog().with_current_attachment(database, || Ok(())),
    )
}

impl Admitted<'_> {
    fn ports(&self) -> &Ports<'_> {
        match self {
            Self::Unscoped { ports, .. } | Self::Labelled(ports, _) => ports,
        }
    }

    pub fn scope(&self) -> Option<&ServingScope> {
        match self {
            Self::Labelled(_, scope) => Some(scope),
            Self::Unscoped { .. } => None,
        }
    }

    pub fn scope_mut(&mut self) -> Option<&mut ServingScope> {
        match self {
            Self::Labelled(_, scope) => Some(scope),
            Self::Unscoped { .. } => None,
        }
    }

    pub fn check_still_attached(&self) -> Result<()> {
        let ports = self.ports();
        check_attachment(ports.principal, ports.database, ports.node, ports.cancellation)
    }

    /// The read `at` admits for the statements of `sql`: unscoped, routed across shards by their bound scans; label
    /// scoped, at the raw cut its projected selection names. Its statements each open the tables they scan.
    pub async fn query(&self, at: ReadSelector, sql: &str, track_labels: bool, now: Timestamp) -> Result<AdmittedQuery> {
        let ports = self.ports();
        self.check_still_attached()?;
        let query = ports.database.serving().query();
        match self {
            Self::Unscoped { .. } => {
                let mut admitted = query.admit_sql(at, ports.database.name(), sql, now, ports.cancellation).await?;
                admitted.reader_scope = ports.principal.reader_scope(ports.database.name());
                Ok(admitted)
            }
            Self::Labelled(_, scope) => query.query_scoped(at, track_labels, now, scope, ports.cancellation).await,
        }
    }

    pub async fn check_query_delivery(&self, _basis: Basis, generation: Option<u64>) -> Result<()> {
        self.check_still_attached()?;
        if generation.is_some() {
            let ports = self.ports();
            ports.database.serving().placed().check_read_delivery(generation, ports.cancellation).await?;
        }
        self.check_still_attached()
    }

    pub async fn changes(&self, change: Changes, memory: &Arc<MemoryBudget>) -> Result<(ChangePage, StatementRead)> {
        let ports = self.ports();
        self.check_still_attached()?;
        let database = ports.database;
        let feed = database.serving().feed();
        let cancellation = ports.cancellation;
        let (page, read) = match self {
            Self::Unscoped { .. } => {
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
                let scope = ports.principal.reader_scope(database.name());
                feed.changes_with_delivery(change, context, &scope, cancellation).await?
            }
            Self::Labelled(_, scope) => {
                cancellation
                    .run_until_cancelled(ports.principal.revalidate(ports.node.now()))
                    .await
                    .ok_or_else(interrupted)??;
                self.check_still_attached()?;
                let now = ports.node.now();
                let page = feed.changes_scoped(change, scope, cancellation).await?;
                let read = StatementRead::without_partitions(
                    database.name(),
                    database.storage(),
                    Arc::clone(memory),
                    now,
                    ports.node.wire_observation(None),
                    cancellation,
                )?;
                (page, read)
            }
        };
        let snapshot = ports.node.monotonic().now();
        self.check_delivery_after_read(snapshot).await?;
        Ok((page, read))
    }

    async fn check_delivery_after_read(&self, snapshot: rtdb_effects::Tick) -> Result<()> {
        let ports = self.ports();
        assert!(snapshot <= ports.node.monotonic().now(), "the change-feed snapshot precedes the final authority check");
        ports.principal.revalidate(ports.node.now()).await?;
        self.check_still_attached()
    }

    pub async fn transact(&self, request: NativeWrite) -> Result<NativeReceipt> {
        let ports = self.ports();
        self.check_still_attached()?;
        let visibility = ports.principal.decision_visibility(ports.database.name());
        let receipt = self.transaction_writer().transact(request, visibility, ports.cancellation).await?;
        confirm_transact_reply(receipt, || self.check_still_attached())
    }

    /// `TxStatus` for `key`, its receipt read at the shard owning the place `anchor` names (SHARD-v1 §7), at `Home`
    /// where it names none.
    pub async fn tx_status(
        &self,
        key: Vec<u8>,
        anchor: Option<request::Anchor>,
    ) -> Result<AdmittedStatus> {
        let ports = self.ports();
        self.check_still_attached()?;
        let receipt = self
            .transaction_writer()
            .tx_status(&key, anchor.as_ref(), ports.cancellation)
            .await?;
        self.check_still_attached()?;
        Ok(match self {
            Self::Labelled(..) => AdmittedStatus::Labelled(receipt),
            Self::Unscoped { .. } => AdmittedStatus::Unscoped(receipt),
        })
    }

    fn transaction_writer(&self) -> TransactionWriter<'_> {
        let writer = self.ports().database.serving().write();
        match self {
            Self::Unscoped { receipt_namespace, .. } => TransactionWriter::Unscoped { writer, namespace: *receipt_namespace },
            Self::Labelled(_, scope) => TransactionWriter::Scoped { writer, scope: scope.clone() },
        }
    }
}

fn confirm_transact_reply(receipt: NativeReceipt, check_attachment: impl FnOnce() -> Result<()>) -> Result<NativeReceipt> {
    check_attachment().map_err(Anomaly::with_prior_use_unknown)?;
    Ok(receipt)
}

fn interrupted() -> Anomaly {
    Anomaly::from_code(rtdb_database::errors::REQUEST_CANCELLED, "The request was cancelled")
}

#[cfg(test)]
#[test]
fn native_reply_failure_preserves_the_reason_and_leaves_prior_use_unknown() {
    use rtdb_tx::transaction_api::NativeOutcome;
    use rtdb_value::error::{OutcomeEffect, Retry};

    let detached = Anomaly::gone("The original attachment moved");
    assert_eq!(detached.effect(), OutcomeEffect::NotApplied);
    let receipt = || NativeReceipt {
        key: vec![7; 16], basis: Basis::new([2; 16], 9), system_time: Timestamp(10),
        outcome: NativeOutcome::Refused(detached.clone()), replayed: true,
        unreadable_by: None, cancelled_deadlines: Vec::new(),
    };
    let refusal = confirm_transact_reply(receipt(), || Err(detached.clone())).err().unwrap();
    assert_eq!(refusal.kind, detached.kind);
    assert_eq!(refusal.effect(), OutcomeEffect::MayHaveApplied);
    assert_eq!(refusal.retry(), Retry::ResolveFirst);

    let confirmed = confirm_transact_reply(receipt(), || Ok(())).unwrap();
    assert_eq!(confirmed.key, vec![7; 16]);
    assert_eq!(confirmed.basis, Basis::new([2; 16], 9));
    assert!(matches!(confirmed.outcome, NativeOutcome::Refused(refused) if refused == detached));
}
