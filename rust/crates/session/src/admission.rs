use rtdb_adapter_feeds::feeds::{ChangePage, Changes};
use std::{collections::BTreeSet, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_attachment::read_selector::ReadSelector;
use logkeeper_effects::WallTime;
use rtdb_tx_contract::transaction_api::{NativeReceipt, request};
use rtdb_value::{error::{Anomaly, Key, Result, WriteEnd}, timestamp::Timestamp};
use tokio_util::sync::CancellationToken;

use rtdb_trust::principal::Principal;
use rtdb_trust::{
    authorization::{Authorized, DatabaseTarget},
    capability::LabelCoverage,
    release::AnswerRelease,
    rights::{Right, RightSet, WritePath, WriteUse},
};
use rtdb_attachment::access::AttachmentAccess;
use rtdb_domain::scope::{ScopeGrant, ScopeFilter};
use rtdb_domain::{names::{CellName, PoolName}};
use crate::{
    AdmittedQuery, NativeWrite, ServingScope, StatementRead, TransactionWriter,
    connection::Caller,
    node_runtime::{Database, Node},
    serving::{HeldQueryDelivery, ScopedChangePage},
    statement_read::MaterializedDelivery,
};

pub struct Admitted<'a> {
    ports: Ports<'a>,
    authority: DatabaseAdmission,
    coordinates: ReadCoordinates,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admission_step;
mod authority;
pub(crate) use authority::DatabaseAdmission;

impl DatabaseAdmission {
    /// The release of one answer page of `database`, given only while that attachment is the current one of its name.
    /// Every page that this node reads from its own databases is released here.
    pub(crate) fn release_page(self, principal: &Principal, database: &Arc<Database>, node: &Node) -> Result<AnswerRelease> {
        node.catalog().with_current_attachment(database, || self.into_answer_release(principal, database.name(), node))
    }

    /// Consumes `principal`'s current Read admission of `database` into the release of one answer page: a capability
    /// permit bounded by its own window from `node`'s clocks, or the configured account's current grant.
    fn into_answer_release(self, principal: &Principal, database: &str, node: &Node) -> Result<AnswerRelease> {
        match self {
            Self::Capability(permit) => {
                let capability = principal.capability().ok_or_else(catalog_not_admitted)?;
                permit.into_answer_release(capability, node.monotonic().now(), WallTime::from_micros(node.now().0))
            }
            Self::Configured(_) => Ok(principal.configured_read(database)?.into_answer_release()),
        }
    }
}

/// A caller's admitted Read of one exact replica, which releases the replica's answer pages.
pub struct ReplicaAdmission<'a> {
    principal: &'a Principal,
    database: &'a str,
    node: &'a Node,
    authority: DatabaseAdmission,
}

impl ReplicaAdmission<'_> {
    pub fn reader_scope(&self) -> &ScopeFilter {
        self.authority.reader_scope()
    }

    /// Consumes this admission into the release of one answer page.
    pub fn into_answer_release(self) -> Result<AnswerRelease> {
        self.authority.into_answer_release(self.principal, self.database, self.node)
    }
}

struct Ports<'a> {
    database: &'a Arc<Database>,
    node: &'a Node,
    principal: &'a Principal,
    cancellation: &'a CancellationToken,
}

enum ReadCoordinates {
    Main { receipt_namespace: [u8; 32] },
    Projected(ServingScope),
}

impl ReadCoordinates {
    fn of(coverage: &LabelCoverage, reader: &ScopeFilter, receipt_namespace: [u8; 32]) -> Self {
        match coverage {
            LabelCoverage::All => Self::Main { receipt_namespace },
            LabelCoverage::Only(labels) => {
                let ScopeGrant { read, write } = labels.clone();
                let read = admission_step::visible_reads(*reader == ScopeFilter::PublicOnly, read, BTreeSet::new());
                Self::Projected(ServingScope { labels: ScopeGrant { read, write }, receipt_namespace, hold: None })
            }
        }
    }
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
    pub cell: CellName,
    pub pool: PoolName,
    pub access: AttachmentAccess,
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
        let node = &self.node;
        let principal = &caller.principal;
        let authority = authorize_principal(principal, database, right, node.now())?;
        let coverage = principal.labels_on(database.name());
        let receipt_namespace = principal.receipt_namespace().into_bytes();
        let coordinates = ReadCoordinates::of(coverage, authority.reader_scope(), receipt_namespace);
        let admitted = Admitted { ports: Ports { database, node, principal, cancellation }, authority, coordinates };
        admitted.check_still_attached()?;
        Ok(admitted)
    }

    pub fn admit_exact_replica<'a>(
        &'a self, principal: &'a Principal, target: &'a ExactReplicaTarget, cancellation: &CancellationToken,
    ) -> Result<ReplicaAdmission<'a>> {
        if cancellation.is_cancelled() {
            return Err(Anomaly::from_code(crate::errors::CONNECTION_CANCELLED, "The replica read was cancelled"));
        }
        if !target.access.admits(principal.tenant_member()) {
            return Err(catalog_not_admitted());
        }
        let authority = if let Some(capability) = principal.capability() {
            if capability.cell() != &target.cell {
                return Err(catalog_not_admitted());
            }
            capability.authorize_database(
                target.pool.as_str(), target.id, &target.birth_key, target.access.explicit_ceilings(), RightSet::only(Right::Read),
                WallTime::from_micros(self.node.now().0),
            ).map(DatabaseAdmission::Capability).map_err(|_| catalog_not_admitted())?
        } else {
            principal.authorize_scoped(&target.database, Right::Read).map(DatabaseAdmission::Configured)
                .map_err(|_| catalog_not_admitted())?
        };
        Ok(ReplicaAdmission { principal, database: &target.database, node: &self.node, authority })
    }

    /// Resolves a database name under the caller's authority and current attachment grant.
    pub fn resolve_and_check(
        &self,
        principal: &Principal,
        database_name: &str,
        right: Right,
        cancellation: &CancellationToken,
    ) -> Result<Arc<Database>> {
        admission_step::lookup_gate(self.node.ensure_open(), cancellation.is_cancelled())
            .map_err(|refused| refused.unwrap_or_else(interrupted))?;
        let now = self.node.clock().now();
        authorize_database_request(principal, database_name, right, Timestamp(now.as_micros()))?;
        let database = self.node.catalog().database(database_name).map_err(|_| catalog_not_admitted())?;
        authorize_principal(principal, &database, right, Timestamp(now.as_micros())).map_err(|_| catalog_not_admitted())?;
        check_attachment(principal, &database, &self.node, cancellation).map_err(|_| catalog_not_admitted())?;
        Ok(database)
    }
}

pub fn catalog_not_admitted() -> Anomaly {
    Anomaly::from_code(rtdb_trust::principal::errors::DATABASE_NOT_GRANTED, "The database is not available to this reader")
}

/// Checks the part of a named request's authority that does not depend on an attachment.
pub(crate) fn authorize_database_request(principal: &Principal, name: &str, needed: impl Into<RightSet>, now: Timestamp) -> Result<()> {
    let needed = needed.into();
    let result = if let Some(capability) = principal.capability() {
        // A birth-gated right is decided at the exact birth ([`authorize_principal`]).
        admission_step::request_answer(
            capability.check(WallTime::from_micros(now.0)), needed.is_subset_of(capability.held_rights()),
        )
    } else {
        principal.authorize_scoped(name, needed).map(|_| ()).map_err(Some)
    };
    result.map_err(|refused| {
        let read_only = refused.as_ref().is_some_and(|refused| refused.code == rtdb_trust::principal::errors::READ_ONLY_GRANT);
        admission_step::told_refusal(refused, read_only).unwrap_or_else(catalog_not_admitted)
    })
}

/// Admits every right in `needed` on one attachment as one Permit, under one observation of the caller's authority.
pub(crate) fn authorize_principal(
    principal: &Principal,
    database: &Database,
    needed: impl Into<RightSet>,
    now: Timestamp,
) -> Result<DatabaseAdmission> {
    let needed = needed.into();
    if let Some(capability) = principal.capability() {
        let (pool, birth_key) = database.serving().placed().capability_scope().ok_or_else(catalog_not_admitted)?;
        let ceilings = database.serving().placed().explicit_ceilings();
        capability.authorize_database(pool, database.database_id(), birth_key, ceilings, needed, WallTime::from_micros(now.0))
            .map(DatabaseAdmission::Capability)
    } else {
        principal.authorize_scoped(database.name(), needed).map(DatabaseAdmission::Configured)
    }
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
    pub fn reader_scope(&self) -> &ScopeFilter {
        self.authority.reader_scope()
    }

    pub fn scope(&self) -> Option<&ServingScope> {
        match &self.coordinates {
            ReadCoordinates::Projected(scope) => Some(scope),
            ReadCoordinates::Main { .. } => None,
        }
    }

    pub fn check_still_attached(&self) -> Result<()> {
        self.current_authority()?;
        Ok(())
    }

    /// This admission as it stands now, on an attachment that is still the current one.
    fn current_authority(&self) -> Result<DatabaseAdmission> {
        let ports = &self.ports;
        check_attachment(ports.principal, ports.database, ports.node, ports.cancellation)?;
        self.authority.advanced_by(|permit| self.advanced(permit))
    }

    /// `permit`, advanced to the principal's current capability on this exact attachment.
    fn advanced(&self, permit: &Authorized<DatabaseTarget>) -> Result<Authorized<DatabaseTarget>> {
        let ports = &self.ports;
        let attachment = ports.database.serving().placed();
        let (capability, (pool, birth_key)) = admission_step::attached_scope(ports.principal.capability(), attachment.capability_scope())
            .ok_or_else(catalog_not_admitted)?;
        permit.advance(capability, pool, ports.database.database_id(), birth_key, WallTime::from_micros(ports.node.now().0))
    }

    /// Consumes this admission, still attached and advanced now, into the release of one query or change page.
    pub fn into_answer_release(self) -> Result<AnswerRelease> {
        let ports = &self.ports;
        self.current_authority()?.release_page(ports.principal, ports.database, ports.node)
    }

    /// The read `at` admits for statements: at the database's own cut, routed across shards by their bound scans; label
    /// scoped, at the raw cut its projected selection names. Its statements each open the tables they scan.
    /// `track_labels` is the current valid time of a tracked statement, which the claim of a label-scoped read carries.
    pub async fn query(&self, at: ReadSelector, track_labels: Option<Timestamp>, now: Timestamp) -> Result<AdmittedQuery> {
        let ports = &self.ports;
        self.check_still_attached()?;
        let query = ports.database.serving().query();
        match &self.coordinates {
            ReadCoordinates::Main { .. } => {
                let read = query.admit(at, now, ports.cancellation).await?;
                Ok(AdmittedQuery { cut: read.cut(), read, claim: None, reader_scope: self.reader_scope().clone() })
            }
            ReadCoordinates::Projected(scope) => query.query_scoped(at, track_labels, now, scope, ports.cancellation).await,
        }
    }

    pub async fn changes(&self, change: Changes, memory: &Arc<MemoryBudget>) -> Result<(ChangePage, MaterializedDelivery)> {
        let ports = &self.ports;
        self.check_still_attached()?;
        let database = ports.database;
        let feed = database.serving().feed();
        let cancellation = ports.cancellation;
        let (page, delivery) = match &self.coordinates {
            ReadCoordinates::Main { .. } => {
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
                feed.changes_with_delivery(change, context, self.reader_scope(), cancellation).await?
            }
            ReadCoordinates::Projected(scope) => {
                let current = cancellation.run_until_cancelled(ports.principal.revalidate(ports.node.now())).await;
                admission_step::uncancelled(current).map_err(|refused| refused.unwrap_or_else(interrupted))?;
                self.check_still_attached()?;
                let now = ports.node.now();
                let ScopedChangePage { page, inflight } = feed.changes_scoped(change, scope, cancellation).await?;
                // The page leaves over many frames, so each one is judged against the erases that followed its read.
                let guard = Arc::new(HeldQueryDelivery::new(
                    ports.node.monotonic(), Arc::clone(ports.node.catalog()), database, inflight,
                ));
                let read = StatementRead::without_partitions(
                    database.name(),
                    database.storage(),
                    Arc::clone(memory),
                    now,
                    self.reader_scope().clone(),
                    guard,
                    ports.node.wire_observation(None),
                    cancellation,
                )?;
                read.materialize(async { Ok(page) }).await?
            }
        };
        let snapshot = ports.node.monotonic().now();
        self.check_delivery_after_read(snapshot).await?;
        Ok((page, delivery))
    }

    async fn check_delivery_after_read(&self, snapshot: logkeeper_effects::Tick) -> Result<()> {
        let ports = &self.ports;
        assert!(snapshot <= ports.node.monotonic().now(), "the change-feed snapshot precedes the final authority check");
        ports.principal.revalidate(ports.node.now()).await?;
        self.check_still_attached()
    }

    pub async fn transact(&self, request: NativeWrite) -> std::result::Result<NativeReceipt, WriteEnd> {
        let ports = &self.ports;
        // Nobody has looked the key up yet, so no refusal here speaks for an earlier send.
        let request = self.admitted_write(request).map_err(|error| WriteEnd::before(error, Key::Uncompared))?;
        let visibility = ports.principal.decision_visibility(ports.database.name());
        let receipt = self.transaction_writer().transact(request, visibility, ports.cancellation).await?;
        confirm_transact_reply(receipt, || self.check_still_attached())
    }

    /// `request` with the provenance of the Permit for its rights, while the database is attached.
    fn admitted_write(&self, request: NativeWrite) -> Result<NativeWrite> {
        let ports = &self.ports;
        self.check_still_attached()?;
        let (needed, permit) = self.authorize_write(&request)?;
        // A transaction that only validates commits no event to record a Permit with.
        let provenance = if needed.contains(Right::Write) || needed.contains(Right::Erase) {
            write_provenance(ports.principal, ports.database.name(), permit)?
        } else {
            None
        };
        request.admitted_by(provenance)
    }

    fn authorize_write(&self, request: &NativeWrite) -> Result<(RightSet, DatabaseAdmission)> {
        let ports = &self.ports;
        let needed = RightSet::of_write(WritePath::Native, WriteUse {
            erases: request.uses_erasure(), writes: request.uses_other_writes(), reads: request.reads_rows(),
        });
        if needed.contains(Right::Erase) {
            ports.principal.require_erasure(ports.database.name())?;
        }
        Ok((needed, authorize_principal(ports.principal, ports.database, needed, ports.node.now())?))
    }

    /// The receipt that this database's own log holds under `key` ([`KeyOrigin::Unanswered`]). It decides nothing. A write
    /// that comes `again` needs its rights, and is answered only where the log recorded that very request.
    ///
    /// [`KeyOrigin::Unanswered`]: crate::key_births::KeyOrigin::Unanswered
    pub async fn recorded(
        &self, key: &rtdb_domain::retry_identity::RetryIdentity, anchor: Option<&request::Anchor>, again: Option<&NativeWrite>,
    ) -> Result<rtdb_tx_contract::receipt::Receipt> {
        let ports = &self.ports;
        self.check_still_attached()?;
        if let Some(write) = again {
            self.authorize_write(write)?;
            self.transaction_writer().require_recorded(key, write, ports.cancellation).await?;
        }
        let receipt = self.transaction_writer().receipt(key, anchor, ports.cancellation).await?;
        crate::key_births::own_receipt(receipt, ports.database.database_id())
    }

    /// `TxStatus` for `key`, its receipt read at the shard owning the place `anchor` names (SHARD-v1 §7), at `Home`
    /// where it names none. Any other answer leaves the key open: the first send can still be on its way, or wait at the writer.
    pub async fn tx_status(
        &self,
        key: rtdb_domain::retry_identity::RetryIdentity,
        anchor: Option<request::Anchor>,
    ) -> std::result::Result<NativeReceipt, WriteEnd> {
        let ports = &self.ports;
        self.check_still_attached().map_err(|error| WriteEnd::before(error, Key::Uncompared))?;
        let receipt = self
            .transaction_writer()
            .tx_status(&key, anchor.as_ref(), ports.cancellation)
            .await?;
        self.check_still_attached().map_err(WriteEnd::behind)?;
        Ok(receipt)
    }

    fn transaction_writer(&self) -> TransactionWriter<'_> {
        let writer = self.ports.database.serving().write();
        match &self.coordinates {
            ReadCoordinates::Main { receipt_namespace } => TransactionWriter::Unscoped { writer, namespace: *receipt_namespace },
            ReadCoordinates::Projected(scope) => TransactionWriter::Scoped { writer, scope: scope.clone() },
        }
    }
}

/// The rights that a session's operations need, from what they do with rows. A session always needs Write.
pub(crate) fn session_rights(used: rtdb_sql::RowUse) -> RightSet {
    RightSet::of_write(WritePath::Session, WriteUse { erases: used.erases, writes: used.writes, reads: used.reads })
}

/// The rights that a transaction needs to open, before its statements are known.
pub(crate) fn open_session_rights() -> RightSet {
    RightSet::of_write(WritePath::Session, WriteUse::unknown())
}

/// The provenance a write Permit on `database` records: a capability's chain member at its grant-root position, or
/// a configured grant's id at the position where the cell recorded the node's configured policy. Only a node outside
/// any cell records none.
pub(crate) fn write_provenance(
    principal: &Principal, database: &str, admission: DatabaseAdmission,
) -> Result<Option<rtdb_domain::admission::PermitProvenance>> {
    match admission {
        DatabaseAdmission::Capability(permit) => {
            let actor = principal.capability_actor().ok_or_else(catalog_not_admitted)?;
            Ok(Some(permit.into_write_admission(actor)?.1))
        }
        DatabaseAdmission::Configured(_) => principal.configured_provenance(database),
    }
}

fn confirm_transact_reply(receipt: NativeReceipt, check_attachment: impl FnOnce() -> Result<()>) -> std::result::Result<NativeReceipt, WriteEnd> {
    check_attachment().map_err(WriteEnd::behind)?;
    Ok(receipt)
}

fn interrupted() -> Anomaly {
    Anomaly::from_code(rtdb_database::errors::REQUEST_CANCELLED, "The request was cancelled")
}

#[cfg(test)]
#[test]
fn native_reply_failure_preserves_the_reason_and_leaves_prior_use_unknown() {
    use rtdb_tx_contract::transaction_api::NativeOutcome;
    use rtdb_value::{coord::Cut as Basis, error::{OutcomeEffect, Retry}};

    let detached = Anomaly::gone("The original attachment moved");
    assert_eq!(detached.effect(), OutcomeEffect::NotApplied);
    let key = rtdb_domain::retry_identity::RetryIdentity::perpetual([7; 16]).unwrap();
    let receipt = || NativeReceipt {
        key: key.clone(), basis: Basis::new([2; 16], 9), system_time: Timestamp(10),
        outcome: NativeOutcome::Refused(detached.clone()), replayed: true,
        unreadable_by: None, cancelled_deadlines: Vec::new(), admission: None,
    };
    let refusal = confirm_transact_reply(receipt(), || Err(detached.clone())).err().unwrap().into_anomaly();
    assert_eq!(refusal.kind, detached.kind);
    assert_eq!(refusal.effect(), OutcomeEffect::MayHaveApplied);
    assert_eq!(refusal.retry(), Retry::ResolveFirst);

    let confirmed = confirm_transact_reply(receipt(), || Ok(())).unwrap();
    assert_eq!(confirmed.key, key);
    assert_eq!(confirmed.basis, Basis::new([2; 16], 9));
    assert!(matches!(confirmed.outcome, NativeOutcome::Refused(refused) if refused == detached));
}
