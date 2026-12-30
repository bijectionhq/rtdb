use rtdb_adapter_feeds::feeds::{ChangePage, Changes};
use std::{sync::Arc};

use rtdb_history::attachment::read_selector::ReadSelector;
use bijection_effects::WallTime;
use rtdb_tx_contract::transaction_api::{NativeReceipt, request};
use rtdb_value::{error::{Anomaly, Result, WriteEnd}, timestamp::Timestamp};
use tokio_util::sync::CancellationToken;

use rtdb_trust::principal::Principal;
use rtdb_trust::{
    authorization::{Authorized, DatabaseTarget},
    rights::{Right, RightSet},
};
use rtdb_history::attachment::access::AttachmentAccess;
use rtdb_domain::scope::{ScopeFilter};
use rtdb_domain::{names::{CellName, PoolName}};
use crate::{
    AdmittedQuery, NativeWrite, TransactionWriter,
    caller::Caller,
    node_runtime::{Database, Node},
    delivery::MaterializedDelivery,
};

pub struct Admitted<'a> {
    ports: Ports<'a>,
    authority: DatabaseAdmission,
    receipt_namespace: [u8; 32],
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admission_step;
mod authority;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod release_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod session_access;
pub(crate) use session_access::open_session_rights;
pub(crate) use authority::DatabaseAdmission;

impl DatabaseAdmission {
    /// Check that the attachment and the caller's authority are still current.
    pub(crate) fn release_page(self, principal: &Principal, database: &Arc<Database>, node: &Node) -> Result<()> {
        node.catalog().with_current_attachment(database, || self.check_access(principal, database.name(), node))
    }

    /// Check the exact capability or the configured account's current grant.
    fn check_access(self, principal: &Principal, database: &str, node: &Node) -> Result<()> {
        self.check_with(
            |permit| admission_step::check_page_permit(
                permit, principal.role_session(), catalog_not_admitted,
                |permit, capability| permit.check_page(capability, node.monotonic().now(), WallTime::from_micros(node.now().0)),
            ),
            || admission_step::grant_check(principal.configured_read(database)),
        )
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
    pub fn check_page(self) -> Result<()> {
        self.authority.check_access(self.principal, self.database, self.node)
    }
}

struct Ports<'a> {
    database: &'a Arc<Database>,
    node: &'a Node,
    principal: &'a Principal,
    cancellation: &'a CancellationToken,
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
        let receipt_namespace = principal.receipt_owner().into_bytes();
        let admitted = Admitted { ports: Ports { database, node, principal, cancellation }, authority, receipt_namespace };
        release_step::attached_admission(admitted, Admitted::check_still_attached)
    }

    pub fn admit_exact_replica<'a>(
        &'a self, principal: &'a Principal, target: &'a ExactReplicaTarget, cancellation: &CancellationToken,
    ) -> Result<ReplicaAdmission<'a>> {
        admission_step::replica_start(cancellation.is_cancelled())
            .map_err(|()| Anomaly::from_code(crate::errors::CONNECTION_CANCELLED, "The replica read was cancelled"))?;
        admission_step::replica_tenant(target.access.admits(principal.tenant_member()))
            .map_err(|()| catalog_not_admitted())?;
        let scoped = principal.role_session().map(|capability| (capability, capability.cell() == &target.cell));
        let grant = if let Some(capability) = admission_step::replica_access(scoped, catalog_not_admitted)? {
            capability.authorize_database(
                target.pool.as_str(), target.id, &target.birth_key, target.access.explicit_ceilings(), RightSet::only(Right::Read),
                WallTime::from_micros(self.node.now().0),
            ).map(DatabaseAdmission::Capability)
        } else {
            principal.authorize_scoped(&target.database, Right::Read).map(DatabaseAdmission::Configured)
        };
        let authority = release_step::replica_grant(grant, catalog_not_admitted)?;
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
        admission_step::lookup_access(self.node.ensure_open(), cancellation.is_cancelled(), interrupted)?;
        let now = self.node.clock().now();
        authorize_database_request(principal, database_name, right, Timestamp(now.as_micros()))?;
        let database = admission_step::catalog_result(self.node.catalog().database(database_name), catalog_not_admitted)?;
        let grant = authorize_principal(principal, &database, right, Timestamp(now.as_micros()));
        let checked = release_step::granted_attachment(database, grant, |database| {
            check_attachment(principal, database, &self.node, cancellation)
        });
        admission_step::catalog_result(checked, catalog_not_admitted)
    }
}

pub fn catalog_not_admitted() -> Anomaly {
    Anomaly::from_code(rtdb_trust::principal::errors::DATABASE_NOT_GRANTED, "The database is not available to this reader")
}

/// Checks the part of a named request's authority that does not depend on an attachment.
pub(crate) fn authorize_database_request(principal: &Principal, name: &str, needed: impl Into<RightSet>, now: Timestamp) -> Result<()> {
    let needed = needed.into();
    // A birth-gated right is decided at the exact birth ([`authorize_principal`]).
    let result = admission_step::request_source(
        principal.role_session(),
        |capability| admission_step::request_answer(
            capability.check(WallTime::from_micros(now.0)), needed.is_subset_of(capability.held_rights()),
        ),
        || admission_step::configured_answer(principal.authorize_scoped(name, needed)),
    );
    let read_only = admission_step::read_only_refusal(&result, |reason| {
        reason.code == rtdb_trust::principal::errors::READ_ONLY_GRANT
    });
    admission_step::request_result(result, read_only, catalog_not_admitted)
}

/// Admits every right in `needed` on one attachment as one Permit, under one observation of the caller's authority.
pub(crate) fn authorize_principal(
    principal: &Principal,
    database: &Database,
    needed: impl Into<RightSet>,
    now: Timestamp,
) -> Result<DatabaseAdmission> {
    let needed = needed.into();
    let binding = principal.role_session().map(|permit| (permit, database.serving().placed().capability_scope()));
    if let Some((capability, (pool, birth_key))) = admission_step::authority_binding(binding, catalog_not_admitted)? {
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
            admission_step::attachment_check(principal.role_session().map(|capability| {
                capability.check(WallTime::from_micros(node.now().0))
            }))
        },
        cancellation,
        || node.catalog().with_current_attachment(database, || Ok(())),
    )
}

impl Admitted<'_> {
    pub fn reader_scope(&self) -> &ScopeFilter {
        self.authority.reader_scope()
    }

    pub fn check_still_attached(&self) -> Result<()> {
        admission_step::grant_check(self.current_authority())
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
        let (capability, (pool, birth_key)) = admission_step::advance_scope(
            ports.principal.role_session(), attachment.capability_scope(), catalog_not_admitted,
        )?;
        permit.advance(capability, pool, ports.database.database_id(), birth_key, WallTime::from_micros(ports.node.now().0))
    }

    /// Consumes this admission, still attached and advanced now, into the release of one query or change page.
    pub fn check_page(self) -> Result<()> {
        let ports = &self.ports;
        self.current_authority()?.release_page(ports.principal, ports.database, ports.node)
    }

    pub async fn query(&self, at: ReadSelector, now: Timestamp) -> Result<AdmittedQuery> {
        let ports = &self.ports;
        self.check_still_attached()?;
        let read = ports.database.serving().query().admit(at, now, ports.cancellation).await?;
        Ok(AdmittedQuery { cut: read.cut(), read, reader_scope: *self.reader_scope() })
    }

    pub async fn changes(&self, change: Changes) -> Result<(ChangePage, MaterializedDelivery)> {
        let ports = &self.ports;
        self.check_still_attached()?;
        let cancellation = ports.cancellation;
        let context = admission_step::context_result(cancellation.run_until_cancelled(ports.node.wire_query_context(
            ports.database.name(), ports.principal, false, cancellation,
        )).await, interrupted)?;
        self.check_still_attached()?;
        let answer = ports.database.serving().feed()
            .changes_with_delivery(change, context, self.reader_scope(), cancellation).await?;
        let delivery = self.check_delivery_after_read(ports.node.monotonic().now()).await;
        admission_step::release_delivery(answer, delivery)
    }

    async fn check_delivery_after_read(&self, snapshot: bijection_effects::Tick) -> Result<()> {
        let ports = &self.ports;
        assert!(snapshot <= ports.node.monotonic().now(), "the change-feed snapshot precedes the final authority check");
        ports.principal.revalidate(ports.node.now()).await?;
        self.check_still_attached()
    }

    pub async fn transact(&self, request: NativeWrite) -> std::result::Result<NativeReceipt, WriteEnd> {
        let ports = &self.ports;
        // Nobody has looked the key up yet, so no refusal here speaks for an earlier send.
        let request = session_access::before_lookup(self.admitted_write(request))
            .map_err(|(error, key)| WriteEnd::before(error, key))?;
        let visibility = ports.principal.decision_visibility(ports.database.name());
        let receipt = self.transaction_writer().transact(request, visibility, ports.cancellation).await?;
        confirm_transact_reply(receipt, || self.check_still_attached())
    }

    fn admitted_write(&self, request: NativeWrite) -> Result<NativeWrite> {
        self.check_still_attached()?;
        let authorization = self.authorize_write(&request);
        admission_step::authorized_request(request, authorization)
    }

    fn authorize_write(&self, request: &NativeWrite) -> Result<(RightSet, DatabaseAdmission)> {
        let ports = &self.ports;
        let needed = session_access::native_rights(request.uses_erasure(), request.uses_other_writes(), request.reads_rows());
        if let Some(database) = admission_step::erasure_target(needed.contains(Right::Erase), ports.database) {
            ports.principal.require_erasure(database.name())?;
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
        let replay = admission_step::attached_replay(self.check_still_attached(), again, |write| {
            admission_step::grant_check(self.authorize_write(write))
        })?;
        if let Some(write) = replay {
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
        session_access::before_lookup(self.check_still_attached())
            .map_err(|(error, key)| WriteEnd::before(error, key))?;
        let receipt = self
            .transaction_writer()
            .tx_status(&key, anchor.as_ref(), ports.cancellation)
            .await?;
        confirm_transact_reply(receipt, || self.check_still_attached())
    }

    fn transaction_writer(&self) -> TransactionWriter<'_> {
        let writer = self.ports.database.serving().write();
        TransactionWriter { writer, namespace: self.receipt_namespace }
    }
}

/// The rights that a session's operations need, from what they do with rows. A session always needs Write.
pub(crate) fn session_rights(used: rtdb_sql::RowUse) -> RightSet {
    session_access::row_rights(used.erases, used.writes, used.reads)
}

fn confirm_transact_reply(receipt: NativeReceipt, check_attachment: impl FnOnce() -> Result<()>) -> std::result::Result<NativeReceipt, WriteEnd> {
    admission_step::release_receipt(receipt, check_attachment()).map_err(WriteEnd::behind)
}

fn interrupted() -> Anomaly {
    Anomaly::from_code(rtdb_database::errors::REQUEST_CANCELLED, "The request was cancelled")
}

#[cfg(test)]
#[test]
fn resolution_requires_a_grant_before_checking_the_same_attachment() {
    let refused = release_step::granted_attachment(7, Err::<(), _>("denied"), |_| panic!("checked without a grant"));
    assert_eq!(refused, Err("denied"));
    let detached = release_step::granted_attachment(7, Ok(()), |_| Err("detached"));
    assert_eq!(detached, Err("detached"));
    let granted = release_step::granted_attachment(7, Ok(()), |database| {
        assert_eq!(*database, 7);
        Ok::<(), &str>(())
    });
    assert_eq!(granted, Ok(7));
}

#[cfg(test)]
#[test]
fn a_detached_receipt_lookup_stops_before_replay_authorization() {
    for again in [None, Some(7)] {
        let result = admission_step::attached_replay(Err("detached"), again, |_| panic!("authorized after detachment"));
        assert_eq!(result, Err("detached"));
    }
    let lookup = admission_step::attached_replay(Ok::<_, &str>(()), None::<u8>, |_| panic!("authorized a lookup"));
    assert_eq!(lookup, Ok(None));
    assert_eq!(admission_step::attached_replay(Ok(()), Some(7), |_| Err("denied")), Err("denied"));
    let replay = admission_step::attached_replay(Ok(()), Some(7), |write| {
        assert_eq!(write, 7);
        Ok::<_, &str>(())
    });
    assert_eq!(replay, Ok(Some(7)));
}

#[cfg(test)]
#[test]
fn attachment_release_checks_the_returned_grant_and_preserves_a_refusal() {
    let mut checked = None;
    let released = release_step::attached_admission(String::from("grant"), |grant| {
        checked = Some(grant.clone());
        Ok::<(), ()>(())
    });
    assert_eq!(released.unwrap(), checked.unwrap());
    assert_eq!(release_step::attached_admission(7, |_| Err("detached")), Err("detached"));
}

#[cfg(test)]
#[test]
fn replica_release_conceals_only_refusals() {
    let grant = release_step::replica_grant(Ok::<_, &str>(7), || panic!("successful grant was concealed"));
    assert_eq!(grant, Ok(7));
    for reason in ["wrong birth", "missing right"] {
        assert_eq!(release_step::replica_grant::<u8, _, _>(Err(reason), || "denied"), Err("denied"));
    }
}

#[cfg(test)]
#[test]
fn native_reply_failure_preserves_the_reason_and_leaves_prior_use_unknown() {
    use rtdb_tx_contract::transaction_api::NativeOutcome;
    use rtdb_storage_encoding::coord::Cut as Basis;
    use rtdb_value::error::{OutcomeEffect, Retry};

    let detached = Anomaly::gone("The original attachment moved");
    assert_eq!(detached.effect(), OutcomeEffect::NotApplied);
    let key = rtdb_domain::retry_identity::RetryIdentity::perpetual([7; 16]).unwrap();
    let receipt = || NativeReceipt {
        key: key.clone(), basis: Basis::new([2; 16], 9), system_time: Timestamp(10),
        outcome: NativeOutcome::Refused(detached.clone()), replayed: true,
        unreadable_by: None,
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
