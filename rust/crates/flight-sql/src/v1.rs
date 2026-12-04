use std::{sync::Arc, time::Duration};

use arrow_flight::{self as flight, FlightData, sql::Any};
use bytes::Bytes;
use prost::{Message, Name};
use rtdb_node::serving::{Feed, ROW_VISIBILITY, RowVisibility, ServingDriver, ServingScope, TransactionWriter, Workload, Writer};
use rtdb_node::{Database, DatabaseAccess, SessionIdentity};
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, QueryContext, QueryOptions};
use rtdb_tx::transact::{DECISION_CLOCK_OFFER, FUNDED_APPOINTMENT, PHYSICAL_ERASURE, ROW_CUSTODY, TIMED_TRANSACT, TRANSACT_REQUIRES};
use rtdb_types::{Timestamp, rtdb_v1::{CLEAR_RANK_INPUT, RANKED_ARTEFACT_READINESS, RANKED_IVF}};
use tonic::{Response, Status, metadata::MetadataMap};

use crate::{
    rtdb::v1 as proto,
    service::{Call, Output, Service, result_stream},
};

mod changes;
pub(crate) mod custody;
pub(crate) mod error;
pub(crate) mod exact_read;
mod query;
mod scoped_hold;
pub(crate) mod store;
mod tokens;
pub(crate) mod appointment;
mod transact;
mod workload;

const API: &str = "rtdb.v1";
const RECEIVER_CLOCK: &str = "query.receiver-clock";
const APPLIED_POSITION: &str = "query.applied-position";
const FOLLOWER_PROGRESS: &str = "query.follower-progress";
/// The attested contract Bijection speaks (`rtdb.store.v1`).
pub const STORE_API: &str = "rtdb.store.v1";
/// The store admits scoped store grants: Bijection's placement fence
/// (version 6) and managed provisioning (version 7), each confined to the
/// key prefixes its scope names.
pub const STORE_SCOPED_GRANTS_FEATURE: &str = "store.scoped-grants";
const MAX_PAGE_ROWS: u32 = 4096;
const MAX_CHANGE_GROUPS: u32 = 256;
const MAX_WAIT: Duration = Duration::from_secs(30);
pub(crate) const CAPABILITIES: &str = "rtdb.v1.Capabilities";
pub(crate) const MANAGED_CREATE: &str = "rtdb.admin.v1.CreateDeployment";
pub(crate) const MANAGED_WORKLOAD: &str = "rtdb.v1.ManagedWorkload";
pub(crate) const TRANSACT: &str = "rtdb.v1.Transact";
pub(crate) const TX_STATUS: &str = "rtdb.v1.TxStatus";
pub(crate) const OFFER_DECISION_CLOCK: &str = "rtdb.v1.OfferDecisionClock";
pub(crate) use store::ACTIONS as STORE_ACTIONS;
pub(crate) use store::WRITER_FENCE_HEADER;
pub(crate) use store::access as store_access;
const RETIRED_BRANCH_ACTIONS: [&str; 3] = [
    "rtdb.v1.OriginalFamilyLanding",
    "rtdb.v1.ManagedOriginalFamilyReadback",
    "rtdb.v1.OriginalPrivateReplay",
];
pub(crate) const ACTIONS: [&str; 6] = [
    CAPABILITIES,
    exact_read::OPEN,
    exact_read::CLOSE,
    TRANSACT,
    TX_STATUS,
    MANAGED_WORKLOAD,
];

#[derive(Default)]
pub(crate) struct State {
    plans: query::PlanCache,
    scoped_reads: custody::ScopedReads,
}

pub(crate) enum Ticket {
    Query(Bytes),
    Changes(Bytes),
}

pub(crate) fn ticket(bytes: &Bytes) -> Option<Ticket> {
    let envelope = Any::decode(bytes.clone()).ok()?;
    match envelope.type_url.rsplit_once('/')?.1 {
        "rtdb.v1.QueryRequest" => Some(Ticket::Query(envelope.value)),
        "rtdb.v1.ChangesRequest" => Some(Ticket::Changes(envelope.value)),
        _ => None,
    }
}

/// The v1 actions a store-only listener serves: the ordered-bytes store and
/// deployment administration.
pub(crate) fn store_only_admits(name: &str) -> bool {
    store::ACTIONS.contains(&name) || name.starts_with("rtdb.admin.v1.")
}

/// An `rtdb.store.v1` call (`Read`, `Append`, `Watch`).
pub(crate) fn is_store_action(name: &str) -> bool {
    store::ACTIONS.contains(&name)
}

pub(crate) fn is_store_reader_action(name: &str) -> bool {
    matches!(name, store::READ | store::WATCH | store::CHANGED_KEYS | store::RANK | store::READ_WRITER_HANDOFF)
}

pub(crate) fn is_store_writer_action(name: &str) -> bool {
    matches!(name, store::FENCE_WRITER | store::CLAIM_WRITER | store::HANDOFF_WRITER)
}

pub(crate) fn is_action(name: &str) -> bool {
    ACTIONS.contains(&name) || store::ACTIONS.contains(&name) || name == custody::RELEASE || name == scoped_hold::ACTION || RETIRED_BRANCH_ACTIONS.contains(&name) || name.starts_with("rtdb.admin.v1.")
}

pub(crate) fn requests_funded_offer(name: &str) -> bool {
    matches!(name, OFFER_DECISION_CLOCK | appointment::PREPARE | appointment::ACTIVATE)
}

fn requires_live_funding(request: &proto::TransactRequest) -> bool {
    request.require.iter().any(|feature| matches!(feature.as_str(), DECISION_CLOCK_OFFER | FUNDED_APPOINTMENT))
}

fn requests_funding(request: &proto::TransactRequest) -> bool {
    request.decision_clock_offer.is_some() || request.funded_appointment.is_some() || requires_live_funding(request)
}

fn decode<M: Message + Default + Name>(bytes: Bytes) -> Result<M, Status> {
    M::decode(bytes).map_err(|_| error::incorrect("Invalid protobuf request"))
}

fn funding_owner(call: &Call) -> Option<[u8; 32]> {
    use sha2::{Digest, Sha256};

    let caller = &call.session.caller;
    if !caller.verified_credential { return None; }
    if let Some(scope) = caller.principal.label_scope() {
        return Some(scope.receipt_namespace());
    }
    let mut digest = Sha256::new();
    digest.update(b"rtdb.v1/decision-clock-owner\0");
    digest.update(caller.principal.user_id()?.as_bytes());
    Some(digest.finalize().into())
}

impl Service {
    pub(crate) async fn v1_action(
        &self,
        call: Call,
        action: flight::Action,
    ) -> Result<Response<Output<flight::Result>>, Status> {
        if action.r#type == custody::RELEASE {
            return rtdb_types::boxed(|| self.custody_release_action(call, &action.body)).await;
        }
        // Each arm boxes its own future, so a call allocates its arm's state rather than the
        // largest arm's.
        let outcome = match action.r#type.as_str() {
            CAPABILITIES if appointment::is_managed(&call) => Box::pin(async {
                decode::<proto::CapabilitiesRequest>(action.body)?;
                self.managed_appointment_capabilities(&call).await
            }).await,
            CAPABILITIES if call.session.caller.principal.workload_grant().is_some() => Box::pin(async {
                decode::<proto::CapabilitiesRequest>(action.body)?;
                let database = self.require_workload_root_read(&call).await?;
                let driver = database.serving_driver().ok_or_else(|| error::unsupported("managed-workload.read-root"))?;
                let custody_reader = call.session.caller.principal.workload_grant()
                    .is_some_and(rtdb_auth::VerifiedWorkloadGrant::is_custody_reader);
                let mut features = if custody_reader {
                    vec!["managed-workload.read-custody", "query", rtdb_tx::transact::ROW_CUSTODY]
                } else {
                    vec!["managed-workload.read-root", "query", "query.linearizable", "changes", changes::PROGRESS_ONLY]
                };
                if !custody_reader && database.wire_tokens_supported() {
                    features.extend(["query.track", "query.page", APPLIED_POSITION, changes::APPLIED_POSITIONS]);
                }
                if !custody_reader && driver.features().contains(&rtdb_types::rtdb_v1::QUERY_WRITTEN_BASIS) {
                    features.push(rtdb_types::rtdb_v1::QUERY_WRITTEN_BASIS);
                }
                Ok(proto::CapabilitiesResponse {
                    api: API.into(),
                    features: features.into_iter().map(str::to_owned).collect(),
                    limits: Some(proto::Limits {
                        max_page_rows: MAX_PAGE_ROWS,
                        max_change_groups: if custody_reader { 0 } else { MAX_CHANGE_GROUPS },
                        max_wait_millis: MAX_WAIT.as_millis() as u64,
                        min_key_bytes: 16,
                        max_key_bytes: 64,
                    }),
                    server_time_micros: self.0.node.now().0,
                }.encode_to_vec())
            }).await,
            CAPABILITIES => Box::pin(async {
                decode::<proto::CapabilitiesRequest>(action.body)?;
                let mut features = Vec::new();
                if self.follower_only() {
                    features.extend(["query", "query.track", "query.page", APPLIED_POSITION, FOLLOWER_PROGRESS].map(str::to_owned));
                    features.push(exact_read::FEATURE.into());
                    features.extend([CLEAR_RANK_INPUT, RANKED_ARTEFACT_READINESS].map(str::to_owned));
                } else if call.session.exact_read_only() {
                    features.push("query".into());
                    let supports_page = if call.session.exact_replica().is_some() {
                        let replica = self.exact_replica(&call)?;
                        replica.driver.token_authority().is_some()
                    } else {
                        self.0.node.catalog().database(&call.database).ok().is_some_and(|database| database.wire_tokens_supported())
                    };
                    if supports_page {
                        features.push("query.page".into());
                    }
                } else if !call.session.fresh_replica {
                    features.extend(
                        [
                            "query",
                            "changes",
                            changes::PROGRESS_ONLY,
                            changes::SHARED_IMAGES,
                            "sql.history",
                            "sql.search",
                            "sql.search-table",
                            "sql.nearest-table",
                            "sql.cosine-distance",
                        ]
                        .map(str::to_owned),
                    );
                    if let Ok(database) = self.0.node.catalog().database(&call.database) {
                        if let Some(driver) = database.serving_driver() {
                            features = driver
                                .features()
                                .iter()
                                .map(|feature| (*feature).to_owned())
                                .collect();
                            if driver.row_visibility().is_some() && !features.iter().any(|feature| feature == ROW_VISIBILITY) {
                                features.push(ROW_VISIBILITY.into());
                            }
                            if driver.features().contains(&ROW_CUSTODY) {
                                if database.read_only() || match driver.custody() {
                                    Some(custody) => custody.current_custody(&call.cancellation).await.is_err(),
                                    None => true,
                                } {
                                    features.retain(|feature| feature != ROW_CUSTODY);
                                }
                            }
                        } else if database.wire_linearizable_reads() {
                            features.push("query.linearizable".into());
                        }
                        if features.iter().any(|feature| feature == "query") {
                            features.extend(["sql.search-analyzer-stats", "sql.cosine-distance-f32", "sql.ranked-window", "sql.spatial-predicates"]
                                .map(str::to_owned));
                        }
                        if features.iter().any(|feature| feature == "query") && database.wire_tokens_supported() {
                            for feature in ["query.track", "query.page"] {
                                if !features.iter().any(|existing| existing == feature) {
                                    features.push(feature.into());
                                }
                            }
                            if database.serving_driver().is_some() {
                                if database.serving_driver().is_some_and(|driver| driver.ranked_ivf().is_some()) {
                                    features.push(RANKED_IVF.into());
                                }
                                if call.session.caller.verified_credential {
                                    features.push(APPLIED_POSITION.into());
                                    if features.iter().any(|feature| feature == "changes") {
                                        features.push(changes::APPLIED_POSITIONS.into());
                                    }
                                }
                            }
                        } else {
                            features.retain(|feature| !matches!(feature.as_str(), "query.track" | "query.page" | CLEAR_RANK_INPUT | RANKED_ARTEFACT_READINESS));
                        }
                    }
                }
                let scoped = call.session.caller.principal.label_scope().is_some();
                if scoped {
                    let admitted = self.0.node.catalog().database(&call.database).is_ok_and(|database| {
                        database.serving_driver().is_some_and(|driver| self.serving_scope(&call, driver).is_ok())
                    });
                    features.retain(|feature| admitted && matches!(feature.as_str(), ROW_VISIBILITY | "query" |
                        "query.track" | "query.page" | "query.linearizable" | "changes" | "transact" |
                        TIMED_TRANSACT | TRANSACT_REQUIRES | PHYSICAL_ERASURE | rtdb_types::rtdb_v1::QUERY_WRITTEN_BASIS | "tx-status" | "sql.history"));
                    if admitted && features.iter().any(|feature| feature == "transact") {
                        features.push(scoped_hold::FEATURE.into());
                    }
                    if admitted && self.authorize_scoped_custody(&call).is_ok() {
                        features.push(custody::SCOPED_CUSTODY.into());
                    }
                }
                Ok(proto::CapabilitiesResponse {
                    api: API.into(),
                    features,
                    limits: Some(proto::Limits {
                        max_page_rows: MAX_PAGE_ROWS,
                        max_change_groups: if self.follower_only() { 0 } else { MAX_CHANGE_GROUPS },
                        max_wait_millis: MAX_WAIT.as_millis() as u64,
                        min_key_bytes: 16,
                        max_key_bytes: 64,
                    }),
                    server_time_micros: if scoped { 0 } else { self.0.node.now().0 },
                }
                .encode_to_vec())
            }).await,
            exact_read::OPEN => match decode(action.body) {
                Ok(request) => rtdb_types::boxed(|| self.open_exact_read(&call, request)).await.map(|reply| reply.encode_to_vec()),
                Err(status) => Err(status),
            },
            exact_read::CLOSE => decode::<proto::CloseExactReadRequest>(action.body)
                .and_then(|request| self.close_exact_read(&call, &request.scope)),
            scoped_hold::ACTION => rtdb_types::boxed(|| self.scoped_hold_action(&call, &action.body)).await,
            name if RETIRED_BRANCH_ACTIONS.contains(&name) => Err(error::anomaly(rtdb_node::serving::branches_retired())),
            name if store::ACTIONS.contains(&name) => rtdb_types::boxed(|| self.store_action(&call, name, action.body)).await,
            TRANSACT => rtdb_types::boxed(|| self.v1_transact(&call, action.body)).await,
            MANAGED_WORKLOAD => rtdb_types::boxed(|| self.managed_workload_action(&call, action.body)).await,
            TX_STATUS => match decode(action.body) {
                Ok(request) => rtdb_types::boxed(|| self.v1_tx_status(&call, request)).await,
                Err(status) => Err(status),
            },
            #[cfg(feature = "multi")]
            name if crate::admin::ACTIONS.contains(&name) => rtdb_types::boxed(|| self.admin_action(&call, name, action.body)).await,
            _ => Err(error::unsupported("admin")),
        };
        let result = outcome.map_err(|status| call.error(status))?;
        let charge = call
            .reserve(result.len())
            .map_err(|status| call.error(error::map_status(status)))?;
        let body = call.retain_store_read_body(crate::wire::retain(result, charge));
        #[cfg(feature = "multi")]
        {
            let mut call = call;
            if let Some(guard) = call.take_store_reply()? {
                return self.store_reply_stream(call, guard, body);
            }
            return result_stream(call, vec![Ok(flight::Result { body })]).map_err(error::map_status);
        }
        #[cfg(not(feature = "multi"))]
        result_stream(
            call,
            vec![Ok(flight::Result { body })],
        )
        .map_err(error::map_status)
    }

    async fn v1_transact(&self, call: &Call, source: Bytes) -> Result<Vec<u8>, Status> {
        let request: proto::TransactRequest = decode(source)?;
        if self.0.config.store_only {
            return Err(if requests_funding(&request) {
                error::funding_kernel_unavailable()
            } else {
                Status::unimplemented(format!("This listener serves rtdb.store.v1, not {TRANSACT}"))
            });
        }
        check_key(&request.key)?;
        if request.funded_appointment.is_some() {
            if request.decision_clock_offer.is_some() {
                return Err(error::incorrect("Transact may consume one funding instrument"));
            }
            return Err(error::funding_kernel_unavailable());
        }
        if let Some(booking) = &request.decision_clock_offer {
            if appointment::is_managed(call) { return Err(appointment::denied()); }
            <[u8; 16]>::try_from(booking.as_slice()).map_err(|_| error::incorrect("Invalid DecisionClock booking"))?;
            return Err(error::funding_kernel_unavailable());
        }
        if requires_live_funding(&request) { return Err(error::funding_kernel_unavailable()); }
        if appointment::is_managed(call) { return Err(appointment::denied()); }
        let access = if request.ops.is_empty() && request.otherwise.is_empty() {
            DatabaseAccess::Read
        } else {
            DatabaseAccess::Write
        };
        let database = self.wire_attachment(call, access).await?;
        let driver = database.serving_driver().ok_or_else(|| {
            error::unsupported(request.require.first().map_or("transact", String::as_str))
        })?;
        let mut transaction = transact::request(request, call.memory())?;
        transaction.request_memory = Some(call.request_reservation());
        if transaction.uses_reviewed_custody() {
            return Err(error::anomaly(rtdb_node::serving::branches_retired()));
        }
        let target = transaction_writer(driver, self.serving_scope(call, driver)?, "transact")?;
        let receipt = target.transact(transaction, &call.cancellation).await.map_err(error::anomaly)?;
        self.check_attachment(call, &database)?;
        Ok(transact::receipt(receipt).encode_to_vec())
    }

    fn funded_wire_receipt(&self, call: &Call, receipt: rtdb_tx::transact::Receipt) -> proto::Receipt {
        let evidence = receipt.decision_clock.filter(|offer| {
            !offer.is_appointment() && funding_owner(call).is_some_and(|owner| offer.belongs_to(owner))
        });
        let mut receipt = transact::receipt(receipt);
        receipt.decision_clock = evidence.map(|offer| transact::decision_clock(
            offer, call.session.caller.principal.label_scope().is_some(),
        ));
        receipt
    }

    async fn v1_tx_status(
        &self,
        call: &Call,
        request: proto::TxStatusRequest,
    ) -> Result<Vec<u8>, Status> {
        check_key(&request.key)?;
        if appointment::is_managed(call) {
            return self.managed_appointment_status(call, &request.key).await;
        }
        if call.session.caller.principal.workload_grant().is_some() {
            return self.managed_workload_status(call, request.key).await;
        }
        let database = self.wire_attachment(call, DatabaseAccess::Write).await?;
        let driver = database
            .serving_driver()
            .ok_or_else(|| error::unsupported("tx-status"))?;
        let target = transaction_writer(driver, self.serving_scope(call, driver)?, "tx-status")?;
        let receipt = target.tx_status(&request.key, &call.cancellation).await.map_err(error::anomaly)?;
        self.check_attachment(call, &database)?;
        if receipt.decision_clock.is_some_and(rtdb_tx::transact::FundedReceipt::is_appointment) {
            return Ok(appointment::terminal(call, receipt)?.encode_to_vec());
        }
        Ok(self.funded_wire_receipt(call, receipt).encode_to_vec())
    }

    pub(crate) async fn v1_get(
        &self,
        call: Call,
        ticket: Ticket,
        metadata: &MetadataMap,
    ) -> Result<Response<Output<FlightData>>, Status> {
        match ticket {
            Ticket::Query(body) => match decode(body) {
                Ok(request) => self.v1_query(call, request).await,
                Err(status) => Err(call.error(status)),
            },
            Ticket::Changes(body) => match decode(body) {
                Ok(request) => self.v1_changes(call, request, metadata).await,
                Err(status) => Err(call.error(status)),
            },
        }
    }

    async fn wire_database(
        &self,
        call: &Call,
        branch: &str,
        layer: proto::Layer,
    ) -> Result<Arc<Database>, Status> {
        require_main_source(branch, layer)?;
        #[cfg(feature = "multi")]
        if let Some(follower) = self.follower() {
            return follower.current(&self.0.node).map_err(error::follower);
        }
        if call.session.caller.principal.workload_grant().is_some() {
            return self.require_workload_root_read(call).await;
        }
        let database = self.wire_attachment(call, DatabaseAccess::Read).await?;
        Ok(database)
    }

    async fn wire_attachment(
        &self,
        call: &Call,
        access: DatabaseAccess,
    ) -> Result<Arc<Database>, Status> {
        if self.follower_only() || call.session.fresh_replica {
            return Err(error::unsupported("rtdb.v1.route"));
        }
        let scoped = call.session.caller.principal.label_scope().is_some();
        if !scoped {
            call.session.caller.principal.authorize_database(&call.database, access).map_err(error::anomaly)?;
        }
        self.admit_database(&call.database)
            .await
            .map_err(error::map_status)?;
        let database = if call.session.placed_database().is_some() {
            call.session
                .resolve_database(Some(&call.database), &self.0.node)
                .map_err(error::map_status)?
                .1
                .expect("placed session resolves its attachment")
        } else {
            self.0.node.catalog().database(&call.database).map_err(error::anomaly)?
        };
        if scoped {
            let driver = database.serving_driver().ok_or_else(|| error::unsupported(ROW_VISIBILITY))?;
            self.serving_scope(call, driver)?;
        }
        Ok(database)
    }

    fn serving_scope(&self, call: &Call, driver: &dyn ServingDriver) -> Result<Option<ServingScope>, Status> {
        let Some(scope) = call.session.caller.principal.label_scope() else { return Ok(None); };
        scope.admit(&call.database, driver.database_id()).map_err(error::anomaly)?;
        scope.revalidate(self.0.node.now()).map_err(error::anomaly)?;
        row_visibility(driver)?;
        Ok(Some(ServingScope { labels: scope.labels().clone(), receipt_namespace: scope.receipt_namespace(), custody_evidence: false, hold: None }))
    }

    fn scoped_wire_context(&self, call: &Call, snapshot: DatabaseSnapshot, clock: Timestamp) -> Result<Arc<QueryContext>, Status> {
        let name = call.database.clone();
        let catalog = CatalogSnapshot::new(name.clone(), std::collections::BTreeMap::from([(name, snapshot)]), false)
            .map_err(error::anomaly)?;
        QueryContext::new(catalog, Arc::clone(call.memory()), clock, "UTC", QueryOptions::default(), &call.cancellation)
            .map_err(error::anomaly)
    }

    async fn wire_context(
        &self,
        call: &Call,
        database: &Arc<Database>,
        linearizable: bool,
    ) -> Result<Arc<QueryContext>, Status> {
        if call.session.caller.principal.label_scope().is_some() { return Err(error::unsupported(ROW_VISIBILITY)); }
        if linearizable && !database.wire_linearizable_reads() {
            return Err(error::unsupported("query.linearizable"));
        }
        let context = call
            .cancellation
            .run_until_cancelled(self.0.node.wire_query_context(
                &call.database,
                call.session.caller.principal.as_ref(),
                linearizable,
                &call.cancellation,
            ))
            .await
            .ok_or_else(crate::error::cancelled)
            .map_err(error::map_status)?
            .map_err(error::anomaly)?;
        self.check_attachment(call, database)?;
        Ok(context)
    }

    pub(crate) fn check_attachment(&self, call: &Call, database: &Arc<Database>) -> Result<(), Status> {
        if let Some(scope) = call.session.caller.principal.label_scope() {
            scope.revalidate(self.0.node.now()).map_err(error::anomaly)?;
        }
        if call.cancellation.is_cancelled() {
            return Err(error::map_status(crate::error::cancelled()));
        }
        if self
            .0
            .node
            .catalog()
            .database(&call.database)
            .is_ok_and(|current| Arc::ptr_eq(&current, database))
        {
            return Ok(());
        }
        Err(error::unavailable(
            "Database attachment changed during the request",
        ))
    }
}

fn check_key(key: &[u8]) -> Result<(), Status> {
    if (16..=64).contains(&key.len()) {
        Ok(())
    } else {
        Err(error::incorrect("Key must contain 16 to 64 bytes"))
    }
}

fn head(context: &QueryContext, database: &str) -> Result<Timestamp, Status> {
    let database = context.catalog.database(database).map_err(error::anomaly)?;
    Ok(database.partitions()[0]
        .tx_basis()
        .map_or(Timestamp::MIN, |basis| basis.system_time))
}

fn trailer(message: impl Message) -> FlightData {
    FlightData {
        app_metadata: message.encode_to_vec().into(),
        ..Default::default()
    }
}

#[cfg(test)]
mod store_only_tests {
    use super::*;

    #[test]
    fn release_checked_readers_admit_only_the_store_read_actions() {
        let actions = store::ACTIONS.iter().copied()
            .filter(|name| is_store_reader_action(name))
            .collect::<Vec<_>>();
        assert_eq!(actions, [store::READ, store::WATCH, store::CHANGED_KEYS, store::RANK]);
    }

    #[test]
    fn a_store_only_listener_admits_the_store_and_administration_alone() {
        for action in [store::READ, store::APPEND, store::WATCH, store::STORAGE_SIZES, MANAGED_CREATE, "rtdb.admin.v1.DeleteDeployment"] {
            assert!(store_only_admits(action), "{action}");
        }
        for action in [CAPABILITIES, TX_STATUS, MANAGED_WORKLOAD, "rtdb.v1.Transact", custody::RELEASE] {
            assert!(!store_only_admits(action), "{action}");
        }
    }
}

/// The wire still carries a source branch and layer; the database's own history is the only one left.
pub(crate) fn require_main_source(branch: &str, layer: proto::Layer) -> Result<(), Status> {
    if (branch.is_empty() || branch == "main") && layer == proto::Layer::Merged {
        Ok(())
    } else {
        Err(error::anomaly(rtdb_node::serving::branches_retired()))
    }
}

/// The row-visibility capability a scoped call reads and writes through.
pub(crate) fn row_visibility(driver: &dyn ServingDriver) -> Result<&dyn RowVisibility, Status> {
    driver.row_visibility().ok_or_else(|| error::unsupported(ROW_VISIBILITY))
}

/// The capability transactions and their receipts go through; `verb` names the refused request.
pub(crate) fn writer<'a>(driver: &'a dyn ServingDriver, verb: &str) -> Result<&'a dyn Writer, Status> {
    driver.writer().ok_or_else(|| error::unsupported(verb))
}

fn transaction_writer<'a>(
    driver: &'a dyn ServingDriver, scope: Option<ServingScope>, verb: &str,
) -> Result<TransactionWriter<'a>, Status> {
    match scope {
        Some(scope) => Ok(TransactionWriter::Scoped { visibility: row_visibility(driver)?, scope }),
        None => Ok(TransactionWriter::Unscoped(writer(driver, verb)?)),
    }
}

pub(crate) fn feed(driver: &dyn ServingDriver) -> Result<&dyn Feed, Status> {
    driver.feed().ok_or_else(|| error::unsupported("changes"))
}

/// The workload capability a managed workload's read root is served through.
pub(crate) fn workload_root(driver: &dyn ServingDriver) -> Result<&dyn Workload, Status> {
    driver.workload().ok_or_else(|| error::anomaly(rtdb_tx::transact::workload::denied()))
}
