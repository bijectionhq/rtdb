//! Translates hosted lifecycle proto requests into [`LifecycleRequest`] / [`LifecycleRead`]
//! for [`LifecycleDesk`] and renders [`LifecycleOutcome`] / [`LifecycleReadAnswer`] into proto
//! replies (Pass C §3.5, I09-48).

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use rtdb_cell::lifecycle::desk::{
    CallerScope, DropScope, LifecycleDesk, LifecycleRead, LifecycleReadAnswer, LifecycleReadRequest,
    LifecycleRequest, TerminalReplay,
};
use rtdb_cell::lifecycle::source_declaration::SourceDeclaration;
use rtdb_cell::name::DatabaseName;
use rtdb_cell::records::{
    Cell, ControlFamily, DatabaseClass, Db, DiscardedBirth, DropOrigin, DropRecord, ForkDiscard,
    ForkDiscardFence, ForkDiscardTarget, LifecycleOutcome, NameRecord, Pool, ReceiptKey, ScopeRef,
    ServingScope, TerminalSealEvidenceRecord,
};
use rtdb_cell::standing::{ExpectedHead, Service, Standing, SuspensionCut, SuspensionId};
use rtdb_effects::WallClock;
use rtdb_log::sealed_frame::SealedBirth;
use rtdb_log::terminal_register::TerminalSource;
use rtdb_wire::admin::v1 as admin;
use rtdb_value::coord::TerminalCut;
use rtdb_value::error::{Anomaly, Result};
use sha2::{Digest, Sha256};

use super::{Done, Request, custody_seal, fork_evidence, refusal, unavailable};
use crate::protocol::proto::refusal::{GoneCause, Reason, Unsupported};
use crate::protocol::proto::{self, Empty};
use crate::protocol::{Outcome as Reply, SuspensionRead, gone};

/// Default reservation expiry window for a prepared two-phase fork.
const FORK_RESERVATION_MILLIS: i64 = 5 * 60 * 1_000;

/// Epoch-ms upper bound below which a retry key's leading 8 big-endian bytes are treated as its
/// client-stamped `issued_at_millis` (Pass C §3.2).
const MAX_STAMPED_MILLIS: i64 = 10_000_000_000_000_000;

pub(super) struct LifecycleApi {
    desk: Arc<LifecycleDesk>,
    pool: Pool,
    wall: Arc<dyn WallClock>,
    placement: Arc<dyn rtdb_cell::control::CreatePlacement>,
}

impl LifecycleApi {
    pub(super) fn new(
        desk: Arc<LifecycleDesk>, pool: Pool, wall: Arc<dyn WallClock>, placement: Arc<dyn rtdb_cell::control::CreatePlacement>,
    ) -> Arc<Self> {
        Arc::new(Self { desk, pool, wall, placement })
    }

    fn now_millis(&self) -> i64 {
        self.wall.now().as_millis().max(0)
    }

    fn receipt_key(&self, caller: &CallerScope, retry_key: &[u8]) -> (i64, ReceiptKey) {
        let now = self.now_millis();
        if retry_key.is_empty() {
            return (
                now,
                ReceiptKey {
                    issued_at_millis: now,
                    principal: caller.principal().to_owned(),
                    key: uuid::Uuid::new_v4().to_string(),
                },
            );
        }
        let issued_at_millis = if retry_key.len() >= 8 {
            let candidate = i64::from_be_bytes(retry_key[..8].try_into().expect("8 bytes"));
            if candidate > 0 && candidate < MAX_STAMPED_MILLIS {
                candidate
            } else {
                1
            }
        } else {
            1
        };
        (
            now,
            ReceiptKey {
                issued_at_millis,
                principal: caller.principal().to_owned(),
                key: rtdb_value::ordered_hex::hex_bytes(retry_key),
            },
        )
    }

    async fn resolve_name_for_db(&self, db: Db) -> Result<DatabaseName> {
        if let Some(binding) = self.desk.records().binding(self.desk.cell(), db).await?
            && let Some(name) = binding.birth.name.as_deref()
            && let Ok(parsed) = DatabaseName::parse(name)
        {
            return Ok(parsed);
        }
        DatabaseName::parse(&db.to_string())
    }

    async fn fork_time_lower(&self, caller: &CallerScope, name: &DatabaseName) -> Result<i64> {
        match self
            .desk
            .read(
                caller,
                LifecycleReadRequest { name: name.clone(), pool: self.pool.clone(), read: LifecycleRead::ForkTime },
            )
            .await?
        {
            LifecycleReadAnswer::ForkTime { lo_micros, .. } => Ok(lo_micros),
            _ => Err(Anomaly::from_code(rtdb_cell::errors::READ_ANSWER, "Expected ForkTime answer")),
        }
    }

    pub(super) async fn create_deployment(
        &self,
        caller: &CallerScope,
        request: &admin::CreateDeploymentRequest,
    ) -> Reply<Done> {
        let name = DatabaseName::parse(&request.deployment).map_err(|e| refusal(&e))?;
        let planned = match request.database_id.as_deref() {
            Some(bytes) => chosen_id(bytes).map_err(|e| refusal(&e))?,
            None => Db(uuid::Uuid::new_v4()),
        };
        let (now, key) = self.receipt_key(caller, &[]);
        let req = LifecycleRequest::Create {
            name,
            pool: self.pool.clone(),
            history_window: None,
            planned,
            class: DatabaseClass::Data,
            census: rtdb_format::census::CensusRegister::ungrouped(),
            source: None,
        };
        match self.desk.admit(caller, &key, now, req).await {
            Ok(outcome) => self.render_outcome(&outcome, None, None).await.unwrap_or_else(|e| Err(refusal(&e))),
            Err(error) => Err(refusal(&error)),
        }
    }

    pub(super) async fn delete_deployment(
        &self,
        caller: &CallerScope,
        request: &admin::DeleteDeploymentRequest,
    ) -> Reply<Done> {
        let name = DatabaseName::parse(&request.deployment).map_err(|e| refusal(&e))?;
        let db = match self.desk.records().name(&self.pool, name.as_str()).await.map_err(|e| refusal(&e))? {
            Some(observed) => match observed.value {
                NameRecord::Bound { db, .. } | NameRecord::Dropped { db, .. } => db,
                _ => return Err(gone(GoneCause::Unspecified)),
            },
            None => return Err(gone(GoneCause::Unspecified)),
        };
        let lo_micros = self.fork_time_lower(caller, &name).await.map_err(|e| refusal(&e))?;
        let bound = i64::try_from(rtdb_history::erasure_time::LEGAL_ERASURE_BOUND.as_micros()).unwrap_or(i64::MAX);
        let record = DropRecord {
            unreadable_by_micros: lo_micros.saturating_add(bound),
            origin: DropOrigin::default(),
        };
        let (now, key) = self.receipt_key(caller, &[]);
        let req = LifecycleRequest::Drop {
            name,
            pool: self.pool.clone(),
            db,
            record: record.clone(),
            scope: DropScope::Ordinary,
        };
        match self.desk.admit(caller, &key, now, req).await {
            Ok(outcome) => self.render_outcome(&outcome, None, Some(&record)).await.unwrap_or_else(|e| Err(refusal(&e))),
            Err(error) => Err(refusal(&error)),
        }
    }

    pub(super) async fn dispatch(&self, caller: &CallerScope, request: Request) -> Reply<Done> {
        match request {
            Request::Create(req) => {
                let name = DatabaseName::parse(&req.name).map_err(|e| refusal(&e))?;
                let planned = chosen_id(&req.database_id).map_err(|e| refusal(&e))?;
                let census = super::census_register(req.census_register.as_ref()).map_err(|e| refusal(&e))?;
                let class = database_class(req.class).map_err(|e| refusal(&e))?;
                let pool_class = rtdb_cell::pool_envelope::PoolClass::parse(&req.pool_class).map_err(|e| refusal(&e))?;
                let source = req.source.as_ref().map(declaration).transpose().map_err(|e| refusal(&e))?;
                let history_window = req.window_micros.map(Duration::from_micros);
                let (_, key) = self.receipt_key(caller, &req.retry_key);
                let cell_req = rtdb_cell::control::PlacedCreate {
                    name,
                    pool_class,
                    history_window,
                    database: planned,
                    class,
                    census,
                    source,
                    principals: req.grants.into_iter().collect(),
                    feed_key: req.feed_key.to_vec(),
                };
                match self.placement.create(&key, cell_req).await {
                    Ok(outcome) => self.render_outcome(&outcome, None, None).await.unwrap_or_else(|e| Err(refusal(&e))),
                    Err(error) => Err(refusal(&error)),
                }
            }
            Request::Drop(req) => {
                let scope = scope_ref(req.scope.as_ref()).map_err(|e| refusal(&e))?;
                let name = self.resolve_name_for_db(scope.database_id).await.map_err(|e| refusal(&e))?;
                let lo_micros = self.fork_time_lower(caller, &name).await.map_err(|e| refusal(&e))?;
                let bound = i64::try_from(rtdb_history::erasure_time::LEGAL_ERASURE_BOUND.as_micros()).unwrap_or(i64::MAX);
                let record = DropRecord {
                    unreadable_by_micros: lo_micros.saturating_add(bound),
                    origin: DropOrigin {
                        caller_label: req.caller_label.to_vec(),
                        retry: None,
                        scope_epoch: Some(scope.writer_epoch),
                    },
                };
                let (now, key) = self.receipt_key(caller, &req.retry_key);
                let cell_req = LifecycleRequest::Drop {
                    name,
                    pool: self.pool.clone(),
                    db: scope.database_id,
                    record: record.clone(),
                    scope: DropScope::Ordinary,
                };
                match self.desk.admit(caller, &key, now, cell_req).await {
                    Ok(outcome) => self.render_outcome(&outcome, None, Some(&record)).await.unwrap_or_else(|e| Err(refusal(&e))),
                    Err(error) => Err(refusal(&error)),
                }
            }
            Request::Fork(req) => {
                let child = chosen_id(&req.child_database_id).map_err(|e| refusal(&e))?;
                let parent_db = database_id(req.parent_cut.as_ref().map_or(&[], |c| c.database_id.as_ref()))
                    .map_err(|e| refusal(&e))?;
                let parent_name = self.resolve_name_for_db(parent_db).await.map_err(|e| refusal(&e))?;
                let mode = proto::LifecycleMode::try_from(req.mode)
                    .map_err(|_| Reason::Unsupported(Unsupported { feature: "mode".into() }))?;
                if mode == proto::LifecycleMode::ReplayOnly {
                    let read_req = LifecycleReadRequest {
                        name: parent_name,
                        pool: self.pool.clone(),
                        read: LifecycleRead::ForkBirth { child },
                    };
                    return match self.desk.read(caller, read_req).await {
                        Ok(LifecycleReadAnswer::ForkBirth(Some(bytes))) => {
                            let birth = SealedBirth::decode(&bytes).map_err(|e| refusal(&e))?;
                            let birth = crate::protocol::seal_evidence::fork_birth(&birth).map_err(|e| refusal(&e))?;
                            let scope = ServingScope {
                                r#ref: ScopeRef { database_id: child, writer_epoch: 1 },
                                pool: self.pool.clone(),
                                cell: self.desk.cell().clone(),
                            };
                            Ok(Done::Forked(proto::Forked {
                                database_id: wire(child),
                                at: req.parent_cut.clone(),
                                sealed: req.parent_seal.clone(),
                                scope: Some(scope_proto(&scope)),
                                birth: Some(birth),
                            }))
                        }
                        Ok(LifecycleReadAnswer::ForkBirth(None)) => Err(Reason::NoDecision(Empty {})),
                        Ok(_) => Err(unavailable()),
                        Err(error) => Err(refusal(&error)),
                    };
                }
                let (cut, evidence) = fork_evidence(req.parent_cut.as_ref(), req.parent_seal.as_ref())
                    .map_err(|e| refusal(&e))?;
                let filter = fork_filter(&req).map_err(|e| refusal(&e))?;
                let lo_micros = self.fork_time_lower(caller, &parent_name).await.map_err(|e| refusal(&e))?;
                let expires_at = lo_micros.div_euclid(1_000).saturating_add(FORK_RESERVATION_MILLIS);
                let (now, key) = self.receipt_key(caller, &req.retry_key);
                let cell_req = LifecycleRequest::PrepareFork {
                    parent: parent_name,
                    parent_db,
                    child,
                    pool: self.pool.clone(),
                    cut: TerminalCut { position: cut.position, time_micros: cut.time_micros },
                    evidence,
                    filter,
                    feed_key: req.feed_key.to_vec(),
                    history_window: None,
                    expires_at,
                };
                match self.desk.admit(caller, &key, now, cell_req).await {
                    Ok(outcome) => self.render_outcome(&outcome, Some(&req), None).await.unwrap_or_else(|e| Err(refusal(&e))),
                    Err(error) => Err(refusal(&error)),
                }
            }
            Request::DiscardFork(req) => {
                let child = chosen_id(&req.child_database_id).map_err(|e| refusal(&e))?;
                let parent = database_id(req.parent_cut.as_ref().map_or(&[], |c| c.database_id.as_ref()))
                    .map_err(|e| refusal(&e))?;
                let (cut, _) = fork_evidence(req.parent_cut.as_ref(), req.parent_seal.as_ref())
                    .map_err(|e| refusal(&e))?;
                let filter = fork_filter(&req).map_err(|e| refusal(&e))?;
                let child_name = DatabaseName::parse(&child.to_string()).map_err(|e| refusal(&e))?;
                let (now, key) = self.receipt_key(caller, &req.retry_key);
                let order = fork_discard_order(self.desk.cell(), &self.pool, child, &req.feed_key, &req.retry_key);
                let target = ForkDiscardTarget {
                    parent,
                    cut: TerminalCut { position: cut.position, time_micros: cut.time_micros },
                    filter,
                    feed_key: req.feed_key.to_vec(),
                };
                let cell_req = LifecycleRequest::DiscardFork {
                    child: child_name,
                    pool: self.pool.clone(),
                    db: child,
                    order,
                    target,
                };
                match self.desk.admit(caller, &key, now, cell_req).await {
                    Ok(outcome) => self.render_discard(&outcome, &req.feed_key, order).await.unwrap_or_else(|e| Err(refusal(&e))),
                    Err(error) => Err(refusal(&error)),
                }
            }
            Request::Attach(req) => {
                let child = chosen_id(&req.child_database_id).map_err(|e| refusal(&e))?;
                let name = req.name.as_deref().map(DatabaseName::parse).transpose().map_err(|e| refusal(&e))?;
                let (now, reservation_receipt) = self.receipt_key(caller, &req.fork_retry_key);
                let principals: BTreeSet<String> = req.grants.iter().cloned().collect();
                let cell_req = LifecycleRequest::Attach {
                    child,
                    name,
                    pool: self.pool.clone(),
                    reservation_receipt: reservation_receipt.clone(),
                    principals,
                };
                let attach_key = ReceiptKey {
                    issued_at_millis: reservation_receipt.issued_at_millis,
                    principal: reservation_receipt.principal,
                    key: format!("attach:{}", reservation_receipt.key),
                };
                match self.desk.admit(caller, &attach_key, now, cell_req).await {
                    Ok(outcome) => self.render_outcome(&outcome, None, None).await.unwrap_or_else(|e| Err(refusal(&e))),
                    Err(error) => Err(refusal(&error)),
                }
            }
            Request::Restore(req) => {
                let scope = scope_ref(req.scope.as_ref()).map_err(|e| refusal(&e))?;
                let to = restore_target(&req).map_err(|e| refusal(&e))?;
                let name = self.resolve_name_for_db(scope.database_id).await.map_err(|e| refusal(&e))?;
                let keep_as = req
                    .keep_undone
                    .as_ref()
                    .map(|keep| Ok::<_, Anomaly>((DatabaseName::parse(&keep.keep_as)?, Db(uuid::Uuid::new_v4()))))
                    .transpose()
                    .map_err(|e| refusal(&e))?;
                let (now, key) = self.receipt_key(caller, &req.retry_key);
                let cell_req = LifecycleRequest::Restore {
                    name,
                    pool: self.pool.clone(),
                    db: scope.database_id,
                    target_position: to.position,
                    keep_as,
                    history_window: None,
                };
                match self.desk.admit(caller, &key, now, cell_req).await {
                    Ok(outcome) => self.render_outcome(&outcome, None, None).await.unwrap_or_else(|e| Err(refusal(&e))),
                    Err(error) => Err(refusal(&error)),
                }
            }
            Request::BindSource(req) => {
                let db = database_id(&req.database_id).map_err(|e| refusal(&e))?;
                let name = self.resolve_name_for_db(db).await.map_err(|e| refusal(&e))?;
                let spec = req
                    .source
                    .as_ref()
                    .ok_or_else(|| refusal(&Anomaly::from_code(crate::errors::SOURCE_SPEC, "A bind_source names its source")))?;
                let source = declaration(spec).map_err(|e| refusal(&e))?;
                let cursor = req.cursor.as_ref().map(source_cursor).transpose().map_err(|e| refusal(&e))?;
                let (now, key) = self.receipt_key(caller, &req.retry_key);
                let cell_req = LifecycleRequest::BindSource { name, pool: self.pool.clone(), db, source, cursor };
                match self.desk.admit(caller, &key, now, cell_req).await {
                    Ok(outcome) => self.render_outcome(&outcome, None, None).await.unwrap_or_else(|e| Err(refusal(&e))),
                    Err(error) => Err(refusal(&error)),
                }
            }
            Request::UnbindSource(req) => {
                let db = database_id(&req.database_id).map_err(|e| refusal(&e))?;
                let name = self.resolve_name_for_db(db).await.map_err(|e| refusal(&e))?;
                let (now, key) = self.receipt_key(caller, &req.retry_key);
                let cell_req = LifecycleRequest::UnbindSource { name, pool: self.pool.clone(), db };
                match self.desk.admit(caller, &key, now, cell_req).await {
                    Ok(outcome) => self.render_outcome(&outcome, None, None).await.unwrap_or_else(|e| Err(refusal(&e))),
                    Err(error) => Err(refusal(&error)),
                }
            }
            Request::SealTerminal(req) => {
                let db = database_id(&req.database_id).map_err(|e| refusal(&e))?;
                let name = self.resolve_name_for_db(db).await.map_err(|e| refusal(&e))?;
                let mode = proto::LifecycleMode::try_from(req.mode)
                    .map_err(|_| Reason::Unsupported(Unsupported { feature: "mode".into() }))?;
                if mode == proto::LifecycleMode::ReplayOnly {
                    let read_req = LifecycleReadRequest {
                        name,
                        pool: self.pool.clone(),
                        read: LifecycleRead::ReplayTerminal { db },
                    };
                    return match self.desk.read(caller, read_req).await {
                        Ok(LifecycleReadAnswer::Terminal(replay)) => {
                            render_terminal_replay(db, &replay).unwrap_or_else(|e| Err(refusal(&e)))
                        }
                        Ok(_) => Err(unavailable()),
                        Err(error) => Err(refusal(&error)),
                    };
                }
                let evidence = terminal_evidence(db, &req).map_err(|e| refusal(&e))?;
                let (now, key) = self.receipt_key(caller, &req.retry_key);
                let cell_req = LifecycleRequest::SealTerminal {
                    name,
                    pool: self.pool.clone(),
                    db,
                    evidence: evidence.clone(),
                };
                match self.desk.admit(caller, &key, now, cell_req).await {
                    Ok(outcome) => self.render_terminal_outcome(db, &outcome, &evidence).await.unwrap_or_else(|e| Err(refusal(&e))),
                    Err(error) => Err(refusal(&error)),
                }
            }
            Request::Suspend(req) => {
                let scope = scope_ref(req.scope.as_ref()).map_err(|e| refusal(&e))?;
                let name = self.resolve_name_for_db(scope.database_id).await.map_err(|e| refusal(&e))?;
                let identity = SuspensionId {
                    database_id: scope.database_id.0,
                    writer_epoch: scope.writer_epoch,
                    retry_key: req.retry_key.to_vec(),
                };
                let (now, key) = self.receipt_key(caller, &req.retry_key);
                let cell_req = LifecycleRequest::Suspend {
                    name,
                    pool: self.pool.clone(),
                    db: scope.database_id,
                    identity,
                };
                match self.desk.admit(caller, &key, now, cell_req).await {
                    Ok(outcome) => self.render_outcome(&outcome, None, None).await.unwrap_or_else(|e| Err(refusal(&e))),
                    Err(error) => Err(refusal(&error)),
                }
            }
            Request::ReadSuspension(req) => {
                let scope = scope_ref(req.scope.as_ref()).map_err(|e| refusal(&e))?;
                let name = self.resolve_name_for_db(scope.database_id).await.map_err(|e| refusal(&e))?;
                let read_req = LifecycleReadRequest {
                    name,
                    pool: self.pool.clone(),
                    read: LifecycleRead::Head { db: scope.database_id },
                };
                match self.desk.read(caller, read_req).await {
                    Ok(LifecycleReadAnswer::Head(Some(view))) => {
                        render_standing_read(scope.database_id, view.writer_epoch, &view.standing, &self.pool, self.desk.cell())
                    }
                    Ok(LifecycleReadAnswer::Head(None)) => Err(gone(GoneCause::Unspecified)),
                    Ok(_) => Err(unavailable()),
                    Err(error) => Err(refusal(&error)),
                }
            }
            Request::Resume(req) => {
                let scope = scope_ref(req.scope.as_ref()).map_err(|e| refusal(&e))?;
                let expected = resume_target(&req).map_err(|e| refusal(&e))?;
                let name = self.resolve_name_for_db(scope.database_id).await.map_err(|e| refusal(&e))?;
                let head_version = match self
                    .desk
                    .read(
                        caller,
                        LifecycleReadRequest {
                            name: name.clone(),
                            pool: self.pool.clone(),
                            read: LifecycleRead::Head { db: scope.database_id },
                        },
                    )
                    .await
                {
                    Ok(LifecycleReadAnswer::Head(Some(view))) => view.version,
                    Ok(LifecycleReadAnswer::Head(None)) => return Err(gone(GoneCause::Unspecified)),
                    Ok(_) => return Err(unavailable()),
                    Err(error) => return Err(refusal(&error)),
                };
                let (now, key) = self.receipt_key(caller, &req.retry_key);
                let cell_req = LifecycleRequest::Resume {
                    name,
                    pool: self.pool.clone(),
                    db: scope.database_id,
                    expected_head: ExpectedHead { position: expected.position, version: head_version },
                };
                match self.desk.admit(caller, &key, now, cell_req).await {
                    Ok(outcome) => self.render_outcome(&outcome, None, None).await.unwrap_or_else(|e| Err(refusal(&e))),
                    Err(error) => Err(refusal(&error)),
                }
            }
        }
    }

    async fn render_outcome(
        &self,
        outcome: &LifecycleOutcome,
        fork_request: Option<&proto::ForkRequest>,
        submitted_drop: Option<&DropRecord>,
    ) -> Result<Reply<Done>> {
        let cell = self.desk.cell();
        Ok(Ok(match outcome {
            LifecycleOutcome::Created { database, writer_epoch, pool, birth_bytes } => {
                let scope = ServingScope {
                    r#ref: ScopeRef { database_id: *database, writer_epoch: *writer_epoch },
                    pool: pool.clone(),
                    cell: cell.clone(),
                };
                let birth = if birth_bytes.is_empty() {
                    None
                } else {
                    let sealed = SealedBirth::decode(birth_bytes)?;
                    Some(crate::protocol::seal_evidence::birth_evidence(&sealed)?)
                };
                Done::Created(proto::Created {
                    database_id: wire(*database),
                    scope: Some(scope_proto(&scope)),
                    birth,
                })
            }
            LifecycleOutcome::Forked { child, writer_epoch, pool, birth_bytes, .. } => {
                let Some(request) = fork_request else {
                    return Err(rtdb_log::seal_pack::malformed());
                };
                let scope = ServingScope {
                    r#ref: ScopeRef { database_id: *child, writer_epoch: *writer_epoch },
                    pool: pool.clone(),
                    cell: cell.clone(),
                };
                let sealed_birth = SealedBirth::decode(birth_bytes)?;
                let birth = crate::protocol::seal_evidence::fork_birth(&sealed_birth)?;
                Done::Forked(proto::Forked {
                    database_id: wire(*child),
                    at: request.parent_cut.clone(),
                    sealed: request.parent_seal.clone(),
                    scope: Some(scope_proto(&scope)),
                    birth: Some(birth),
                })
            }
            LifecycleOutcome::Dropped { database, .. } => {
                let recorded = self.desk.records().dropped(&self.pool, *database).await?;
                let record = recorded
                    .as_ref()
                    .or(submitted_drop)
                    .ok_or_else(|| Anomaly::from_code(crate::errors::DROP_RECORD, "A confirmed drop has no deadline record"))?;
                Done::Dropped(proto::Dropped {
                    database_id: wire(*database),
                    unreadable_by_micros: record.unreadable_by_micros,
                    caller_label: Some(Bytes::copy_from_slice(&record.origin.caller_label)),
                })
            }
            LifecycleOutcome::Restored { database, kept, receipt, .. } => {
                let receipt = receipt
                    .as_ref()
                    .ok_or_else(|| Anomaly::from_code(crate::errors::RESTORE_RECEIPT, "A restore answered no receipt"))?;
                let (restored, cut_evidence, marker_evidence) = match &receipt.restored {
                    Some(cut) => (
                        Some(proto::ChangesRestored {
                            cap: Some(cut.mark.cap),
                            at: Some(cut.mark.at),
                            cap_time_micros: cut.mark.cap_time_micros,
                        }),
                        Some(proto::RestoreCutEvidence {
                            surviving_cut: Some(proto::Cut {
                                database_id: wire(*database),
                                position: cut.mark.cap,
                                time_micros: cut.mark.cap_time_micros,
                            }),
                            source_through: cut.source_through,
                            source_root: Bytes::copy_from_slice(&cut.source_root),
                            proof: Some(restore_cut_proof(&cut.proof)?),
                        }),
                        Some(proto::RestoreMarkerEvidence {
                            cut: Some(proto::Cut {
                                database_id: wire(*database),
                                position: cut.mark.at,
                                time_micros: cut.mark.cap_time_micros,
                            }),
                            exact: Some(restore_cut_anchor(&cut.marker)?),
                        }),
                    ),
                    None => (None, None, None),
                };
                Done::Restored(proto::RestoreDone {
                    restored,
                    cut_evidence,
                    marker_evidence,
                    kept_database_id: kept.map(wire),
                    predecessor: Some(scope_proto(&receipt.predecessor)),
                    successor: Some(scope_proto(&receipt.successor)),
                })
            }
            LifecycleOutcome::SourceBound { database, bound_at } => {
                Done::SourceBound(proto::SourceBound { database_id: wire(*database), bound_at: *bound_at })
            }
            LifecycleOutcome::SourceUnbound { database } => {
                Done::SourceUnbound(proto::SourceUnbound { database_id: wire(*database) })
            }
            LifecycleOutcome::Suspended { identity, cut } => {
                Done::Suspended(render_suspension_receipt(identity, cut, &self.pool, cell))
            }
            LifecycleOutcome::Resumed { identity, successor_epoch, resumed_position } => {
                let db = Db(identity.database_id);
                let cut = SuspensionCut {
                    head_position: *resumed_position,
                    head_version: 0,
                    time_micros: None,
                    frame_digest: None,
                };
                let suspension = render_suspension_receipt(identity, &cut, &self.pool, cell);
                Done::Resumed(proto::ResumptionReceipt {
                    suspension: Some(suspension),
                    successor: Some(placed_scope(
                        ScopeRef { database_id: db, writer_epoch: *successor_epoch },
                        &self.pool,
                        cell,
                    )),
                    retry_key: Bytes::copy_from_slice(&identity.retry_key),
                    resumed_cut: Some(proto::Cut {
                        database_id: wire(db),
                        position: *resumed_position,
                        time_micros: None,
                    }),
                    sealed: None,
                })
            }
            LifecycleOutcome::Refused { code, message } => {
                // A recorded refusal is decoded by its kind alone, as every carried anomaly is: it holds its kind's own
                // code, and the recorded code text stays diagnostic context.
                let kind = rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::Conflict);
                let recorded = Anomaly::from_code(kind.code(), message.clone()).with_context("recorded-code", code.clone().into());
                return Ok(Err(refusal(&recorded)));
            }
            _ => return Ok(Err(unavailable())),
        }))
    }

    async fn render_discard(
        &self,
        outcome: &LifecycleOutcome,
        feed_key: &[u8],
        order: ForkDiscard,
    ) -> Result<Reply<Done>> {
        use proto::{discarded_fork_head::Birth, fork_discarded::Fence};
        let LifecycleOutcome::ForkDiscarded { child, pool, fence_bytes } = outcome else {
            return Ok(Err(unavailable()));
        };
        let fence = match serde_json::from_slice::<ForkDiscardFence>(fence_bytes) {
            Ok(ForkDiscardFence::Born { head_version, position, unreadable_by_micros, birth }) => {
                let birth = match birth {
                    DiscardedBirth::Sealed(bytes) => {
                        let birth = SealedBirth::decode(&bytes)?;
                        Birth::Sealed(crate::protocol::seal_evidence::fork_birth(&birth)?)
                    }
                    DiscardedBirth::EndedBeforeSeal => Birth::EndedBeforeBirthSeal(Empty {}),
                };
                Fence::Ended(proto::DiscardedForkHead {
                    head_version,
                    position,
                    unreadable_by_micros,
                    birth: Some(birth),
                })
            }
            Ok(ForkDiscardFence::Unborn(bytes)) => Fence::RetiredUnborn(Bytes::copy_from_slice(&bytes)),
            Err(_) => Fence::RetiredUnborn(Bytes::copy_from_slice(fence_bytes)),
        };
        Ok(Ok(Done::ForkDiscarded(proto::ForkDiscarded {
            database_id: wire(*child),
            cell: self.desk.cell().as_str().to_owned(),
            pool: pool.as_str().to_owned(),
            feed_key: Bytes::copy_from_slice(feed_key),
            reservation: Bytes::copy_from_slice(&order.reservation),
            decision: Bytes::copy_from_slice(&order.decision),
            fence: Some(fence),
        })))
    }

    async fn render_terminal_outcome(
        &self,
        db: Db,
        outcome: &LifecycleOutcome,
        submitted: &TerminalSealEvidenceRecord,
    ) -> Result<Reply<Done>> {
        let key = ControlFamily::TerminalSealEvidence.key(self.desk.cell().as_str(), &[&db.to_string()])?;
        let stored = self.desk.records().terminal_evidence().read(&key).await?.map(|t| t.value);
        let evidence = stored.as_ref().unwrap_or(submitted);
        match outcome {
            LifecycleOutcome::TerminalSealed { .. } | LifecycleOutcome::TerminalSplit { .. } => {
                render_terminal_sealed(db, evidence).map(|reply| reply.map(Done::TerminalSealed))
            }
            _ => Ok(Err(unavailable())),
        }
    }
}

fn render_standing_read(
    db: Db,
    writer_epoch: u64,
    standing: &Standing,
    pool: &Pool,
    cell: &Cell,
) -> Reply<Done> {
    match standing {
        Standing::Live {
            service: Service::Suspended { identity, cut, .. } | Service::Suspending { identity, cut, .. },
            ..
        } => Ok(Done::SuspensionRead(SuspensionRead::Suspended(render_suspension_receipt(identity, cut, pool, cell)))),
        Standing::Live { service: Service::Serving { .. } | Service::Resuming { .. }, .. } => {
            let scope = placed_scope(ScopeRef { database_id: db, writer_epoch }, pool, cell);
            Ok(Done::SuspensionRead(SuspensionRead::Running(scope)))
        }
        Standing::Ended(_) => Err(gone(GoneCause::Ended)),
    }
}

fn render_suspension_receipt(
    identity: &SuspensionId,
    cut: &SuspensionCut,
    pool: &Pool,
    cell: &Cell,
) -> proto::SuspensionReceipt {
    let db = Db(identity.database_id);
    let database_id = wire(db);
    let anchor = (cut.head_position == 0).then_some(proto::read_cut_evidence::Anchor::Genesis(Empty {}));
    proto::SuspensionReceipt {
        scope: Some(placed_scope(ScopeRef { database_id: db, writer_epoch: identity.writer_epoch }, pool, cell)),
        retry_key: Bytes::copy_from_slice(&identity.retry_key),
        fence_cut: Some(proto::Cut {
            database_id,
            position: cut.head_position,
            time_micros: cut.time_micros,
        }),
        fence_head_version: cut.head_version,
        cut_evidence: anchor.map(|anchor| proto::ReadCutEvidence { anchor: Some(anchor), sealed: None, certificate: None }),
        sealed: None,
    }
}

fn render_terminal_replay(db: Db, replay: &TerminalReplay) -> Result<Reply<Done>> {
    match replay {
        TerminalReplay::NoDecision => Ok(Err(Reason::NoDecision(Empty {}))),
        TerminalReplay::Sealed { evidence, .. } | TerminalReplay::Split { evidence, .. } => {
            render_terminal_sealed(db, evidence).map(|reply| reply.map(Done::TerminalSealed))
        }
        TerminalReplay::Ended(_) => Ok(Err(gone(GoneCause::Ended))),
        TerminalReplay::Gone => Ok(Err(gone(GoneCause::Unspecified))),
    }
}

fn render_terminal_sealed(db: Db, evidence: &TerminalSealEvidenceRecord) -> Result<Reply<proto::TerminalSealed>> {
    let final_cut = proto::Cut { database_id: wire(db), position: evidence.cut_position, time_micros: evidence.cut_time_micros };
    let cause = if evidence.is_split() {
        proto::terminal_sealed::Cause::Split(terminal_split(&evidence.split_children, evidence.split_source))
    } else {
        proto::terminal_sealed::Cause::SuccessorDatabaseId(wire(Db(evidence.successor)))
    };
    let seal = custody_seal(evidence.sealed_batch.as_deref())?.map(proto::terminal_sealed::Evidence::Exact);
    Ok(Ok(proto::TerminalSealed {
        database_id: wire(db),
        cause: Some(cause),
        r#final: Some(final_cut),
        capture_digest: Bytes::copy_from_slice(&evidence.capture_digest),
        evidence: seal,
        writer_epoch: None,
        fenced_chain: Bytes::new(),
        retain_for: Some(evidence.retain_for),
    }))
}

fn fork_discard_order(cell: &Cell, pool: &Pool, child: Db, feed_key: &[u8], retry_key: &[u8]) -> ForkDiscard {
    let reservation: [u8; 32] = Sha256::new()
        .chain_update(b"rtdb/fork-reservation/v1\0")
        .chain_update(cell.as_str().as_bytes())
        .chain_update([0])
        .chain_update(pool.as_str().as_bytes())
        .chain_update([0])
        .chain_update(child.0.as_bytes())
        .chain_update(feed_key)
        .chain_update(retry_key)
        .finalize()
        .into();
    let decision: [u8; 32] = Sha256::new()
        .chain_update(b"rtdb/fork-discard/v1\0")
        .chain_update(reservation)
        .finalize()
        .into();
    ForkDiscard { reservation, decision }
}

pub(super) fn database_class(class: i32) -> Result<DatabaseClass> {
    match proto::DatabaseClass::try_from(class) {
        Ok(proto::DatabaseClass::Data) => Ok(DatabaseClass::Data),
        Ok(proto::DatabaseClass::Ledger) => Ok(DatabaseClass::Ledger),
        Err(_) => Err(Anomaly::from_code(crate::errors::DATABASE_CLASS, "A create names a known database class")),
    }
}

fn fork_filter(request: &proto::ForkRequest) -> Result<Option<rtdb_history::fork_filter::ForkFilter>> {
    if request.filter.is_empty() {
        return Ok(None);
    }
    if request.filter.len() > rtdb_history::fork_filter::MAX_FORK_FILTER_ENTRIES {
        return Err(Anomaly::from_code(rtdb_history::errors::FORK_RANGE, format!("A fork filter admits at most {} entries", rtdb_history::fork_filter::MAX_FORK_FILTER_ENTRIES)));
    }
    let filter = super::fork_filter(&request.filter)?;
    rtdb_history::fork_filter::admit_fork_filter(&filter)?;
    Ok(Some(filter))
}

fn restore_target(request: &proto::RestoreRequest) -> Result<TerminalCut> {
    let scope = request.scope.as_ref().ok_or_else(missing_scope)?;
    let to = request
        .to
        .as_ref()
        .filter(|to| to.database_id == scope.database_id)
        .ok_or_else(|| Anomaly::from_code(crate::errors::RESTORE_CUT, "Restore requires a cut of the scoped database"))?;
    Ok(TerminalCut { position: to.position, time_micros: to.time_micros })
}

fn resume_target(request: &proto::ResumeRequest) -> Result<TerminalCut> {
    let scope = request.scope.as_ref().ok_or_else(missing_scope)?;
    let expected = request
        .expected_head
        .as_ref()
        .filter(|cut| cut.database_id == scope.database_id)
        .ok_or_else(|| Anomaly::from_code(crate::errors::RESUME_HEAD, "Resume requires the expected head of the scoped database"))?;
    Ok(TerminalCut { position: expected.position, time_micros: expected.time_micros })
}

fn database_id(bytes: &[u8]) -> Result<Db> {
    uuid::Uuid::from_slice(bytes)
        .map(Db)
        .map_err(|_| Anomaly::from_code(crate::errors::DATABASE_ID, "A database id is 16 bytes"))
}

fn missing_scope() -> Anomaly {
    Anomaly::from_code(crate::errors::SERVING_SCOPE, "A scoped request names its database and writer epoch")
}

fn scope_ref(scope: Option<&proto::ScopeRef>) -> Result<ScopeRef> {
    let scope = scope.ok_or_else(missing_scope)?;
    let database_id = database_id(&scope.database_id).map_err(|_| missing_scope())?;
    Ok(ScopeRef { database_id, writer_epoch: scope.writer_epoch })
}

fn terminal_split(children: &[(Db, [u8; 32])], source: Option<TerminalSource>) -> proto::TerminalSplit {
    proto::TerminalSplit {
        children: children
            .iter()
            .map(|(db, digest)| proto::SplitChild {
                database_id: wire(*db),
                filter_digest: Bytes::copy_from_slice(digest),
            })
            .collect(),
        source: source.map(|source| proto::Cut {
            database_id: wire(source.database),
            position: source.cut.position,
            time_micros: source.cut.time_micros,
        }),
    }
}

fn terminal_evidence(db: Db, request: &proto::SealTerminalRequest) -> Result<TerminalSealEvidenceRecord> {
    use proto::seal_terminal_request::Cause;
    let incorrect = |message: &str| Anomaly::from_code(rtdb_cell::errors::SEAL_TERMINAL, message.to_owned());
    let expected = request
        .expected_head
        .as_ref()
        .filter(|cut| cut.database_id == request.database_id)
        .ok_or_else(|| incorrect("A terminal seal names the expected head of the same database"))?;
    let capture_digest =
        <[u8; 32]>::try_from(request.capture_digest.as_ref()).map_err(|_| incorrect("A capture digest is 32 bytes"))?;
    let retain_for = request
        .retain_for
        .ok_or_else(|| incorrect("A terminal seal requires a retention duration in seconds"))?;
    match &request.cause {
        Some(Cause::SuccessorDatabaseId(successor)) => {
            let successor = chosen_id(successor)?;
            if wire(successor) == request.database_id {
                return Err(incorrect("A successor is a distinct database"));
            }
            Ok(TerminalSealEvidenceRecord {
                database: db,
                successor: successor.0,
                cut_position: expected.position,
                cut_time_micros: expected.time_micros,
                capture_digest,
                sealed_batch: None,
                split_children: Vec::new(),
                split_source: None,
                retain_for,
                retain_until_micros: None,
            })
        }
        Some(Cause::Split(split)) => {
            let min_children = if split.source.is_some() { 1 } else { 2 };
            if expected.position == 0
                || expected.time_micros.is_none()
                || !(min_children..=logkeeper_contract::MAX_SPLIT_SUCCESSORS).contains(&split.children.len())
            {
                return Err(incorrect("A split requires a positive timed cut and a bounded list of children"));
            }
            let source = if let Some(source) = &split.source {
                if source.position == 0 || source.time_micros.is_none() {
                    return Err(incorrect("A split source requires a positive timed cut"));
                }
                Some(TerminalSource {
                    database: chosen_id(&source.database_id)?,
                    cut: TerminalCut { position: source.position, time_micros: source.time_micros },
                })
            } else {
                None
            };
            let mut ids = BTreeSet::new();
            let children = split
                .children
                .iter()
                .map(|child| {
                    let child_db = chosen_id(&child.database_id)?;
                    if child.database_id == request.database_id || !ids.insert(child_db) {
                        return Err(incorrect("The split children must be distinct from the parent and from one another"));
                    }
                    let digest = child
                        .filter_digest
                        .as_ref()
                        .try_into()
                        .map_err(|_| incorrect("A split child requires a 32-byte filter digest"))?;
                    Ok((child_db, digest))
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(TerminalSealEvidenceRecord {
                database: db,
                successor: uuid::Uuid::nil(),
                cut_position: expected.position,
                cut_time_micros: expected.time_micros,
                capture_digest,
                sealed_batch: None,
                split_children: children,
                split_source: source,
                retain_for,
                retain_until_micros: None,
            })
        }
        None => Err(incorrect("A terminal seal requires a cause")),
    }
}

fn chosen_id(bytes: &[u8]) -> Result<Db> {
    uuid::Uuid::from_slice(bytes)
        .ok()
        .filter(|id| !id.is_nil())
        .map(Db)
        .ok_or_else(|| Anomaly::from_code(crate::errors::DATABASE_ID, "A deployment's database id is 16 nonzero bytes"))
}

fn wire(db: Db) -> Bytes {
    Bytes::copy_from_slice(db.0.as_bytes())
}

fn placed_scope(reference: ScopeRef, pool: &Pool, cell: &Cell) -> proto::ServingScope {
    proto::ServingScope::placed(
        proto::ScopeRef { database_id: wire(reference.database_id), writer_epoch: reference.writer_epoch },
        pool.as_str(),
        cell.as_str(),
    )
}

fn scope_proto(scope: &ServingScope) -> proto::ServingScope {
    placed_scope(scope.r#ref, &scope.pool, &scope.cell)
}

fn declaration(spec: &proto::SourceSpec) -> Result<SourceDeclaration> {
    let kind = rtdb_source_state::SourceKindId::parse(&spec.kind)?;
    let credential = rtdb_source_state::CredentialRef::new(spec.credential.clone())?;
    let decode_env = if spec.decode_env.is_empty() {
        rtdb_source_state::DecodeEnvironment::default()
    } else {
        let env: rtdb_source_state::DecodeEnvironment = serde_json::from_slice(&spec.decode_env)
            .map_err(|error| Anomaly::from_code(crate::errors::SOURCE_SPEC, format!("Invalid decode_env: {error}")))?;
        env.validate()?;
        env
    };
    let mapper = if spec.mapper.is_empty() {
        rtdb_source_state::MapperSpec::mirror(Vec::new())
    } else {
        serde_json::from_slice(&spec.mapper)
            .map_err(|error| Anomaly::from_code(crate::errors::SOURCE_SPEC, format!("Invalid mapper: {error}")))?
    };
    let refusal_policy = match spec.refusal_policy.as_str() {
        "" | "halt" => rtdb_source_state::RefusalPolicy::Halt,
        "quarantine" => rtdb_source_state::RefusalPolicy::Quarantine,
        other => {
            return Err(Anomaly::from_code(crate::errors::SOURCE_SPEC, format!("Unknown refusal_policy '{other}' (expected 'halt' or 'quarantine')")));
        }
    };
    Ok(SourceDeclaration { kind, settings: spec.settings.to_vec(), credential, decode_env, mapper, refusal_policy })
}

fn source_cursor(cursor: &proto::SourceCursor) -> Result<rtdb_source_state::Cursor> {
    use proto::source_cursor::Upstream;
    use rtdb_source_state::{Cursor, Lane, LaneCursor, Mark, UpstreamId};
    let upstream = match cursor.upstream.as_ref().ok_or_else(|| {
        Anomaly::from_code(crate::errors::SOURCE_CURSOR, "An explicit cursor names its upstream")
    })? {
        Upstream::Pg(pg) => UpstreamId::postgres(pg.system_id.clone(), pg.database.clone())?,
        Upstream::Kafka(kafka) => UpstreamId::kafka(kafka.cluster_id.clone(), kafka.topic.clone())?,
    };
    let mut lanes = std::collections::BTreeMap::new();
    for entry in &cursor.lanes {
        let lane = match entry.partition {
            Some(partition) => Lane::Partition(partition),
            None => Lane::Single,
        };
        let lane_cursor = match &entry.through {
            None => LaneCursor::Unread,
            Some(mark) => LaneCursor::Through(match mark.snapshot_batch_seq {
                Some(seq) => Mark::snapshot(mark.at, seq),
                None => Mark::stream(mark.at),
            }),
        };
        if lanes.insert(lane, lane_cursor).is_some() {
            return Err(Anomaly::from_code(crate::errors::SOURCE_CURSOR, format!("Duplicate lane {lane} in source cursor")));
        }
    }
    Ok(Cursor::new(upstream, lanes))
}

fn restore_cut_proof(proof: &rtdb_history::lineage::restore::RestoreCutProof) -> Result<proto::restore_cut_evidence::Proof> {
    use proto::restore_cut_evidence::Proof;
    use rtdb_history::lineage::restore::RestoreCutProof;
    Ok(match proof {
        RestoreCutProof::Genesis => Proof::Exact(proto::ReadCutEvidence {
            anchor: Some(proto::read_cut_evidence::Anchor::Genesis(Empty {})),
            sealed: None,
            certificate: None,
        }),
        RestoreCutProof::Exact(exact) => Proof::Exact(restore_cut_anchor(exact)?),
        RestoreCutProof::ForkBirth(bytes) => {
            Proof::ForkBirth(crate::protocol::seal_evidence::fork_birth(&SealedBirth::decode(bytes)?)?)
        }
        RestoreCutProof::DeclaredLoss => Proof::DeclaredLossBirth(Empty {}),
    })
}

fn restore_cut_anchor(exact: &rtdb_history::lineage::restore::RestoredCutSeal) -> Result<proto::ReadCutEvidence> {
    use proto::read_cut_evidence::{Anchor, Record};
    Ok(proto::ReadCutEvidence {
        anchor: Some(Anchor::Record(Record { frame_digest: Bytes::copy_from_slice(&exact.frame_digest) })),
        sealed: custody_seal(Some(&exact.sealed))?,
        certificate: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hosted_fork_filter_decode_rejects_more_than_max_entries_before_construction() {
        let mut request = proto::ForkRequest::default();
        request.filter = (0..=rtdb_history::fork_filter::MAX_FORK_FILTER_ENTRIES)
            .map(|i| proto::ForkFilterEntry {
                table: Some(proto::Table { schema: "app".into(), name: "rows".into() }),
                selector: Some(proto::Selector {
                    kind: Some(proto::selector::Kind::Family(vec![b'f', i as u8 + 1].into())),
                }),
                ids: None,
            })
            .collect();
        assert_eq!(fork_filter(&request).unwrap_err().code.name, "rtdb/fork-range");
    }

    #[test]
    fn standing_read_maps_suspended_and_serving_cleanly() {
        let db = Db(uuid::Uuid::from_u128(1));
        let pool = Pool::new("p");
        let cell = Cell::new("c");
        let identity = SuspensionId { database_id: db.0, writer_epoch: 4, retry_key: vec![9; 16] };
        let cut = SuspensionCut { head_position: 7, head_version: 6, time_micros: Some(7), frame_digest: None };
        let suspended = Standing::Live {
            service: Service::Suspended { identity, cut, verified_through: 7, non_erase_at: None, retired_through: 0 },
            quarantine: None,
        };
        let read = render_standing_read(db, 4, &suspended, &pool, &cell).unwrap();
        let Done::SuspensionRead(SuspensionRead::Suspended(receipt)) = read else {
            panic!("expected suspended read");
        };
        assert_eq!(receipt.fence_cut.as_ref().map(|c| c.position), Some(7));
        assert_eq!(super::super::placed_ref(receipt.scope.as_ref()).map(|s| s.writer_epoch), Some(4));

        let running = render_standing_read(db, 5, &Standing::default(), &pool, &cell).unwrap();
        let Done::SuspensionRead(SuspensionRead::Running(scope)) = running else {
            panic!("expected running read");
        };
        assert_eq!(super::super::placed_ref(Some(&scope)).map(|s| s.writer_epoch), Some(5));
    }
}

#[cfg(test)]
mod cell_tests;
