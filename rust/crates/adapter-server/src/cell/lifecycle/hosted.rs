//! Translates hosted lifecycle proto requests into [`LifecycleRequest`] / [`LifecycleRead`]
//! for [`LifecycleDesk`] and renders [`LifecycleOutcome`] / [`LifecycleReadAnswer`] into proto
//! replies (Pass C §3.5, I09-48).

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use rtdb_cell::lifecycle::desk::{
    CallerScope, DropScope, LifecycleDesk, LifecycleRead, LifecycleReadAnswer, LifecycleReadRequest,
    LifecycleRequest, TerminalReplay,
};
use rtdb_cell::name::DatabaseName;
use rtdb_cell::records::{
    Cell, DatabaseClass, Db, DiscardedBirth, DropOrigin, DropRecord, ForkDiscard,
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

use super::{Done, ForkedChild, Request, custody_seal, refusal, unavailable};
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
    placement: Arc<dyn rtdb_cell::control::BirthPlacement>,
    /// The placed cut verifier the composition installs, or none: lifecycle receipts are checked with it.
    cut_verifier: Option<&'static dyn rtdb_adapter_api::evidence::certificate::CutVerifier>,
    pub(super) frame_facts: &'static dyn rtdb_history::frame_facts::FrameFacts,
}

impl LifecycleApi {
    pub(super) fn new(
        desk: Arc<LifecycleDesk>, pool: Pool, wall: Arc<dyn WallClock>, placement: Arc<dyn rtdb_cell::control::BirthPlacement>,
        cut_verifier: Option<&'static dyn rtdb_adapter_api::evidence::certificate::CutVerifier>,
        frame_facts: &'static dyn rtdb_history::frame_facts::FrameFacts,
    ) -> Arc<Self> {
        Arc::new(Self { desk, pool, wall, placement, cut_verifier, frame_facts })
    }

    pub(super) fn cut_verifier(&self) -> Option<&'static dyn rtdb_adapter_api::evidence::certificate::CutVerifier> {
        self.cut_verifier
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

    pub(super) async fn create_installation(
        &self,
        caller: &CallerScope,
        request: &admin::CreateInstallationRequest,
    ) -> Reply<Done> {
        let name = DatabaseName::parse(&request.installation).map_err(|e| refusal(&e))?;
        let planned = match request.database_id.as_deref() {
            Some(bytes) => chosen_id(bytes).map_err(|e| refusal(&e))?,
            None => Db(uuid::Uuid::new_v4()),
        };
        let (now, key) = self.receipt_key(caller, &[]);
        let req = LifecycleRequest::Create {
            custody_edep: None,
            name,
            pool: self.pool.clone(),
            history_window: None,
            planned,
            class: DatabaseClass::Data,
            census: rtdb_format::census::CensusRegister::ungrouped(),
        };
        match self.desk.admit(caller, &key, now, req).await {
            Ok(outcome) => self.render_outcome(&outcome, None).await.unwrap_or_else(|e| Err(refusal(&e))),
            Err(error) => Err(refusal(&error)),
        }
    }

    pub(super) async fn delete_installation(
        &self,
        caller: &CallerScope,
        request: &admin::DeleteInstallationRequest,
    ) -> Reply<Done> {
        let name = DatabaseName::parse(&request.installation).map_err(|e| refusal(&e))?;
        let db = match self.desk.records().name(&self.pool, name.as_str()).await.map_err(|e| refusal(&e))? {
            Some(observed) => match observed.value {
                NameRecord::Bound { db, .. } | NameRecord::Dropped { db, .. } => db,
                _ => return Err(gone(GoneCause::Unspecified)),
            },
            None => return Err(gone(GoneCause::Unspecified)),
        };
        let lo_micros = self.fork_time_lower(caller, &name).await.map_err(|e| refusal(&e))?;
        let record = self.desk.drop_record(lo_micros, DropOrigin::default());
        let (now, key) = self.receipt_key(caller, &[]);
        let req = LifecycleRequest::Drop {
            name,
            pool: self.pool.clone(),
            db,
            record: record.clone(),
            scope: DropScope::Ordinary,
        };
        match self.desk.admit(caller, &key, now, req).await {
            Ok(outcome) => self.render_outcome(&outcome, Some(&record)).await.unwrap_or_else(|e| Err(refusal(&e))),
            Err(error) => Err(refusal(&error)),
        }
    }

    pub(super) async fn dispatch(&self, caller: &CallerScope, request: Request) -> Reply<Done> {
        match request {
            Request::Create(req) => {
                let (_, key) = self.receipt_key(caller, &req.retry_key);
                match self.placement.create(&key, req.placement).await {
                    Ok(outcome) => self.render_outcome(&outcome, None).await.unwrap_or_else(|e| Err(refusal(&e))),
                    Err(error) => Err(refusal(&error)),
                }
            }
            Request::Drop(req) => {
                let scope = req.scope;
                let name = self.resolve_name_for_db(scope.database_id).await.map_err(|e| refusal(&e))?;
                let lo_micros = self.fork_time_lower(caller, &name).await.map_err(|e| refusal(&e))?;
                let record = self.desk.drop_record(lo_micros, DropOrigin {
                    caller_label: req.caller_label.to_vec(),
                    retry: None,
                    scope_epoch: Some(scope.writer_epoch),
                });
                let (now, key) = self.receipt_key(caller, &req.retry_key);
                let cell_req = LifecycleRequest::Drop {
                    name,
                    pool: self.pool.clone(),
                    db: scope.database_id,
                    record: record.clone(),
                    scope: DropScope::Ordinary,
                };
                match self.desk.admit(caller, &key, now, cell_req).await {
                    Ok(outcome) => self.render_outcome(&outcome, Some(&record)).await.unwrap_or_else(|e| Err(refusal(&e))),
                    Err(error) => Err(refusal(&error)),
                }
            }
            Request::Fork(req) => {
                let child = req.child;
                let parent_db = req.parent;
                let parent_name = self.resolve_name_for_db(parent_db).await.map_err(|e| refusal(&e))?;
                let mode = req.mode.ok_or_else(|| Reason::Unsupported(Unsupported { feature: "mode".into() }))?;
                if mode == proto::LifecycleMode::ReplayOnly {
                    let log_cut = match req.evidence {
                        rtdb_cell::lifecycle::acts::ForkParentEvidence::LogSeal(seal) => Some((parent_db, req.cut, seal)),
                        rtdb_cell::lifecycle::acts::ForkParentEvidence::Certified(_) => None,
                    };
                    let read_req = LifecycleReadRequest {
                        name: parent_name,
                        pool: self.pool.clone(),
                        read: LifecycleRead::ForkBirth { child, log_cut },
                    };
                    return match self.desk.read(caller, read_req).await {
                        Ok(LifecycleReadAnswer::ForkBirth(Some(bytes))) => {
                            let birth = SealedBirth::decode(&bytes).map_err(|e| refusal(&e))?;
                            let birth = crate::protocol::seal_evidence::fork_birth(&birth, self.cut_verifier).map_err(|e| refusal(&e))?;
                            let scope = ServingScope {
                                r#ref: ScopeRef { database_id: child, writer_epoch: 1 },
                                pool: self.pool.clone(),
                                cell: self.desk.cell().clone(),
                            };
                            Ok(Done::Forked(ForkedChild { child, scope: scope_proto(&scope), birth }))
                        }
                        Ok(LifecycleReadAnswer::ForkBirth(None)) => Err(Reason::NoDecision(Empty {})),
                        Ok(_) => Err(unavailable()),
                        Err(error) => Err(refusal(&error)),
                    };
                }
                let lo_micros = self.fork_time_lower(caller, &parent_name).await.map_err(|e| refusal(&e))?;
                let expires_at = lo_micros.div_euclid(1_000).saturating_add(FORK_RESERVATION_MILLIS);
                let now = self.now_millis();
                let key = req.retry_key.receipt_key(caller.principal());
                let cell_req = LifecycleRequest::PrepareFork {
                    parent: parent_name,
                    parent_db,
                    child,
                    pool: self.pool.clone(),
                    cut: req.cut,
                    evidence: req.evidence,
                    filter: req.filter,
                    feed_key: req.feed_key,
                    history_window: None,
                    expires_at,
                    custody_edep: req.custody_edep,
                };
                match self.desk.admit(caller, &key, now, cell_req).await {
                    Ok(outcome) => self.render_outcome(&outcome, None).await.unwrap_or_else(|e| Err(refusal(&e))),
                    Err(error) => Err(refusal(&error)),
                }
            }
            Request::DiscardFork(req) => {
                let child = req.child;
                let child_name = DatabaseName::parse(&child.to_string()).map_err(|e| refusal(&e))?;
                let now = self.now_millis();
                let key = req.retry_key.receipt_key(caller.principal());
                let order = fork_discard_order(self.desk.cell(), &self.pool, child, &req.feed_key, &req.retry_key.wire_bytes());
                let target = ForkDiscardTarget {
                    parent: req.parent,
                    cut: req.cut,
                    filter: req.filter,
                    feed_key: req.feed_key.clone(),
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
                let reservation = req.fork_retry_key.receipt_key(caller.principal());
                let request = rtdb_cell::control::PlacedAttach {
                    child: req.child,
                    name: req.name,
                    reservation,
                    principals: req.principals,
                };
                match self.placement.attach(request).await {
                    Ok(outcome) => self.render_outcome(&outcome, None).await.unwrap_or_else(|e| Err(refusal(&e))),
                    Err(error) => Err(refusal(&error)),
                }
            }
            Request::Restore(req) => {
                let db = req.scope.database_id;
                let name = self.resolve_name_for_db(db).await.map_err(|e| refusal(&e))?;
                let keep_as = req.keep_name.map(|name| (name, Db(uuid::Uuid::new_v4())));
                let (now, key) = self.receipt_key(caller, &req.retry_key);
                let cell_req = LifecycleRequest::Restore {
                    name,
                    pool: self.pool.clone(),
                    db,
                    target_position: req.target.position,
                    custody_edep: req.custody_edep,
                    keep_as,
                    history_window: None,
                };
                match self.desk.admit(caller, &key, now, cell_req).await {
                    Ok(outcome) => self.render_outcome(&outcome, None).await.unwrap_or_else(|e| Err(refusal(&e))),
                    Err(error) => Err(refusal(&error)),
                }
            }
            Request::SealTerminal(req) => {
                let db = req.evidence.database;
                let name = self.resolve_name_for_db(db).await.map_err(|e| refusal(&e))?;
                let mode = req.mode.ok_or_else(|| Reason::Unsupported(Unsupported { feature: "mode".into() }))?;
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
                let requested_digest = req.evidence.digest();
                let (now, key) = self.receipt_key(caller, &req.retry_key);
                let cell_req = LifecycleRequest::SealTerminal {
                    name,
                    pool: self.pool.clone(),
                    db,
                    evidence: req.evidence,
                };
                match self.desk.admit(caller, &key, now, cell_req).await {
                    Ok(outcome) => self.render_terminal_outcome(db, &outcome, requested_digest).await.unwrap_or_else(|e| Err(refusal(&e))),
                    Err(error) => Err(refusal(&error)),
                }
            }
            Request::Suspend(req) => {
                let scope = req.scope;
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
                    Ok(outcome) => self.render_outcome(&outcome, None).await.unwrap_or_else(|e| Err(refusal(&e))),
                    Err(error) => Err(refusal(&error)),
                }
            }
            Request::ReadSuspension(req) => {
                let scope = req.0;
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
                let scope = req.scope;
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
                    expected_head: ExpectedHead { position: req.expected.position, version: head_version },
                };
                match self.desk.admit(caller, &key, now, cell_req).await {
                    Ok(outcome) => self.render_outcome(&outcome, None).await.unwrap_or_else(|e| Err(refusal(&e))),
                    Err(error) => Err(refusal(&error)),
                }
            }
        }
    }

    async fn render_outcome(
        &self,
        outcome: &LifecycleOutcome,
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
                    Some(crate::protocol::seal_evidence::birth_evidence(&sealed, self.cut_verifier)?)
                };
                Done::Created(proto::Created {
                    database_id: wire(*database),
                    scope: Some(scope_proto(&scope)),
                    birth,
                })
            }
            LifecycleOutcome::Forked { child, writer_epoch, pool, birth_bytes, .. } => {
                let scope = ServingScope {
                    r#ref: ScopeRef { database_id: *child, writer_epoch: *writer_epoch },
                    pool: pool.clone(),
                    cell: cell.clone(),
                };
                let sealed_birth = SealedBirth::decode(birth_bytes)?;
                let birth = crate::protocol::seal_evidence::fork_birth(&sealed_birth, self.cut_verifier)?;
                Done::Forked(ForkedChild { child: *child, scope: scope_proto(&scope), birth })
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
                    Some(cut) => {
                        let signed = rtdb_log::sealed_frame::SealedRestore::decode(&cut.sealed_restore, self.frame_facts)?;
                        let mut exact = restore_cut_anchor(&cut.marker)?;
                        exact.frame = Some(crate::protocol::seal_evidence::frame_evidence(&signed.frame)?);
                        let opening = crate::protocol::seal_evidence::restored_record_opening(&wire(*database), &signed.opening)?;
                        (
                            Some(proto::ChangesRestored {
                                cap: Some(cut.mark.cap.0),
                                at: Some(cut.mark.at.0),
                                cap_time_micros: cut.mark.cap_time_micros,
                            }),
                            Some(proto::RestoreCutEvidence {
                                surviving_cut: Some(proto::Cut {
                                    database_id: wire(*database),
                                    position: cut.mark.cap.0,
                                    time_micros: cut.mark.cap_time_micros,
                                }),
                                source_through: cut.source_through.0,
                                source_root: Bytes::copy_from_slice(&cut.source_root),
                                proof: Some(restore_cut_proof(&cut.proof, self.cut_verifier)?),
                                exact_frame: match &cut.proof {
                                    rtdb_history::lineage::restore::RestoreCutProof::Exact(exact) => {
                                        let frame = rtdb_log::sealed_frame::FrameProof::decode(&exact.frame)?;
                                        Some(crate::protocol::seal_evidence::frame_evidence(&frame)?)
                                    }
                                    _ => None,
                                },
                            }),
                            Some(proto::RestoreMarkerEvidence {
                                cut: Some(proto::Cut {
                                    database_id: wire(*database),
                                    position: cut.mark.at.0,
                                    time_micros: cut.mark.cap_time_micros,
                                }),
                                exact: Some(exact),
                                opening: Some(opening),
                            }),
                        )
                    },
                    None => (None, None, None),
                };
                // SHARD-v2 R60 S7: the cut, the undone interval and the causes of a restore in place of a database of shards;
                // a database of one shard's receipt carries none of them, and its reply's bytes are unchanged.
                let cut = receipt.cut.map(|cut| proto::Cut {
                    database_id: wire(*database),
                    position: cut.version,
                    time_micros: cut.time_micros,
                });
                let undone = receipt.undone.as_ref().map(|undone| proto::RestoreUndone {
                    after: undone.after,
                    through: undone.through,
                    owners: undone.owners.clone(),
                });
                let cause = receipt.cause.iter().map(restore_cause).collect();
                let certificate = match (&receipt.certificate, &cut) {
                    (Some(opening), Some(cut)) => Some(rtdb_adapter_api::evidence::certificate::encode_opening(cut.position, opening, self.cut_verifier)?),
                    (None, _) => None,
                    (Some(_), None) => return Err(Anomaly::from_code(crate::errors::RESTORE_RECEIPT, "A restore receipt certifies no cut")),
                };
                Done::Restored(proto::RestoreDone {
                    certificate,
                    restored,
                    cut_evidence,
                    marker_evidence,
                    kept_database_id: kept.map(wire),
                    marker_home_lsn: receipt.marker_home_lsn.filter(|_| receipt.cut.is_some()).map(|at| at.0),
                    predecessor: Some(scope_proto(&receipt.predecessor)),
                    successor: Some(scope_proto(&receipt.successor)),
                    cut,
                    undone,
                    cause,
                })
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
                        Birth::Sealed(crate::protocol::seal_evidence::fork_birth(&birth, self.cut_verifier)?)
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
        requested_digest: [u8; 32],
    ) -> Result<Reply<Done>> {
        let end_version = match outcome {
            LifecycleOutcome::TerminalSealed { end_version, .. } | LifecycleOutcome::TerminalSplit { end_version, .. } => {
                *end_version
            }
            _ => return Ok(Err(unavailable())),
        };
        let evidence = self.desk.records().read_terminal_evidence(self.desk.cell(), db, end_version).await?;
        if evidence.digest() != requested_digest {
            return Err(Anomaly::from_code(rtdb_cell::errors::TERMINAL_SEAL, "The terminal receipt's evidence does not match the admitted request"));
        }
        render_terminal_sealed(db, &evidence).map(|reply| reply.map(Done::TerminalSealed))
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
        cut_evidence: anchor.map(|anchor| proto::ReadCutEvidence { frame: None, frame_sealed: None, anchor: Some(anchor), sealed: None, certificate: None }),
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

fn chosen_id(bytes: &[u8]) -> Result<Db> {
    uuid::Uuid::from_slice(bytes)
        .ok()
        .filter(|id| !id.is_nil())
        .map(Db)
        .ok_or_else(|| Anomaly::from_code(crate::errors::DATABASE_ID, "A installation's database id is 16 nonzero bytes"))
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

/// One cause of a restore in place of a database of shards, as `rtdb.cell.v1.RestoreCause` carries it (SHARD-v2 R60 S7).
fn restore_cause(cause: &rtdb_history::lineage::Cause) -> proto::RestoreCause {
    use proto::restore_cause::Cause;
    let cause = match *cause {
        rtdb_history::lineage::Cause::Restore { to_micros } => Cause::RestoreToMicros(to_micros),
        rtdb_history::lineage::Cause::OwnerLost { shard, lost, successor, frontier } => Cause::OwnerLost(proto::RestoreOwnerLost {
            shard,
            lost_database_id: Bytes::copy_from_slice(lost.as_bytes()),
            successor_database_id: Bytes::copy_from_slice(successor.as_bytes()),
            durable_frontier: frontier,
        }),
    };
    proto::RestoreCause { cause: Some(cause) }
}

fn restore_cut_proof(
    proof: &rtdb_history::lineage::restore::RestoreCutProof,
    verifier: Option<&'static dyn rtdb_adapter_api::evidence::certificate::CutVerifier>,
) -> Result<proto::restore_cut_evidence::Proof> {
    use proto::restore_cut_evidence::Proof;
    use rtdb_history::lineage::restore::RestoreCutProof;
    Ok(match proof {
        RestoreCutProof::Genesis => Proof::Exact(proto::ReadCutEvidence {
            frame: None, frame_sealed: None,
            anchor: Some(proto::read_cut_evidence::Anchor::Genesis(Empty {})),
            sealed: None,
            certificate: None,
        }),
        RestoreCutProof::Exact(exact) => Proof::Exact(restore_cut_anchor(&exact.seal)?),
        RestoreCutProof::ForkBirth(bytes) => {
            Proof::ForkBirth(crate::protocol::seal_evidence::fork_birth(&SealedBirth::decode(bytes)?, verifier)?)
        }
        RestoreCutProof::DeclaredLoss => Proof::DeclaredLossBirth(Empty {}),
    })
}

fn restore_cut_anchor(exact: &rtdb_history::lineage::restore::RestoredCutSeal) -> Result<proto::ReadCutEvidence> {
    use proto::read_cut_evidence::{Anchor, Record};
    Ok(proto::ReadCutEvidence {
        frame: None, frame_sealed: None,
        anchor: Some(Anchor::Record(Record { frame_digest: Bytes::copy_from_slice(&exact.frame_digest) })),
        sealed: custody_seal(Some(&exact.sealed))?,
        certificate: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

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
