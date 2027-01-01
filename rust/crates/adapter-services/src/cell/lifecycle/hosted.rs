//! Translates hosted lifecycle proto requests into [`LifecycleRequest`] / [`LifecycleRead`]
//! for [`LifecycleDesk`] and renders [`LifecycleOutcome`] / [`LifecycleReadAnswer`] into proto
//! replies (Pass C §3.5, I09-48).

use rtdb_value::error::public;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use prost::Message as _;
use rtdb_cell::lifecycle::placement::DatabaseCreate;
use rtdb_cell::lifecycle::desk::{
    CallerScope, DeskReads, DropScope, LifecycleDesk, LifecycleRead, LifecycleReadAnswer, LifecycleReadRequest,
    LifecycleRequest, OrderRefused, OutsiderStep, OwnOrder, TerminalReplay,
};
use rtdb_cell_records::gone_answer::HeadSeen;
use rtdb_cell_registers::name::DatabaseName;
use rtdb_cell_registers::standing::ReceiptKey;
use rtdb_cell_registers::records::{
    Cell, Db, DropBasis, DropOrigin,
    LifecycleOutcome, NamePlace, Pool, ScopeRef,
    ServingScope, TerminalSealEvidenceRecord,
};
use rtdb_cell_registers::standing::{ResumeTarget, Service, Standing, SuspensionCut, SuspensionId, SuspensionParty};
use bijection_effects::WallClock;
use rtdb_domain::tenant::PrincipalIdentity;
use rtdb_history::lineage::{AdmittedDigest, BirthStatement};
use rtdb_frame_evidence::frame_header::RestoredRecordOpening;
use rtdb_log::{CommittedPacket, StorageRefusal};
use rtdb_trust::acl::Coverage;
use rtdb_trust::session::DatabaseSession;
use rtdb_wire::admin::v1 as admin;
use rtdb_storage_encoding::coord::{Lsn, TerminalCut, Version};
use rtdb_value::error::{Anomaly, ConflictKind, Kind, OutcomeEffect, Result};

use rtdb_adapter_api::carried::{self, RestoredForm};
use super::{Done, Ordered, Request, hosted_step, reads::LifecycleReads};
use crate::protocol::proto::{Reason, Unsupported};
use crate::protocol::proto::{self, Empty};
use crate::protocol::{
    Outcome as Reply, lifecycle::{refusal, unavailable}, pages::{frame_cut_evidence, genesis_cut_evidence},
    seal_evidence::{self, BIRTH}, status::Refused,
};


pub(super) struct LifecycleApi {
    desk: Arc<LifecycleDesk>,
    pub(super) reads: Arc<LifecycleReads>,
    pool: Pool,
    wall: Arc<dyn WallClock>,
    placement: Arc<dyn rtdb_cell::lifecycle::placement::BirthPlacement>,

    pub(super) frame_facts: &'static dyn rtdb_frame_evidence::frame_facts::FrameFacts,
}

/// For whom a call acts on a database that exists.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Acts {
    /// For the audience that the birth of the database names.
    Custodian,
    /// For the cell.
    Operator,
}

impl Acts {
    /// Only the configured operator presents no capability. A step of [`LifecycleApi::account_acts`] is the one exception.
    fn of(capability: Option<&DatabaseSession>) -> Self {
        match capability {
            Some(_) => Self::Custodian,
            None => Self::Operator,
        }
    }
}

/// Who sends this call: it begins a suspension, ends one, or restores under one.
fn sender(caller: &CallerScope, acts: Acts) -> SuspensionParty {
    match acts {
        Acts::Custodian => SuspensionParty::caller(caller.principal()),
        Acts::Operator => SuspensionParty::operator(caller.principal()),
    }
}
fn desk_refusal(refused: &OrderRefused) -> Refused { Refused::of(refusal(refused), refused) }


/// The refusal of a question about an order. The question changed nothing, and its answer is what the head and the receipts say.
fn replay_refusal(error: &Anomaly) -> Refused {
    if hosted_step::replay_refusal_is_settled(error.effect() == OutcomeEffect::NotApplied) {
        Refused::replayed(refusal(error))
    } else {
        Refused::open(refusal(error))
    }
}

fn status_state(standing: &Standing) -> admin::database_status::State {
    use admin::database_status::State;

    let live = match standing {
        Standing::Ended(_) => None,
        Standing::Live { service, quarantine, .. } => Some((service_state(service), quarantine.is_some())),
    };
    hosted_step::database_state(live, State::Ended, State::Quarantined)
}

fn service_state(service: &Service) -> admin::database_status::State {
    use admin::database_status::State;
    match service {
        Service::Serving { .. } => State::Serving,
        Service::Suspending { .. } => State::Suspending,
        Service::Suspended { .. } => State::Suspended,
        Service::Resuming { .. } => State::Resuming,
    }
}

impl LifecycleApi {
    pub(super) fn new(
        desk: Arc<LifecycleDesk>, pool: Pool, wall: Arc<dyn WallClock>, placement: Arc<dyn rtdb_cell::lifecycle::placement::BirthPlacement>,
        frame_facts: &'static dyn rtdb_frame_evidence::frame_facts::FrameFacts,
    ) -> Arc<Self> {
        let reads = Arc::new(LifecycleReads::new(DeskReads::new(Arc::clone(&desk))));
        Arc::new(Self { desk, reads, pool, wall, placement, frame_facts })
    }

    fn now_millis(&self) -> i64 {
        hosted_step::clamp_wall_millis(self.wall.now().as_millis())
    }

    fn fresh_uuid(&self) -> Result<uuid::Uuid> {
        rtdb_effects::entropy::uuid_from(self.desk.entropy()).map(uuid::Uuid::from_bytes)
            .map_err(|_| rtdb_value::errors::entropy_failed())
    }

    /// The receipt key of an order that its caller cannot retry under a key of its own.
    fn fresh_receipt_key(&self, caller: &CallerScope) -> Result<(i64, ReceiptKey)> {
        let now = self.now_millis();
        Ok((now, ReceiptKey {
            issued_at_millis: now,
            principal: caller.principal().to_owned(),
            key: self.fresh_uuid()?.to_string(),
        }))
    }

    fn receipt_key(&self, caller: &CallerScope, retry_key: &[u8]) -> Reply<(i64, ReceiptKey)> {
        let key = ReceiptKey::issued(caller.principal(), retry_key).map_err(|error| refusal(&error))?;
        Ok((self.now_millis(), key))
    }

    async fn fork_time_lower(&self, caller: &CallerScope) -> Result<i64> {
        match self
            .desk
            .read(
                caller,
                LifecycleReadRequest { pool: self.pool.clone(), read: LifecycleRead::fork_time() },
            )
            .await?
        {
            LifecycleReadAnswer::ForkTime { lo_micros, .. } => Ok(lo_micros),
            _ => Err(Anomaly::from_code(rtdb_cell_registers::errors::READ_ANSWER, "Expected ForkTime answer")),
        }
    }

    pub(super) fn desk(&self) -> &LifecycleDesk { &self.desk }

    pub(super) fn pool(&self) -> &Pool { &self.pool }

    pub(super) fn administrator_realm(&self) -> Result<rtdb_domain::names::CellName> {
        rtdb_domain::names::CellName::try_from(self.desk.cell().as_str().to_owned())
    }

    pub(super) async fn require_current_administrator(&self, actor: &rtdb_domain::tenant::PrincipalIdentity) -> Result<()> {
        self.desk.records().require_current_actor(self.desk.cell(), actor).await
    }

    /// A named account may end its own suspension.
    pub(super) async fn account_acts(&self, actor: &PrincipalIdentity, database: Db) -> Reply<Acts> {
        let realm = self.administrator_realm().map_err(|error| refusal(&error))?;
        let binding = self.desk.records().binding(self.desk.cell(), database).await.map_err(|error| refusal(&error))?;
        let Some(binding) = binding else { return Ok(Acts::Operator) };
        let restricted = matches!(binding.access, rtdb_history::attachment::access::AttachmentAccess::Restricted { .. });
        let member = actor.member_in(&realm).map(|member| binding.access.admits(Some(member)));
        Ok(if hosted_step::acts_as_custodian(restricted, member) { Acts::Custodian } else { Acts::Operator })
    }

    pub(super) async fn database_status(&self, caller: &CallerScope, database: Db) -> Reply<admin::DatabaseStatus> {
        let head = self.reads.desk.suspension(caller, &self.pool, database).await.map_err(|error| refusal(&error))?.ok_or_else(unavailable)?;
        let state = status_state(&head.view().standing);
        let terminal = match &head.view().standing {
            Standing::Ended(rtdb_cell_registers::standing::TerminalDecision::Sealed { successor, capture_digest, evidence_digest, .. }) => {
                Some(self.terminal_status(database, head.view().version, successor, capture_digest, evidence_digest).await?)
            }
            _ => None,
        };
        Ok(admin::DatabaseStatus {
            database_id: database.0.as_bytes().to_vec(), state: state as i32, head_version: Some(head.view().version), terminal,
        })
    }

    async fn terminal_status(
        &self, database: Db, version: u64, successor: &uuid::Uuid, capture_digest: &[u8; 32], evidence_digest: &[u8; 32],
    ) -> Reply<admin::database_status::Terminal> {
        use admin::database_status::Terminal;
        let evidence = match self.desk.records().read_terminal_evidence(self.desk.cell(), database, version).await {
            Err(error) => {
                hosted_step::pending_seal(error.code == rtdb_cell_registers::errors::TERMINAL_EVIDENCE_UNSETTLED, error)
                    .map_err(|error| refusal(&error))?;
                return Ok(Terminal::AwaitingEvidence(true));
            }
            Ok(evidence) => evidence,
        };
        if !hosted_step::terminal_evidence_agrees(
            evidence.database == database, evidence.successor == *successor,
            evidence.capture_digest == *capture_digest, evidence.digest() == *evidence_digest,
        ) {
            return Err(Reason::Internal(Empty {}));
        }
        Ok(Terminal::Sealed(admin::TerminalSeal {
            successor: successor.as_bytes().to_vec(), capture_digest: capture_digest.to_vec(),
            evidence_digest: evidence_digest.to_vec(),
            final_cut: Some(admin::Cut {
                database_id: database.0.as_bytes().to_vec(), position: Some(evidence.cut_version.0),
                time_micros: evidence.cut_time_micros,
            }),
            sealed_batch: evidence.sealed_batch.map(|seal| seal.encode().to_vec()),
            retain_for_seconds: evidence.retain_for, retain_until_micros: evidence.retain_until_micros,
        }))
    }

    /// The scope that serves `database` now.
    pub(super) async fn serving(&self, caller: &CallerScope, database: Db) -> Reply<proto::ServingScope> {
        let head = self.reads.desk.suspension(caller, &self.pool, database).await.map_err(|error| refusal(&error))?.ok_or_else(unavailable)?;
        Ok(placed_scope(ScopeRef { database_id: database, writer_epoch: head.view().writer_epoch }, &self.pool, self.desk.cell()))
    }

    pub(super) async fn create_database(
        &self,
        caller: &CallerScope,
        request: &admin::CreateDatabaseRequest,
        actor: &rtdb_domain::tenant::PrincipalIdentity,
    ) -> Ordered<Done> {
        let before = Refused::before_order;
        let name = DatabaseName::parse(&request.name).map_err(|e| before(refusal(&e)))?;
        let planned = match request.database_id.as_deref() {
            Some(bytes) => chosen_id(bytes).map_err(|e| before(refusal(&e)))?,
            None => Db(self.fresh_uuid().map_err(|e| before(refusal(&e)))?),
        };
        let statement = rtdb_history::lineage::BirthStatement::from_slice(&request.statement).ok_or_else(|| before(refusal(&Anomaly::from_code(
            rtdb_cell_registers::errors::CONFIGURATION, "A database's birth statement is exactly 32 bytes, not all zero",
        ))))?;
        let (_, key) = self.fresh_receipt_key(caller).map_err(|e| before(refusal(&e)))?;
        let req = DatabaseCreate {
            name, database: planned, id_chosen: request.database_id.is_some(), actor: actor.clone(), statement,
        };
        let outcome = self.placement.create_database(&key, req).await.map_err(|error| Refused::open(refusal(&error)))?;
        let made = self.render_outcome(&outcome).await.map_err(|e| Refused::open(refusal(&e)))??;
        let Done::Created(created) = made else { return Err(Refused::open(unavailable())) };
        let record = self.desk.records().named(self.desk.cell(), planned).await.map_err(|e| Refused::open(refusal(&e)))?;
        let reservation = record.and_then(|row| row.value.provisioned).ok_or_else(|| Refused::open(unavailable()))?;
        let owner = rtdb_cell_registers::records::RetryId::new(caller.principal(), key.key.as_bytes());
        creation_reply(created, hosted_step::reservation(reservation.owned_by(&owner), reservation.owner == owner))
    }

    /// Branches a whole database under a name, with the audience and the birth statement of its parent. The parent is
    /// addressed by its id, which stands for its name in the fingerprint of the order.
    pub(super) async fn fork_database(
        &self, caller: &CallerScope, order: crate::protocol::decode::admin::DecodedDatabaseFork,
    ) -> Ordered<Done> {
        let before = Refused::before_order;
        let (now, key) = self.receipt_key(caller, &order.retry_key).map_err(before)?;
        let parent = DatabaseName::parse(&order.parent.to_string()).map_err(|error| before(refusal(&error)))?;
        let request = LifecycleRequest::Fork {
            parent,
            parent_db: order.parent,
            cut_position: order.at,
            child: order.name,
            pool: self.pool.clone(),
            history_window: None,
            planned: order.child,
        };
        match self.desk.admit(caller, &key, now, request).await {
            Ok(outcome) => self.render_outcome(&outcome).await.unwrap_or_else(|error| Err(Refused::open(refusal(&error)))),
            Err(refused) => Err(desk_refusal(&refused)),
        }
    }

    pub(super) async fn delete_database(
        &self,
        caller: &CallerScope,
        db: Db, name: DatabaseName, expected_version: u64,
    ) -> Ordered<Done> {
        let before = Refused::before_order;
        if self.installed(&name, db).await.map_err(before)? != db {
            return Err(before(Reason::Forbidden(Empty {})));
        }
        let basis = DropBasis::Ordered { expected_version };
        let lo_micros = self.fork_time_lower(caller).await.map_err(|e| before(refusal(&e)))?;
        let record = self.desk.drop_record(lo_micros, DropOrigin {
            caller_label: caller.principal().as_bytes().to_vec(), retry: None, scope_epoch: None,
        }, basis, rtdb_cell_registers::records::DropCounters::ordered(false)).map_err(|e| before(refusal(&e)))?;
        let (now, key) = self.fresh_receipt_key(caller).map_err(|e| before(refusal(&e)))?;
        let req = LifecycleRequest::Drop {
            name,
            pool: self.pool.clone(),
            db,
            record,
            scope: DropScope::Ordinary,
        };
        let outcome = self.desk.admit(caller, &key, now, req).await.map_err(|error| Refused::open(refusal(&error)))?;
        self.render_outcome(&outcome).await.unwrap_or_else(|e| Err(Refused::open(refusal(&e))))
    }

    /// The database that `name` serves or served in this pool. `asked` is the database that the caller means. It decides what a
    /// name that belongs to no database is told, because a birth claims its name after its head.
    async fn installed(&self, name: &DatabaseName, asked: Db) -> Reply<Db> {
        match self.desk.records().name_place(self.desk.cell(), name.as_str()).await.map_err(|error| refusal(&error))? {
            NamePlace::Bound { db, route } | NamePlace::Dropped { db, route } =>
                hosted_step::installed_at(route.pool == self.pool, db, route)
                    .map_err(|route| crate::cell::heads::moved(route.pool, route.generation)),
            NamePlace::Moving(_) => Err(unavailable()),
            NamePlace::Unserved { db, head, .. } => Err(self.reads.unserved(db, head, |_| true).await),
            NamePlace::Unrouted => Err(self.reads.unserved(asked, HeadSeen::Unread, |birth| birth.name.as_deref() == Some(name.as_str())).await),
        }
    }

    /// [`LifecycleReads::require_reach`] for an order that keeps a receipt. Disposal deletes the birth record, so a repeat of the
    /// caller's own admitted order is known by its receipt, which then answers it. Once the pool's watermark has passed the
    /// key, that receipt may be gone, so the answer is KeyExpired. Forbidden from here means that the order did nothing under
    /// this key in this pool. A grant that names another database is refused before any receipt is read, because callers can share one
    /// principal. That refusal, and the one of [`super::BoundLifecycle::admit`], tell of the grant alone and say nothing about
    /// an earlier attempt.
    async fn require_reach_or_own_order(
        &self, capability: Option<&DatabaseSession>, actor: Option<&PrincipalIdentity>, database: Db,
        key: &ReceiptKey, order: OwnOrder<'_>,
    ) -> Reply<()> {
        if capability.is_some_and(|capability| !capability.may_cover_database(database.0.into_bytes())) {
            return Err(Reason::Forbidden(Empty {}));
        }
        match self.reads.require_reach(capability, actor, database).await {
            Err(Reason::Forbidden(_)) => self.require_own_order(key, order).await,
            answer => answer,
        }
    }

    /// Admits only a repeat of the caller's own order, which its receipt in this pool holds.
    async fn require_own_order(&self, key: &ReceiptKey, order: OwnOrder<'_>) -> Reply<()> {
        match self.desk.outsider(&self.pool, key, order).await.map_err(|error| refusal(&error))? {
            OutsiderStep::Replay => Ok(()),
            OutsiderStep::Expired => Err(refusal(&rtdb_cell_registers::errors::receipt_expired())),
            OutsiderStep::NeverAdmitted => Err(Reason::Forbidden(Empty {})),
        }
    }

    pub(super) async fn dispatch(
        &self, caller: &CallerScope, creator: Option<&rtdb_domain::tenant::PrincipalIdentity>,
        capability: Option<&rtdb_trust::session::DatabaseSession>, request: Request,
    ) -> Ordered<Done> {
        self.dispatch_as(caller, creator, capability, Acts::of(capability), request).await
    }

    pub(super) async fn dispatch_as(
        &self, caller: &CallerScope, creator: Option<&PrincipalIdentity>, capability: Option<&DatabaseSession>, acts: Acts, request: Request,
    ) -> Ordered<Done> {
        match request {
            Request::Drop(req) => self.dispatch_drop(caller, creator, capability, req).await,
            Request::Restore(req) => self.dispatch_restore(caller, creator, capability, acts, req).await,
            Request::SuspendDatabase(req) => self.dispatch_database_suspend(caller, creator, capability, acts, req).await,
            Request::Suspend(req) => self.dispatch_suspend(caller, creator, capability, acts, req).await,
            Request::Resume(req) => self.dispatch_resume(caller, creator, capability, acts, req).await,
        }
    }

    async fn dispatch_database_suspend(
        &self, caller: &CallerScope, creator: Option<&PrincipalIdentity>, capability: Option<&DatabaseSession>,
        acts: Acts, request: super::DecodedDatabaseSuspend,
    ) -> Ordered<Done> {
        let req = hosted_step::database_suspension(capability.is_some(), request)
            .ok_or_else(|| Refused::before_order(Reason::Forbidden(Empty {})))?;
        let (now, key) = self.receipt_key(caller, &req.retry_key).map_err(Refused::before_order)?;
        self.require_reach_or_own_order(capability, creator, req.database, &key, OwnOrder::SuspendDatabase(req.database))
            .await.map_err(Refused::before_order)?;
        let result = self.desk.suspend_database(caller, &self.pool, req.database, req.retry_key.to_vec(), sender(caller, acts), now).await;
        let outcome = result.as_ref().map_err(desk_refusal)?;
        self.render_outcome(outcome).await.map_err(|error| Refused::open(refusal(&error)))?
    }

    async fn dispatch_drop(
        &self, caller: &CallerScope, creator: Option<&PrincipalIdentity>, capability: Option<&DatabaseSession>,
        req: super::DecodedDrop,
    ) -> Ordered<Done> {
        let before = Refused::before_order;
        let (now, key) = self.receipt_key(caller, &req.retry_key).map_err(before)?;
        let database = req.scope.database_id;
        self.require_reach_or_own_order(capability, creator, database, &key, OwnOrder::Drop(database)).await.map_err(before)?;
        match self.desk.admit_scoped_drop(
            caller, &key, now, self.pool.clone(), database,
            req.scope.writer_epoch, req.caller_label.to_vec(), req.expected_version, req.owed_counters_abandoned,
        ).await {
            Ok(outcome) => self.render_outcome(&outcome).await.unwrap_or_else(|e| Err(Refused::open(refusal(&e)))),
            Err(refused) => Err(desk_refusal(&refused)),
        }
    }

    async fn dispatch_restore(
        &self, caller: &CallerScope, creator: Option<&PrincipalIdentity>, capability: Option<&DatabaseSession>,
        acts: Acts, req: super::DecodedRestore,
    ) -> Ordered<Done> {
        let before = Refused::before_order;
        let mode = req.mode.ok_or_else(|| before(Reason::Unsupported(Unsupported { feature: "mode".into() })))?;
        let (now, key) = self.receipt_key(caller, &req.retry_key).map_err(before)?;
        let cell_req = LifecycleRequest::Restore {
            name: None,
            pool: self.pool.clone(),
            db: req.scope.database_id,
            target: req.target,
            statement: req.statement,
            sender: sender(caller, acts),
        };
        self.require_reach_or_own_order(capability, creator, req.scope.database_id, &key, OwnOrder::Request(&cell_req)).await.map_err(before)?;
        if mode == proto::LifecycleMode::ReplayOnly {
            let replay = self.desk.replay_restore(caller, &key, &cell_req).await.map_err(|error| replay_refusal(&error))?;
            let outcome = hosted_step::replayed_restore(replay, Refused::settled(Reason::NoDecision(Empty {})))?;
            return self.render_outcome(&outcome).await.map_err(|e| Refused::open(refusal(&e)))?;
        }
        match self.desk.admit(caller, &key, now, cell_req).await {
            Ok(outcome) => self.render_outcome(&outcome).await.map_err(|e| Refused::open(refusal(&e)))?,
            Err(refused) => Err(desk_refusal(&refused)),
        }
    }

    async fn dispatch_suspend(
        &self, caller: &CallerScope, creator: Option<&PrincipalIdentity>, capability: Option<&DatabaseSession>,
        acts: Acts, req: super::DecodedSuspend,
    ) -> Ordered<Done> {
        let before = Refused::before_order;
        let scope = req.scope;
        let identity = SuspensionId {
            database_id: scope.database_id.0,
            writer_epoch: scope.writer_epoch,
            retry_key: req.retry_key.to_vec(),
            began_by: sender(caller, acts),
        };
        let (now, key) = self.receipt_key(caller, &req.retry_key).map_err(before)?;
        let cell_req = LifecycleRequest::Suspend { pool: self.pool.clone(), db: scope.database_id, identity };
        self.require_reach_or_own_order(capability, creator, scope.database_id, &key, OwnOrder::Request(&cell_req)).await.map_err(before)?;
        match self.desk.admit(caller, &key, now, cell_req).await {
            Ok(outcome) => self.render_outcome(&outcome).await.unwrap_or_else(|e| Err(Refused::open(refusal(&e)))),
            Err(refused) => Err(desk_refusal(&refused)),
        }
    }

    async fn dispatch_resume(
        &self, caller: &CallerScope, creator: Option<&PrincipalIdentity>, capability: Option<&DatabaseSession>,
        acts: Acts, req: super::DecodedResume,
    ) -> Ordered<Done> {
        let before = Refused::before_order;
        let scope = req.scope;
        let (now, key) = self.receipt_key(caller, &req.retry_key).map_err(before)?;
        let cell_req = LifecycleRequest::Resume {
            pool: self.pool.clone(),
            db: scope.database_id,
            suspension: ResumeTarget {
                writer_epoch: scope.writer_epoch,
                retry_key: req.suspension_retry_key.to_vec(),
                by: sender(caller, acts),
            },
            expected_cut: req.expected,
            retry_key: req.retry_key.to_vec(),
        };
        self.require_reach_or_own_order(capability, creator, scope.database_id, &key, OwnOrder::Request(&cell_req)).await.map_err(before)?;
        match self.desk.admit(caller, &key, now, cell_req).await {
            Ok(outcome) => self.render_outcome(&outcome).await.unwrap_or_else(|e| Err(Refused::open(refusal(&e)))),
            Err(refused) => Err(desk_refusal(&refused)),
        }
    }

    /// The seed that the birth record of `db` holds. It never leaves this node.
    async fn birth_seed(&self, db: Db) -> Result<Option<rtdb_history::lineage::AudienceSeed>> {
        Ok(self.desk.records().named(self.desk.cell(), db).await?.and_then(|named| named.value.audience_seed))
    }

    /// The salt for the receipt of an order that is decided. The receipt is told also where the salt cannot be read. It then
    /// has none, and `ServingScope` tells it.
    async fn receipt_salt(&self, db: Db) -> Option<Bytes> {
        match self.birth_seed(db).await {
            Ok(seed) => seed.map(|seed| salt_wire(seed.salt())),
            Err(error) => {
                tracing::warn!(database = %db, code = error.code.name, "the receipt of a birth is told without the salt of its audience");
                None
            }
        }
    }

    async fn render_restored_cut(
        &self,
        database: Db,
        receipt: &rtdb_cell_registers::records::RestoreReceipt,
        cut: &rtdb_cell_registers::records::RestoredCut,
    ) -> Result<(proto::ChangesRestored, proto::RestoreCutEvidence, proto::RestoreMarkerEvidence)> {
        let opening = RestoredRecordOpening::decode(&cut.sealed_restore)?;
        let marker = frame_cut_evidence(&packet(&cut.marker.sealed)?, opening.fields.marker_position)?;
        let (proof, exact_frame) = self.restore_cut_proof(receipt, cut).await?;
        Ok((
            carried::restored_message(RestoredForm { cap: cut.mark.cap.0, at: cut.mark.at.0, cap_time: cut.mark.cap_time_micros }),
            proto::RestoreCutEvidence {
                surviving_cut: Some(proto::Cut { database_id: wire(database), position: Some(cut.mark.cap.0), time_micros: cut.mark.cap_time_micros }),
                source_through: cut.source_through.0,
                source_root: Bytes::copy_from_slice(&cut.source_root),
                proof: Some(proof),
                exact_frame,
            },
            proto::RestoreMarkerEvidence {
                cut: Some(proto::Cut { database_id: wire(database), position: Some(cut.mark.at.0), time_micros: cut.mark.cap_time_micros }),
                exact: Some(marker),
                opening: Some(seal_evidence::restored_record_opening(&wire(database), &opening)?),
            },
        ))
    }

    async fn render_restored_outcome(
        &self, database: Db, receipt: Option<&rtdb_cell_registers::records::RestoreReceipt>,
    ) -> Result<Done> {
        let receipt = receipt
            .ok_or_else(|| Anomaly::from_code(crate::protocol::errors::RESTORE_RECEIPT, "A restore answered no receipt"))?;
        let (restored, cut_evidence, marker_evidence) = match &receipt.restored {
            Some(cut) => {
                let (r, c, m) = self.render_restored_cut(database, receipt, cut).await?;
                (Some(r), Some(c), Some(m))
            }
            None => (None, None, None),
        };
        Ok(Done::Restored(proto::RestoreDone {
            restored, cut_evidence, marker_evidence,
            predecessor: Some(scope_proto(&receipt.predecessor)),
            successor: Some(scope_proto(&receipt.successor)),
        }))
    }

    async fn render_created_outcome(
        &self, database: Db, writer_epoch: u64, pool: &Pool, birth_bytes: &[u8], cell: &Cell,
    ) -> Result<Done> {
        let scope = ServingScope { r#ref: ScopeRef { database_id: database, writer_epoch }, pool: pool.clone(), cell: cell.clone() };
        let birth = if !hosted_step::created_has_birth_bytes(birth_bytes.len()) {
            None
        } else {
            Some(seal_evidence::birth_evidence(&packet(birth_bytes)?)?)
        };
        let audience_salt = if hosted_step::created_reads_receipt_salt(birth.is_some()) { self.receipt_salt(database).await } else { None };
        Ok(Done::Created(proto::Created { database_id: wire(database), scope: Some(scope_proto(&scope)), audience_salt, birth }))
    }

    async fn render_outcome(&self, outcome: &LifecycleOutcome) -> Result<Ordered<Done>> {
        let cell = self.desk.cell();
        Ok(Ok(match outcome {
            LifecycleOutcome::Created { database, writer_epoch, pool, birth_bytes } =>
                self.render_created_outcome(*database, *writer_epoch, pool, birth_bytes, cell).await?,
            LifecycleOutcome::Forked { child, birth_bytes, .. } => {
                let birth = seal_evidence::fork_birth(&packet(birth_bytes)?)?;
                let proof = proto::BirthEvidence { birth: Some(proto::birth_evidence::Birth::Forked(birth)) }.encode_to_vec();
                Done::Forked(*child, proof)
            }
            other => return self.render_existing_outcome(other).await,
        }))
    }

    async fn render_existing_outcome(&self, outcome: &LifecycleOutcome) -> Result<Ordered<Done>> {
        Ok(Ok(match outcome {
            LifecycleOutcome::Dropped { database, record, .. } => {
                Done::Dropped(proto::Dropped {
                    database_id: wire(*database),
                    unreadable_by_micros: Some(record.unreadable_by_micros),
                    caller_label: Some(Bytes::copy_from_slice(&record.origin.caller_label)),
                    owner_counters_lost: record.counters.lost,
                })
            }
            LifecycleOutcome::Restored { database, receipt, .. } =>
                self.render_restored_outcome(*database, receipt.as_deref()).await?,
            other => return self.render_suspension_outcome(other),
        }))
    }

    fn render_suspension_outcome(&self, outcome: &LifecycleOutcome) -> Result<Ordered<Done>> {
        let cell = self.desk.cell();
        Ok(Ok(match outcome {
            LifecycleOutcome::Suspended { identity, cut, sealed } =>
                Done::Suspended(render_suspension_receipt(identity, cut, sealed.as_ref(), &self.pool, cell)?),
            LifecycleOutcome::Resumed { identity, successor_epoch, evidence } =>
                render_resumed_outcome(identity, *successor_epoch, evidence, cell)?,
            other => return Ok(Err(render_refused_outcome(other))),
        }))
    }

    async fn restore_imported_birth(
        &self, receipt: &rtdb_cell_registers::records::RestoreReceipt, birth: &CommittedPacket,
        fork: rtdb_history::lineage::ForkedBirth,
    ) -> Result<proto::restore_cut_evidence::Proof> {
        let imports = rtdb_cell::lifecycle::region_recovery::installer::RegionImports::new(
            self.desk.records().store().clone(), self.desk.cell().as_str().to_owned(),
        );
        let log = seal_evidence::committed_frame(birth, BIRTH)?.genesis.log_ref;
        let place = seal_evidence::birth_opening(birth)?.header.coordinates()?.place();
        let cap_matches = hosted_step::import_cap(receipt.restored.as_ref().zip(fork.point()).map(|(cut, point)| {
            (point.cut.basis.version() == cut.mark.cap, point.time_micros() == cut.mark.cap_time_micros)
        }));
        let valid = hosted_step::restore_import_valid(
            fork.child().uuid() == receipt.successor.r#ref.database_id.0,
            log.cluster.as_str() == self.desk.cell().as_str(),
            cap_matches,
            fork.open_import(BIRTH.0, place).is_some(),
        );
        if !valid {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::READ_ANSWER,
                "The imported opening does not belong to this restore"));
        }
        let proof = imports.restore_birth(fork, log.owner.group.as_str()).await?;
        Ok(proto::restore_cut_evidence::Proof::DeclaredLossBirth(
            rtdb_adapter_api::evidence::recovery_certificate::encode_birth(&proof),
        ))
    }

    /// What proves the surviving cut, and the frame that made it where a frame of this database did.
    async fn restore_cut_proof(
        &self, receipt: &rtdb_cell_registers::records::RestoreReceipt, cut: &rtdb_cell_registers::records::RestoredCut,
    ) -> Result<(proto::restore_cut_evidence::Proof, Option<proto::FrameEvidence>)> {
        use proto::restore_cut_evidence::Proof;
        use rtdb_history::lineage::restore::RestoreCutProof;

        let birth = match &cut.proof {
            RestoreCutProof::Genesis => return Ok((Proof::Exact(genesis_cut_evidence()), None)),
            RestoreCutProof::Exact(exact) => {
                let source = packet(&exact.seal.sealed)?;
                let at = seal_evidence::frame_of_version(&source, cut.mark.cap).ok_or_else(|| Anomaly::from_code(
                    rtdb_cell_registers::errors::READ_ANSWER, "The packet of a restore holds no frame of its surviving cut",
                ))?;
                let mut evidence = frame_cut_evidence(&source, at)?;
                let frame = evidence.frame.take();
                return Ok((Proof::Exact(evidence), frame));
            }
            RestoreCutProof::ForkBirth(bytes) => packet(bytes)?,
            RestoreCutProof::DeclaredLoss => packet(&self.desk.restore_loss_birth(receipt).await?)?,
        };
        if let Some(fork) = seal_evidence::birth_of(&birth)?.forked() && fork.imported_root().is_some() {
            return Ok((self.restore_imported_birth(receipt, &birth, fork).await?, None));
        }
        Ok((Proof::ForkBirth(seal_evidence::fork_birth(&birth)?), None))
    }

}

fn creation_reply(created: proto::Created, ownership: hosted_step::Reservation) -> Ordered<Done> {
    use hosted_step::Reservation;
    match ownership {
        Reservation::Created => Ok(Done::Created(created)),
        Reservation::AlreadyBorn => Ok(Done::AlreadyBorn(created)),
        Reservation::Unavailable => Err(Refused::open(unavailable())),
    }
}

fn packet(bytes: &[u8]) -> Result<CommittedPacket> {
    CommittedPacket::decode(Bytes::copy_from_slice(bytes)).map_err(StorageRefusal::anomaly)
}

fn render_refused_outcome(outcome: &LifecycleOutcome) -> Refused {
    match outcome {
        LifecycleOutcome::Refused { code, message } => {
            let kind = rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::Conflict);
            let recorded = Anomaly::from_code(kind.code(), message.clone()).with_context("recorded-code", code.clone().into());
            Refused::settled(refusal(&recorded))
        }
        _ => Refused::open(unavailable()),
    }
}

fn render_resumed_outcome(
    identity: &SuspensionId, successor_epoch: u64,
    evidence: &rtdb_cell_registers::records::ResumeEvidence, cell: &Cell,
) -> Result<Done> {
    let db = Db(identity.database_id);
    let suspension = render_suspension_receipt(
        identity, &evidence.suspension, evidence.fence_sealed.as_ref(), &evidence.pool, cell,
    )?;
    let resumed = kept_evidence(evidence.sealed.as_ref(), &evidence.cut)?;
    Ok(Done::Resumed(proto::ResumptionReceipt {
        suspension: Some(suspension),
        successor: Some(placed_scope(ScopeRef { database_id: db, writer_epoch: successor_epoch }, &evidence.pool, cell)),
        retry_key: Bytes::copy_from_slice(&evidence.retry_key),
        resumed_cut: Some(told_cut(db, &evidence.cut)),
        sealed: resumed.sealed,
        resumed_frame: resumed.frame,
    }))
}

fn told_cut(db: Db, cut: &SuspensionCut) -> proto::Cut {
    let told = cut.told();
    proto::Cut { database_id: wire(db), position: Some(told.position), time_micros: told.time_micros }
}

/// The evidence of the frame at `cut`, which `kept` ends at. A log that holds nothing has only its genesis.
fn kept_evidence(kept: Option<&CommittedPacket>, cut: &SuspensionCut) -> Result<proto::ReadCutEvidence> {
    match kept {
        Some(packet) => frame_cut_evidence(packet, Lsn(cut.head_position)),
        None if hosted_step::suspension_anchor_is_genesis(cut.head_position) => Ok(genesis_cut_evidence()),
        None => Err(Anomaly::from_code(rtdb_cell_registers::errors::READ_ANSWER, "The receipt of a cut has no packet of it")),
    }
}

pub(super) fn render_suspension_receipt(
    identity: &SuspensionId, cut: &SuspensionCut, kept: Option<&CommittedPacket>, pool: &Pool, cell: &Cell,
) -> Result<proto::SuspensionReceipt> {
    let db = Db(identity.database_id);
    let mut evidence = kept_evidence(kept, cut)?;
    let sealed = evidence.sealed.take();
    Ok(proto::SuspensionReceipt {
        scope: Some(placed_scope(ScopeRef { database_id: db, writer_epoch: identity.writer_epoch }, pool, cell)),
        retry_key: Bytes::copy_from_slice(&identity.retry_key),
        fence_cut: Some(told_cut(db, cut)),
        fence_head_version: cut.head_version,
        cut_evidence: Some(evidence),
        sealed,
    })
}

fn chosen_id(bytes: &[u8]) -> Result<Db> {
    uuid::Uuid::from_slice(bytes)
        .ok()
        .filter(|id| !id.is_nil())
        .map(Db)
        .ok_or_else(|| Anomaly::from_code(crate::protocol::errors::DATABASE_ID, "A database id is 16 nonzero bytes"))
}

fn salt_wire(salt: rtdb_history::lineage::AudienceSalt) -> Bytes { Bytes::copy_from_slice(&salt.bytes()) }

pub(super) fn wire(db: Db) -> Bytes {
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
