//! Translates hosted lifecycle proto requests into [`LifecycleRequest`] / [`LifecycleRead`]
//! for [`LifecycleDesk`] and renders [`LifecycleOutcome`] / [`LifecycleReadAnswer`] into proto
//! replies (Pass C §3.5, I09-48).

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use rtdb_cell::lifecycle::placed_caller::CallerProof;
use rtdb_cell::lifecycle::placement::DatabaseCreate;
use rtdb_cell::lifecycle::desk::{
    CallerScope, DeskReads, DropScope, ForkEntry, ForkResolution, ForkState, ForksView, LifecycleDesk, LifecycleRead, LifecycleReadAnswer, LifecycleReadRequest,
    LifecycleRequest, OrderRefused, OutsiderStep, OwnOrder, SealedView, TerminalReplay,
};
use rtdb_cell_records::gone_answer::HeadSeen;
use rtdb_cell_registers::name::DatabaseName;
use rtdb_cell_registers::records::fork_step::{ForkEnd, ForkShown, OverFork, over_fork};
use rtdb_cell_registers::standing::ReceiptKey;
use rtdb_cell_registers::records::{
    Cell, DatabaseEnd, Db, DiscardedBirth, DropBasis, DropOrigin, ForkDiscard, DropStatement,
    ForkDiscardFence, ForkDiscardTarget, ForkSource, LifecycleOutcome, NamePlace, Pool, ScopeRef,
    ServingScope, SplitChildRefusal, TerminalSealEvidenceRecord,
};
use rtdb_cell_registers::standing::{KeptSeal, ResumeTarget, Service, Standing, SuspensionCut, SuspensionId, SuspensionParty};
use logkeeper_effects::WallClock;
use rtdb_domain::tenant::TenantSelector;
use rtdb_history::disposal::Custody;
use rtdb_history::lineage::{AdmittedDigest, BirthStatement};
use rtdb_log::physical::Replication;
use rtdb_log::sealed_frame::{FrameProof, SealedBirth};
use rtdb_log::terminal_register::TerminalSource;
use rtdb_trust::{capability::Coverage, trust_roots::AdmittedCapability};
use rtdb_wire::admin::v1 as admin;
use rtdb_value::coord::{TerminalCut, Version};
use rtdb_value::error::{Anomaly, ConflictKind, ForbiddenKind, Kind, NotFoundKind, OutcomeEffect, Result};

use rtdb_adapter_api::carried::{self, RestoredForm};
use super::{Done, ForkedChild, Ordered, Publication, Request, custody_seal, hosted_step, reads::{LifecycleReads, reaches_born}};
use super::reach_step::{BirthTold, Wants, birth_told, split_goes_on};
use super::verb_step::{Gate, Verb};
use super::suspension_step::{MoreForks, ScopeAnswer, Stands, more_forks, scope_answer};
use crate::protocol::proto::refusal::{GoneCause, Reason, Unsupported};
use crate::protocol::proto::{self, Empty};
use crate::protocol::{Outcome as Reply, SuspensionRead, lifecycle::{refusal, unavailable}, status::Refused};

/// The original fork coordinates and requested terms carried through one desk replay.
struct ForkReplay {
    key: ReceiptKey,
    parent_db: Db,
    child: Db,
    recorded: Option<ForkSource>,
    statement: Option<BirthStatement>,
    audience: Option<AdmittedDigest>,
}

pub(super) struct LifecycleApi {
    desk: Arc<LifecycleDesk>,
    pub(super) reads: Arc<LifecycleReads>,
    pool: Pool,
    wall: Arc<dyn WallClock>,
    placement: Arc<dyn rtdb_cell::lifecycle::placement::BirthPlacement>,

    pub(super) frame_facts: &'static dyn rtdb_frame_evidence::frame_facts::FrameFacts,
    pub(super) replication: Replication,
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
    fn of(capability: Option<&AdmittedCapability>) -> Self {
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

/// What Control verifies the caller by. An account proved itself to this node alone, so it can order no birth and no attach.
fn caller_proof(capability: Option<&AdmittedCapability>, creator: Option<&TenantSelector>) -> Ordered<CallerProof> {
    // An account has a principal of its own, under which no birth and no attach was ever recorded.
    let capability = capability.ok_or_else(|| Refused::settled(Reason::LifecycleCapabilityRequired(Empty {})))?;
    Ok(CallerProof {
        actor: creator.cloned().ok_or_else(|| Refused::before_order(Reason::Forbidden(Empty {})))?,
        subject_key: capability.subject_key(),
        signed_chain: capability.signed_chain().to_vec(),
    })
}

/// The refusal of an order that this node brought to Control. One Control's refusal of the caller does not say what an earlier
/// one that did not answer has done.
fn placement_refusal(error: &Anomaly) -> Reason {
    let reason = refusal(error);
    let is_auth_or_no_pool = matches!(reason, Reason::Forbidden(_) | Reason::Unauthorized(_) | Reason::NoBirthPool(_));
    if hosted_step::placement_refusal_masked(is_auth_or_no_pool, error.prior_use_unknown()) {
        unavailable()
    } else {
        reason
    }
}

/// The refusal of an order by the desk.
fn desk_refusal(refused: &OrderRefused) -> Refused { Refused::of(refusal(refused), refused) }

/// The refusal of a terminal seal at `asked` by the desk. A cut that the database inherited is told with the version that it was
/// born at. No order can end the database at such a cut, and one at the head that stands can.
fn seal_refusal(db: Db, asked: TerminalCut, refused: &OrderRefused) -> Refused {
    if let Some(rejection) = SplitChildRefusal::from_anomaly(refused) {
        use proto::refusal::{SplitChildRejected, split_child_rejected::Cause};
        let (child, cause) = match rejection {
            SplitChildRefusal::NotReserved(child) => (child, Cause::NotReserved),
            SplitChildRefusal::WrongCut(child) => (child, Cause::WrongCut),
            SplitChildRefusal::WrongFilter(child) => (child, Cause::WrongFilter),
        };
        return Refused::of(Reason::SplitChildRejected(SplitChildRejected {
            child_database_id: wire(child), cause: cause.into(),
        }), refused);
    }
    let inherited = refused.context.get(rtdb_database::serving::INHERITED_THROUGH).and_then(|through| through.as_u64());
    let is_unsealable = refused.is(&Kind::NotFound(NotFoundKind::CutUnsealable));
    if hosted_step::seal_refusal_is_inherited(inherited.is_some(), is_unsealable) && let Some(through) = inherited {
        let cut = proto::Cut { database_id: wire(db), position: Some(asked.position), time_micros: asked.time_micros };
        Refused::of(Reason::CutUnsealable(proto::refusal::CutUnsealable { cut: Some(cut), inherited_through: Some(through) }), refused)
    } else {
        desk_refusal(refused)
    }
}

/// The refusal of a question about an order. The question changed nothing, and its answer is what the head and the receipts say.
fn replay_refusal(error: &Anomaly) -> Refused {
    if hosted_step::replay_refusal_is_settled(error.effect() == OutcomeEffect::NotApplied) {
        Refused::replayed(refusal(error))
    } else {
        Refused::open(refusal(error))
    }
}

impl LifecycleApi {
    pub(super) fn new(
        desk: Arc<LifecycleDesk>, pool: Pool, wall: Arc<dyn WallClock>, placement: Arc<dyn rtdb_cell::lifecycle::placement::BirthPlacement>,
        frame_facts: &'static dyn rtdb_frame_evidence::frame_facts::FrameFacts,
    ) -> Arc<Self> {
        Self::with_replication(desk, pool, wall, placement, frame_facts, Replication::Standard)
    }

    pub(super) fn with_replication(
        desk: Arc<LifecycleDesk>, pool: Pool, wall: Arc<dyn WallClock>, placement: Arc<dyn rtdb_cell::lifecycle::placement::BirthPlacement>,
        frame_facts: &'static dyn rtdb_frame_evidence::frame_facts::FrameFacts,
        replication: Replication,
    ) -> Arc<Self> {
        let reads = Arc::new(LifecycleReads::new(DeskReads::new(Arc::clone(&desk)), pool.clone(), replication));
        Arc::new(Self { desk, reads, pool, wall, placement, frame_facts, replication })
    }


    fn now_millis(&self) -> i64 {
        hosted_step::clamp_wall_millis(self.wall.now().as_millis())
    }

    /// The receipt key of an order that its caller cannot retry under a key of its own.
    fn fresh_receipt_key(&self, caller: &CallerScope) -> (i64, ReceiptKey) {
        let now = self.now_millis();
        (now, ReceiptKey {
            issued_at_millis: now,
            principal: caller.principal().to_owned(),
            key: uuid::Uuid::from_bytes(rtdb_effects::entropy::random_uuid_bytes()).to_string(),
        })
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

    pub(super) async fn require_current_administrator(&self, actor: &rtdb_domain::tenant::TenantSelector) -> Result<()> {
        self.desk.records().require_current_actor(self.desk.cell(), actor).await
    }

    /// For whom a configured account restores `database`. An account that the birth names is the custodian of what it made. Any
    /// other one acts for the cell, which restores no managed database.
    pub(super) async fn account_acts(&self, actor: &TenantSelector, database: Db) -> Reply<Acts> {
        let realm = self.administrator_realm().map_err(|error| refusal(&error))?;
        let binding = self.desk.records().binding(self.desk.cell(), database).await.map_err(|error| refusal(&error))?;
        let Some(binding) = binding else { return Ok(Acts::Operator) };
        let named = matches!(binding.access, rtdb_attachment::access::AttachmentAccess::Restricted { .. })
            && actor.member_in(&realm).is_some_and(|member| binding.access.admits(Some(member)));
        match (named, binding.birth.custody) {
            (true, _) => Ok(Acts::Custodian),
            (false, Custody::Standalone) => Ok(Acts::Operator),
            (false, Custody::Managed) => Err(Reason::Forbidden(Empty {})),
        }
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
        actor: &rtdb_domain::tenant::TenantSelector,
    ) -> Ordered<Done> {
        let before = Refused::before_order;
        let name = DatabaseName::parse(&request.name).map_err(|e| before(refusal(&e)))?;
        let planned = match request.database_id.as_deref() {
            Some(bytes) => chosen_id(bytes).map_err(|e| before(refusal(&e)))?,
            None => Db(uuid::Uuid::from_bytes(rtdb_effects::entropy::random_uuid_bytes())),
        };
        let statement = rtdb_history::lineage::BirthStatement::from_slice(&request.statement).ok_or_else(|| before(refusal(&Anomaly::from_code(
            rtdb_cell_registers::errors::CONFIGURATION, "A database's birth statement is exactly 32 bytes, not all zero",
        ))))?;
        let (_, key) = self.fresh_receipt_key(caller);
        let req = DatabaseCreate {
            name, database: planned, id_chosen: request.database_id.is_some(), actor: actor.clone(), statement,
        };
        match self.placement.create_database(&key, req).await {
            Ok(outcome) => self.render_outcome(&outcome).await.unwrap_or_else(|e| Err(Refused::open(refusal(&e)))),
            Err(error) => Err(Refused::open(refusal(&error))),
        }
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
            custody_edep: None,
            parent,
            parent_db: order.parent,
            cut_position: order.at,
            filter: None,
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
        request: &admin::DeleteDatabaseRequest,
        statement: DropStatement,
    ) -> Ordered<Done> {
        let before = Refused::before_order;
        let name = DatabaseName::parse(&request.name).map_err(|e| before(refusal(&e)))?;
        let db = self.installed(&name, statement.dropped).await.map_err(before)?;
        let basis = DropBasis::ordered(statement, db).map_err(|e| before(refusal(&e)))?;
        if request.cascade_forks {
            self.desk.require_family_here(&self.pool, db).await.map_err(|e| before(refusal(&e)))?;
        }
        let lo_micros = self.fork_time_lower(caller).await.map_err(|e| before(refusal(&e)))?;
        let record = self.desk.drop_record(lo_micros, DropOrigin {
            caller_label: caller.principal().as_bytes().to_vec(), retry: None, scope_epoch: Some(request.writer_epoch), cascade_forks: request.cascade_forks,
        }, basis, rtdb_cell_registers::records::DropCounters::ordered(request.owed_counters_abandoned)).map_err(|e| before(refusal(&e)))?;
        let (now, key) = self.fresh_receipt_key(caller);
        let req = LifecycleRequest::Drop {
            name,
            pool: self.pool.clone(),
            db,
            record,
            scope: DropScope::Ordinary,
            lost: None,
        };
        let outcome = self.desk.admit(caller, &key, now, req).await.map_err(|error| Refused::open(refusal(&error)))?;
        // The first Drop of a database decides, so a repeat that asks for less or for more changes nothing about the forks.
        if let LifecycleOutcome::Dropped { database, record, .. } = &outcome {
            self.desk.end_family(&self.pool, *database, record).await.map_err(|error| Refused::open(refusal(&error)))?;
            if request.cascade_forks && !record.origin.cascade_forks {
                return Err(Refused::open(refusal(&rtdb_cell::lifecycle::family::dropped_alone(db))));
            }
        }
        self.render_outcome(&outcome).await.unwrap_or_else(|e| Err(Refused::open(refusal(&e))))
    }

    /// The database that `name` serves or served in this pool. `asked` is the database that the caller means. It decides what a
    /// name that belongs to no database is told, because a birth claims its name after its head.
    async fn installed(&self, name: &DatabaseName, asked: Db) -> Reply<Db> {
        match self.desk.records().name_place(self.desk.cell(), name.as_str()).await.map_err(|error| refusal(&error))? {
            NamePlace::Bound { db, route } | NamePlace::Dropped { db, route } if route.pool == self.pool => Ok(db),
            NamePlace::Bound { route, .. } | NamePlace::Dropped { route, .. } => Err(crate::cell::heads::moved(route.pool, route.generation)),
            NamePlace::Moving(_) => Err(unavailable()),
            NamePlace::Unserved { db, head, .. } => Err(self.reads.unserved(db, head, |_| true).await),
            NamePlace::Unrouted => Err(self.reads.unserved(asked, HeadSeen::Unread, |birth| birth.name.as_deref() == Some(name.as_str())).await),
        }
    }

    /// Whether a grant that only copies may copy `parent`. False when disposal has deleted what says so: the birth record or the
    /// route.
    pub(super) async fn authorize_copy_parent(
        &self, capability: &AdmittedCapability, actor: &TenantSelector, parent: Db,
    ) -> Reply<bool> {
        let denied = || Reason::Forbidden(Empty {});
        let (cell, records) = (self.desk.cell(), self.desk.records());
        let Some(binding) = records.binding(cell, parent).await.map_err(|error| refusal(&error))? else { return Ok(false) };
        let reaches = reaches_born(Some(capability), Some(actor), parent, Some(&binding), Wants::Source);
        let route = records.read_route(cell, parent).await.map_err(|error| refusal(&error))?;
        let same_pool = route.as_ref().is_some_and(|r| r.value.pool == self.pool);
        match hosted_step::copy_parent_route_admitted(reaches, route.is_some(), same_pool) {
            hosted_step::CopyParentRoute::Forbidden => return Err(denied()),
            hosted_step::CopyParentRoute::MissingRoute => return Ok(false),
            hosted_step::CopyParentRoute::Admitted => {}
        }
        capability.authorize_copy_export(self.pool.as_str(), parent.0.into_bytes(), &binding.birth.feed_key,
            binding.access.explicit_ceilings(), actor.clone(), self.wall.now()).map_err(|_| denied())?;
        Ok(true)
    }

    /// Refuses a fork, and the discard of one, to a grant that only copies and may not copy `parent`. Once disposal has deleted
    /// the records of `parent`, only a repeat of the caller's own order passes, as in [`Self::require_reach_or_own_order`].
    /// A fresh Attach names no parent, so only Control asks for its parent.
    async fn require_copy_parent(
        &self, verb: Verb, capability: Option<&AdmittedCapability>, actor: Option<&TenantSelector>, parent: Db,
        key: &ReceiptKey, order: OwnOrder<'_>,
    ) -> Reply<()> {
        let Gate::AtParent = super::admit(verb, capability, self.wall.as_ref())? else { return Ok(()) };
        let (Some(capability), Some(actor)) = (capability, actor) else { return Err(Reason::Forbidden(Empty {})) };
        if !capability.may_cover_database(parent.0.into_bytes()) { return Err(Reason::Forbidden(Empty {})); }
        if self.authorize_copy_parent(capability, actor, parent).await? { return Ok(()); }
        self.require_own_order(key, order).await
    }

    /// [`LifecycleReads::require_reach`] for an order that keeps a receipt. Disposal deletes the birth record, so a repeat of the
    /// caller's own admitted order is known by its receipt, which then answers it. Once the pool's watermark has passed the
    /// key, that receipt may be gone, so the answer is KeyExpired. Forbidden from here means that the order did nothing under
    /// this key in this pool. A grant that names another database is refused before any receipt is read, because callers can share one
    /// principal. That refusal, and the one of [`super::BoundLifecycle::admit`], tell of the grant alone and say nothing about
    /// an earlier attempt.
    async fn require_reach_or_own_order(
        &self, capability: Option<&AdmittedCapability>, actor: Option<&TenantSelector>, database: Db,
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

    /// Refuses the birth of a database that the grant does not cover. A grant over one database names the id and the birth key
    /// of the one that may be born, so its holder chooses neither. This tells of the grant alone and says nothing about an
    /// earlier attempt.
    fn require_own_birth(capability: Option<&AdmittedCapability>, database: Db, feed_key: &[u8]) -> Reply<()> {
        let birth_key = rtdb_log::feed_key::at_birth(feed_key, database.0);
        match capability {
            Some(capability) if !capability.covers_database(database.0.into_bytes(), &birth_key) => Err(Reason::Forbidden(Empty {})),
            _ => Ok(()),
        }
    }

    /// The refusal of a birth under `database`. That another birth holds the id, or that a database ended under it, is told
    /// only to a caller that reaches that database. Any other hosted caller gets the same `Forbidden` as for a grant that lets it create nothing.
    async fn refused_birth(
        &self, capability: Option<&AdmittedCapability>, actor: Option<&TenantSelector>, database: Db, refused: &OrderRefused,
    ) -> Refused {
        let holder = if hosted_step::refused_birth_needs_reach(refused.is(&Kind::Forbidden(ForbiddenKind::IdTaken))) {
            Some(self.reads.require_reach(capability, actor, database).await)
        } else {
            None
        };
        match (birth_told(holder.as_ref().map(|reached| reached.is_ok())), holder) {
            (BirthTold::IdTaken, _) => Refused::of(Reason::DatabaseIdTaken(Empty {}), refused),
            // It says no more than the refusal of the grant does.
            (BirthTold::Unreached, Some(Err(reason))) => Refused::open(reason),
            (BirthTold::Cause | BirthTold::Unreached, _) => Refused::of(placement_refusal(refused), refused),
        }
    }

    /// Refuses a split whose children were forked from a database in whose audience the hosted caller is not. The answers about
    /// the children would tell it of that database. The source is `split`'s own database or an ancestor of it, which the grant
    /// over the split database need not cover. The caller's own order is answered from its receipt after the source is gone.
    async fn require_split_source(
        &self, capability: Option<&AdmittedCapability>, actor: Option<&TenantSelector>, split: Db,
        source: Option<TerminalSource>, key: &ReceiptKey, order: OwnOrder<'_>,
    ) -> Reply<()> {
        if hosted_step::split_source_unrestricted(capability.is_some()) { return Ok(()); }
        let reached = match source.map(|source| source.database).filter(|source| *source != split) {
            Some(source) => {
                let binding = self.desk.records().binding(self.desk.cell(), source).await.map_err(|error| refusal(&error))?;
                Some(reaches_born(capability, actor, source, binding.as_ref(), Wants::Source))
            }
            None => None,
        };
        if split_goes_on(reached) { return Ok(()); }
        self.require_own_order(key, order).await
    }

    /// Refuses a new name that the grant does not let its caller bind. This tells of the grant alone and says nothing about an
    /// earlier attempt.
    fn require_own_name(capability: Option<&AdmittedCapability>, name: Option<&DatabaseName>) -> Reply<()> {
        match (capability, name) {
            (Some(capability), Some(name)) if !capability.binds_name(name.as_str()) => Err(Reason::Forbidden(Empty {})),
            _ => Ok(()),
        }
    }

    /// Whether the ended `child`, whose birth record is gone, was a fork of `parent`. Its signed birth says so while it can be
    /// read, then the end that disposal kept, then the caller's own receipt. A fork of another parent is refused. When nothing
    /// says whose fork it was, its end is not told, since the id could be another tenant's.
    async fn ended_fork_of(&self, key: &ReceiptKey, (parent, child): (Db, Db), birth: Option<&[u8]>) -> Reply<bool> {
        let source = if let Some(bytes) = birth {
            let birth = SealedBirth::decode_with_replication(bytes, self.replication).map_err(|error| refusal(&error))?;
            let forked = birth.forked(self.frame_facts).map_err(|error| refusal(&error))?;
            Some(forked.and_then(|born| born.point()).map(|point| point.cut.basis.database.0))
        } else {
            self.desk.records().ended(self.desk.cell(), child).await.map_err(|error| refusal(&error))?
                .map(|ended| ended.forked_from.map(|from| from.0.into_bytes()))
        };
        match source {
            Some(source) if source == Some(parent.0.into_bytes()) => Ok(true),
            Some(_) => Err(Reason::Forbidden(Empty {})),
            None => Ok(matches!(
                self.desk.outsider(&self.pool, key, OwnOrder::Fork { parent, child }).await.map_err(|error| refusal(&error))?,
                OutsiderStep::Replay
            )),
        }
    }

    async fn read_ended_fork(&self, caller: &CallerScope, child: Db) -> Result<Option<(Option<DatabaseEnd>, Option<Vec<u8>>, bool)>> {
        let read = LifecycleReadRequest { pool: self.pool.clone(), read: LifecycleRead::ForkBirth { child, log_cut: None } };
        match self.desk.read(caller, read).await {
            Ok(LifecycleReadAnswer::ForkEnded { end, birth, unread }) => Ok(Some((Some(end), birth, unread))),
            Err(error) if error.is(&Kind::Conflict(ConflictKind::ForkIdSpent)) => Ok(Some((None, None, false))),
            Ok(_) => Ok(None),
            Err(error) => Err(error),
        }
    }

    fn fork_end_fate(end: Option<&DatabaseEnd>) -> ForkEnd {
        match end {
            None => ForkEnd::Unborn,
            Some(DatabaseEnd::Dropped | DatabaseEnd::Ended) => ForkEnd::Ended,
            Some(DatabaseEnd::Lost(_)) => ForkEnd::Lost,
        }
    }

    /// What a discard answers for a fork that ended without it: how the fork ended where the kept evidence shows that it is the
    /// one that `target` names, and otherwise only that its id is spent.
    async fn discard_of_ended(
        &self, caller: &CallerScope, capability: Option<&AdmittedCapability>, child: Db, target: &ForkDiscardTarget,
    ) -> Result<Reason> {
        let Some((end, birth, unread)) = self.read_ended_fork(caller, child).await? else {
            return Ok(unavailable());
        };
        let shown = self.shown_fork(child, target, birth.as_deref(), unread).await?;
        Ok(match (over_fork(shown, Self::fork_end_fate(end.as_ref())), &end) {
            (OverFork::Another, _) if hosted_step::discard_another_is_forbidden(capability.is_some()) => Reason::Forbidden(Empty {}),
            (OverFork::Another, _) => refusal(&Anomaly::from_code(rtdb_log::errors::FORK_DISPOSITION, "The disposal names another fork reservation")),
            (OverFork::Unborn, _) => Reason::BirthEndedUnborn(Empty {}),
            (OverFork::Told, Some(end)) => told_end(child, end),
            (OverFork::Spent, _) => Reason::ForkIdSpent(Empty {}),
            (OverFork::Told, None) | (OverFork::Unknown, _) => unavailable(),
        })
    }

    fn shown_fork_signed_birth(&self, target: &ForkDiscardTarget, birth_key: &[u8], bytes: &[u8]) -> Result<ForkShown> {
        let signed = SealedBirth::decode_with_replication(bytes, self.replication)?;
        let point = signed.branch(self.frame_facts)?;
        let feed_matches = signed.witness.genesis.feed_key.as_bytes() == birth_key;
        let point_matches = point.is_some_and(|point| {
            point.cut.basis.database.0 == target.parent.0.into_bytes()
                && point.cut.basis.version().0 == target.cut.position
                && point.time_micros() == target.cut.time_micros
                && point.filter.is_some() == target.filtered
        });
        Ok(if hosted_step::shown_fork_from_birth(feed_matches, point_matches) { ForkShown::Named } else { ForkShown::Another })
    }

    async fn shown_fork_ended(&self, child: Db, target: &ForkDiscardTarget, birth_key: &[u8], unread: bool) -> Result<ForkShown> {
        Ok(match self.desk.records().ended(self.desk.cell(), child).await? {
            Some(ended) if ended.forked_from != Some(target.parent) || !ended.was_born_with(child, birth_key) => ForkShown::Another,
            _ if unread => ForkShown::Unread,
            _ => ForkShown::Forgotten,
        })
    }

    /// Whether what is kept of the ended `child` names the fork of `target`. The end that disposal keeps holds the parent and
    /// the birth key, and not the cut, so it can only show that the fork is another one.
    async fn shown_fork(&self, child: Db, target: &ForkDiscardTarget, birth: Option<&[u8]>, unread: bool) -> Result<ForkShown> {
        let birth_key = rtdb_log::feed_key::at_birth(&target.feed_key, child.0);
        // Disposal records the end before it deletes the birth record, so reading them in this order misses neither.
        let recorded = self.desk.records().named(self.desk.cell(), child).await?.map(|record| record.value);
        if let Some(record) = &recorded
            && (record.feed_key != birth_key || record.fork_source != Some(ForkSource { parent: target.parent, cut: target.cut }))
        {
            return Ok(ForkShown::Another);
        }
        if let Some(bytes) = birth { return self.shown_fork_signed_birth(target, &birth_key, bytes); }
        if recorded.is_some() { return Ok(ForkShown::Named); }
        self.shown_fork_ended(child, target, &birth_key, unread).await
    }

    /// The source that the birth record of `child` names. A hosted caller that asks for a fork of another source is refused,
    /// so it learns nothing of a child that is not the fork it asks about.
    async fn recorded_source(
        &self, capability: Option<&AdmittedCapability>, child: Db, parent: Db, cut: TerminalCut, feed_key: &[u8],
    ) -> Reply<Option<ForkSource>> {
        let record = self.desk.records().named(self.desk.cell(), child).await.map_err(|error| refusal(&error))?;
        let Some(record) = record else { return Ok(None) };
        let source = record.value.fork_source;
        let matches = source == Some(ForkSource { parent, cut })
            && record.value.feed_key == rtdb_log::feed_key::at_birth(feed_key, child.0);
        if !hosted_step::recorded_source_admitted(capability.is_some(), matches) {
            return Err(Reason::Forbidden(Empty {}));
        }
        // A reservation can appear between Route and this call. Never read a
        // different pool's empty receipt as NoDecision, or admit a second
        // discard there. A fresh Route will find the immutable reservation.
        if record.value.fork_reservation_pool.as_ref().is_some_and(|pool| pool != &self.pool) {
            return Err(unavailable());
        }
        Ok(source)
    }

    pub(super) async fn dispatch(
        &self, caller: &CallerScope, creator: Option<&rtdb_domain::tenant::TenantSelector>,
        capability: Option<&rtdb_trust::trust_roots::AdmittedCapability>, request: Request,
    ) -> Ordered<Done> {
        self.dispatch_as(caller, creator, capability, Acts::of(capability), request).await
    }

    pub(super) async fn dispatch_as(
        &self, caller: &CallerScope, creator: Option<&TenantSelector>, capability: Option<&AdmittedCapability>, acts: Acts, request: Request,
    ) -> Ordered<Done> {
        match request {
            Request::Publish(req) => self.dispatch_publish(caller, creator, capability, req).await,
            Request::Drop(req) => self.dispatch_drop(caller, creator, capability, req).await,
            Request::Fork(req) => self.dispatch_fork(caller, creator, capability, req).await,
            Request::DiscardFork(req) => self.dispatch_discard(caller, creator, capability, req).await,
            Request::Restore(req) => self.dispatch_restore(caller, creator, capability, acts, req).await,
            Request::SealTerminal(req) => self.dispatch_terminal(caller, creator, capability, req).await,
            Request::Suspend(req) => self.dispatch_suspend(caller, creator, capability, acts, req).await,
            Request::Resume(req) => self.dispatch_resume(caller, creator, capability, acts, req).await,
        }
    }

    async fn dispatch_publish(
        &self, caller: &CallerScope, creator: Option<&TenantSelector>, capability: Option<&AdmittedCapability>,
        req: Publication,
    ) -> Ordered<Done> {
        let before = Refused::before_order;
        let proof = caller_proof(capability, creator)?;
        let audience = |additional| rtdb_domain::tenant::TenantSelectors::provision(proof.actor.clone(), additional);
        match req {
            Publication::Create(req) => {
                Self::require_own_birth(capability, req.placement.database, &req.placement.feed_key).map_err(before)?;
                Self::require_own_name(capability, Some(&req.placement.name)).map_err(before)?;
                let (_, key) = self.receipt_key(caller, &req.retry_key).map_err(before)?;
                let database = req.placement.database;
                let placement = req.placement.map_audience(audience).map_err(|error| before(refusal(&error)))?;
                match self.placement.create(&key, placement, proof).await {
                    Ok(outcome) => self.render_outcome(&outcome).await.map_err(|e| Refused::open(refusal(&e)))?,
                    Err(refused) => Err(self.refused_birth(capability, creator, database, &refused).await),
                }
            }
            Publication::Attach(req) => {
                use crate::protocol::decode::cell::AttachAudience;
                use rtdb_cell::lifecycle::placement::PlacedAttachAudience;
                use rtdb_cell::lifecycle::copy_export::CopyExportProof;

                Self::require_own_name(capability, req.name.as_ref()).map_err(before)?;
                let reservation = req.fork_retry_key.receipt_key(caller.principal());
                self.require_attach_parent(creator, capability, &req, &reservation).await?;
                let audience = match req.audience {
                    AttachAudience::Inherited(additional) => PlacedAttachAudience::Inherited {
                        audience: audience(additional).map_err(|error| before(refusal(&error)))?, proof,
                    },
                    AttachAudience::Fresh { audience, consent } => {
                        PlacedAttachAudience::Fresh { audience, proof: CopyExportProof {
                            actor: proof.actor, subject_public_key: consent.subject_public_key, signed_chain: proof.signed_chain,
                            signed_consent: consent.signed_statement,
                        } }
                    }
                };
                let request = rtdb_cell::lifecycle::placement::PlacedAttach {
                    child: req.child,
                    source: req.source,
                    feed_key: req.feed_key,
                    name: req.name,
                    reservation,
                    audience,
                    ceilings: req.ceilings,
                };
                match self.placement.attach(request).await {
                    Ok(outcome) => self.render_outcome(&outcome).await.map_err(|e| Refused::open(refusal(&e)))?,
                    Err(refused) => Err(Refused::of(placement_refusal(&refused), &refused)),
                }
            }
        }
    }

    async fn require_attach_parent(
        &self, creator: Option<&TenantSelector>, capability: Option<&AdmittedCapability>,
        req: &super::DecodedAttach, reservation: &ReceiptKey,
    ) -> Ordered<()> {
        let before = Refused::before_order;
        // A database grant must cover both the requested parent and the recorded source.
        if let Some(capability) = capability
            && let Coverage::Database { id, .. } = capability.coverage()
        {
            let parent = Db(uuid::Uuid::from_bytes(*id));
            if req.source.parent != parent { return Err(before(Reason::Forbidden(Empty {}))); }
            let fork = OwnOrder::Fork { parent, child: req.child };
            let prepared = self.desk.records().named(self.desk.cell(), req.child).await.map_err(|error| before(refusal(&error)))?
                .and_then(|record| record.value.fork_source);
            if hosted_step::prepared_by(prepared.map(|source| source.parent.0.as_u128()), parent.0.as_u128()) {
                self.require_reach_or_own_order(Some(capability), creator, parent, reservation, fork).await.map_err(before)?;
            } else {
                // The caller's own fork, which disposal has deleted, or a child of somebody else.
                self.require_own_order(reservation, fork).await.map_err(before)?;
            }
        }
        Ok(())
    }

    async fn dispatch_drop(
        &self, caller: &CallerScope, creator: Option<&TenantSelector>, capability: Option<&AdmittedCapability>,
        req: super::DecodedDrop,
    ) -> Ordered<Done> {
        let before = Refused::before_order;
        let (now, key) = self.receipt_key(caller, &req.retry_key).map_err(before)?;
        let database = req.scope.database_id;
        self.require_reach_or_own_order(capability, creator, database, &key, OwnOrder::Drop(database)).await.map_err(before)?;
        match self.desk.admit_scoped_drop(
            caller, &key, now, self.pool.clone(), database,
            req.scope.writer_epoch, req.caller_label.to_vec(), req.statement, req.owed_counters_abandoned,
        ).await {
            Ok(outcome) => self.render_outcome(&outcome).await.unwrap_or_else(|e| Err(Refused::open(refusal(&e)))),
            Err(refused) => Err(desk_refusal(&refused)),
        }
    }

    async fn dispatch_fork(
        &self, caller: &CallerScope, creator: Option<&TenantSelector>, capability: Option<&AdmittedCapability>,
        req: super::DecodedFork,
    ) -> Ordered<Done> {
        let before = Refused::before_order;
        let child = req.child;
        let parent_db = req.parent;
        let mode = req.mode.ok_or_else(|| before(Reason::Unsupported(Unsupported { feature: "mode".into() })))?;
        let now = self.now_millis();
        let key = req.retry_key.receipt_key(caller.principal());
        let cell_req = LifecycleRequest::PrepareFork {
            reservation: fork_discard_order(self.desk.cell(), &self.pool, &req).reservation,
            parent: None,
            parent_db,
            child,
            pool: self.pool.clone(),
            cut: req.cut,
            evidence: req.evidence,
            filter: req.filter,
            feed_key: req.feed_key.clone(),
            history_window: None,
            custody_edep: req.custody_edep,
            statement: req.statement,
            audience: req.audience,
            purpose: req.purpose,
        };
        self.require_copy_parent(Verb::Fork, capability, creator, parent_db, &key, OwnOrder::Request(&cell_req)).await.map_err(before)?;
        self.require_reach_or_own_order(capability, creator, parent_db, &key, OwnOrder::Request(&cell_req)).await.map_err(before)?;
        if mode != proto::ForkMode::Order {
            let recorded = self.recorded_source(capability, child, parent_db, req.cut, &req.feed_key).await.map_err(before)?;
            let replay = ForkReplay { key, parent_db, child, recorded, statement: req.statement, audience: req.audience };
            return self.replay_fork_order(caller, creator, capability, mode, now, cell_req, replay).await;
        }
        match self.desk.admit(caller, &key, now, cell_req).await {
            Ok(outcome) => self.render_outcome(&outcome).await.map_err(|e| Refused::open(refusal(&e)))?,
            Err(refused) => Err(self.refused_birth(capability, creator, child, &refused).await),
        }
    }

    async fn replay_fork_order(
        &self, caller: &CallerScope, creator: Option<&TenantSelector>, capability: Option<&AdmittedCapability>,
        mode: proto::ForkMode, now: i64, cell_req: LifecycleRequest, replay: ForkReplay,
    ) -> Ordered<Done> {
        let before = Refused::before_order;
        let answer = match mode {
            proto::ForkMode::ReplayOnly => self.desk.replay_fork(caller, &replay.key, now, &cell_req).await,
            proto::ForkMode::ResolveForkExpiry => match self.desk.resolve_fork_expiry(caller, &replay.key, now, &cell_req).await {
                Ok(ForkResolution::NeverAttached) => return Ok(Done::NeverAttached),
                Ok(ForkResolution::NeverAdmitted) => return Ok(Done::NeverAdmitted),
                Ok(ForkResolution::Replay(answer)) => Ok(answer),
                Err(error) => Err(error),
            },
            proto::ForkMode::Unspecified | proto::ForkMode::Order =>
                return Err(before(Reason::Unsupported(Unsupported { feature: "mode".into() }))),
        };
        self.render_fork_replay(creator, capability, replay, answer).await
    }

    async fn render_fork_replay(
        &self, creator: Option<&TenantSelector>, capability: Option<&AdmittedCapability>,
        replay: ForkReplay, answer: Result<LifecycleReadAnswer>,
    ) -> Ordered<Done> {
        match answer {
            Ok(LifecycleReadAnswer::ForkBirth(Some(bytes))) => {
                self.replay_fork_birth(creator, capability, replay, &bytes).await
            }
            Ok(LifecycleReadAnswer::ForkBirth(None)) => Err(Refused::settled(Reason::NoDecision(Empty {}))),
            Ok(LifecycleReadAnswer::ForkEnded { end, birth, unread }) => {
                self.replay_fork_end(capability, replay, end, birth, unread).await
            }
            Ok(_) => Err(Refused::open(unavailable())),
            Err(error) if error.is(&Kind::Forbidden(ForbiddenKind::IdTaken)) => {
                Err(self.refused_birth(capability, creator, replay.child, &OrderRefused::from(error)).await)
            }
            Err(error) => Err(replay_refusal(&error)),
        }
    }

    async fn replay_fork_birth(
        &self, creator: Option<&TenantSelector>, capability: Option<&AdmittedCapability>, replay: ForkReplay, bytes: &[u8],
    ) -> Ordered<Done> {
        let before = Refused::before_order;
        let ForkReplay { parent_db, child, recorded, statement, audience, .. } = replay;
        let birth = SealedBirth::decode_with_replication(bytes, self.replication).map_err(|e| before(refusal(&e)))?;
        let forked = birth.forked(self.frame_facts).map_err(|e| before(refusal(&e)))?;
        // The birth record is written after the birth. Until then only the signed birth names the parent.
        let signed_parent = forked.and_then(|born| born.point()).map(|point| point.cut.basis.database.0 == parent_db.0.into_bytes());
        if !hosted_step::replay_parent(capability.is_some(), recorded.is_some(), signed_parent) {
            return Err(before(Reason::Forbidden(Empty {})));
        }
        let terms = forked.map(|born| born.terms());
        // The birth record is written after the birth. Until then its seed follows from the parent's. Without
        // either no audience can be compared, and the order itself says whether the birth is its own.
        let seed = match self.birth_seed(child).await.map_err(|e| before(refusal(&e)))? {
            Some(seed) => Some(seed),
            None => self.birth_seed(parent_db).await.map_err(|e| before(refusal(&e)))?.map(|seed| seed.of_fork(child.0.into())),
        };
        let salt = seed.map(rtdb_history::lineage::AudienceSeed::salt);
        let stmt_mismatch = hosted_step::term_mismatch(statement.map(|sent| terms.map(|signed| signed.statement == sent)));
        let aud_mismatch = hosted_step::term_mismatch(audience.zip(salt).map(|(sent, salt)| terms.map(|signed| signed.admits(sent, salt))));
        match hosted_step::fork_replay_terms_conflict(audience.is_some(), salt.is_some(), stmt_mismatch, aud_mismatch) {
            hosted_step::ForkTermsCheck::MissingSalt => return Err(Refused::open(unavailable())),
            hosted_step::ForkTermsCheck::Conflict => {
                return Err(self.refused_birth(capability, creator, child, &OrderRefused::from(Anomaly::from_code(
                    rtdb_cell_registers::errors::CLAIMED_ID_TAKEN,
                    "The child id already belongs to a birth with another statement or audience",
                ))).await);
            }
            hosted_step::ForkTermsCheck::Ok => {}
        }
        let birth = crate::protocol::seal_evidence::fork_birth(&birth).map_err(|e| before(refusal(&e)))?;
        let scope = ServingScope {
            r#ref: ScopeRef { database_id: child, writer_epoch: 1 },
            pool: self.pool.clone(),
            cell: self.desk.cell().clone(),
        };
        Ok(Done::Forked(ForkedChild { child, scope: scope_proto(&scope), birth, audience_salt: salt.map(salt_wire) }))
    }

    async fn replay_fork_end(
        &self, capability: Option<&AdmittedCapability>, replay: ForkReplay,
        end: DatabaseEnd, birth: Option<Vec<u8>>, unread: bool,
    ) -> Ordered<Done> {
        let before = Refused::before_order;
        let ForkReplay { key, parent_db, child, recorded, .. } = replay;
        let ours = hosted_step::replay_parent(capability.is_some(), recorded.is_some(), None)
            || self.ended_fork_of(&key, (parent_db, child), birth.as_deref()).await.map_err(before)?;
        let lost = matches!(&end, DatabaseEnd::Lost(_));
        match hosted_step::replay_end(end, ours, unread, lost) {
            hosted_step::EndReplay::Disclose(end) => match told_end(child, &end) {
                Reason::Gone(gone) => Ok(Done::EndedChild(gone)),
                other => Err(Refused::open(other)),
            },
            hosted_step::EndReplay::Spent => Err(Refused::replayed(Reason::ForkIdSpent(Empty {}))),
            hosted_step::EndReplay::Unsettled => Err(Refused::open(unavailable())),
        }
    }

    async fn dispatch_discard(
        &self, caller: &CallerScope, creator: Option<&TenantSelector>, capability: Option<&AdmittedCapability>,
        req: super::DecodedFork,
    ) -> Ordered<Done> {
        let before = Refused::before_order;
        if req.mode != Some(proto::ForkMode::Order) {
            return Err(before(Reason::Unsupported(Unsupported { feature: "mode".into() })));
        }
        let child = req.child;
        let child_name = DatabaseName::parse(&child.to_string()).map_err(|e| before(refusal(&e)))?;
        let now = self.now_millis();
        let key = req.retry_key.discard_receipt_key(caller.principal());
        let (parent, cut) = (req.parent, req.cut);
        let order = fork_discard_order(self.desk.cell(), &self.pool, &req);
        let target = ForkDiscardTarget {
            parent: req.parent,
            cut: req.cut,
            filtered: req.filter.is_some(),
            feed_key: req.feed_key.clone(),
        };
        let named = target.clone();
        let cell_req = LifecycleRequest::DiscardFork {
            child: child_name,
            pool: self.pool.clone(),
            db: child,
            order,
            target,
        };
        self.require_copy_parent(Verb::DiscardFork, capability, creator, parent, &key, OwnOrder::Request(&cell_req)).await.map_err(before)?;
        self.require_reach_or_own_order(capability, creator, parent, &key, OwnOrder::Request(&cell_req)).await.map_err(before)?;
        self.recorded_source(capability, child, parent, cut, &req.feed_key).await.map_err(before)?;
        match self.desk.admit(caller, &key, now, cell_req).await {
            Ok(outcome) => self.render_discard(&outcome, &req.feed_key, order).await.map_err(|e| Refused::open(refusal(&e)))?,
            Err(refused) if refused.is(&Kind::Conflict(ConflictKind::ForkIdSpent)) => {
                let told = self.discard_of_ended(caller, capability, child, &named).await
                    .map_err(|error| Refused::of(refusal(&error), &refused))?;
                Err(Refused::of(told, &refused))
            }
            Err(refused) => Err(desk_refusal(&refused)),
        }
    }

    async fn dispatch_restore(
        &self, caller: &CallerScope, creator: Option<&TenantSelector>, capability: Option<&AdmittedCapability>,
        acts: Acts, req: super::DecodedRestore,
    ) -> Ordered<Done> {
        let before = Refused::before_order;
        let mode = req.mode.ok_or_else(|| before(Reason::Unsupported(Unsupported { feature: "mode".into() })))?;
        Self::require_own_name(capability, req.keep_name.as_ref()).map_err(before)?;
        let (now, key) = self.receipt_key(caller, &req.retry_key).map_err(before)?;
        let cell_req = LifecycleRequest::Restore {
            name: None,
            pool: self.pool.clone(),
            db: req.scope.database_id,
            target: req.target,
            statement: req.statement,
            sender: sender(caller, acts),
            custody_edep: req.custody_edep,
            keep_as: req.keep_name,
            history_window: None,
        };
        self.require_reach_or_own_order(capability, creator, req.scope.database_id, &key, OwnOrder::Request(&cell_req)).await.map_err(before)?;
        if mode == proto::LifecycleMode::ReplayOnly {
            return match self.desk.replay_restore(caller, &key, &cell_req).await {
                Ok(Some(outcome)) => self.render_outcome(&outcome).await.map_err(|e| Refused::open(refusal(&e)))?,
                Ok(None) => Err(Refused::settled(Reason::NoDecision(Empty {}))),
                Err(error) => Err(replay_refusal(&error)),
            };
        }
        match self.desk.admit(caller, &key, now, cell_req).await {
            Ok(outcome) => self.render_outcome(&outcome).await.map_err(|e| Refused::open(refusal(&e)))?,
            Err(refused) => Err(desk_refusal(&refused)),
        }
    }

    async fn dispatch_terminal(
        &self, caller: &CallerScope, creator: Option<&TenantSelector>, capability: Option<&AdmittedCapability>,
        req: super::DecodedSealTerminal,
    ) -> Ordered<Done> {
        let before = Refused::before_order;
        let db = req.evidence.database;
        let mode = req.mode.ok_or_else(|| before(Reason::Unsupported(Unsupported { feature: "mode".into() })))?;
        let requested_digest = req.evidence.digest();
        let source = req.evidence.split_source;
        let asked = TerminalCut { position: req.evidence.cut_version.0, time_micros: req.evidence.cut_time_micros };
        let (now, key) = self.receipt_key(caller, &req.retry_key).map_err(before)?;
        let cell_req = LifecycleRequest::SealTerminal {
            pool: self.pool.clone(),
            db,
            evidence: req.evidence,
        };
        self.require_reach_or_own_order(capability, creator, db, &key, OwnOrder::Request(&cell_req)).await.map_err(before)?;
        self.require_split_source(capability, creator, db, source, &key, OwnOrder::Request(&cell_req)).await.map_err(before)?;
        if mode == proto::LifecycleMode::ReplayOnly {
            return self.replay_terminal(caller, db).await;
        }
        match self.desk.admit(caller, &key, now, cell_req).await {
            Ok(outcome) => self.render_terminal_outcome(db, &outcome, requested_digest).await.map_err(|e| Refused::open(refusal(&e)))?,
            Err(refused) => Err(seal_refusal(db, asked, &refused)),
        }
    }

    async fn replay_terminal(
        &self, caller: &CallerScope, db: Db,
    ) -> Ordered<Done> {
        let read_req = LifecycleReadRequest {
            pool: self.pool.clone(),
            read: LifecycleRead::ReplayTerminal { db },
        };
        match self.desk.read(caller, read_req).await {
            Ok(LifecycleReadAnswer::Terminal(TerminalReplay::Ended(decision))) => Err(Refused::settled(self.reads.decided_end(db, &decision).await)),
            Ok(LifecycleReadAnswer::Terminal(TerminalReplay::Gone)) => Err(Refused::settled(self.reads.unserved(db, HeadSeen::Absent, |_| true).await)),
            Ok(LifecycleReadAnswer::Terminal(replay)) => {
                render_terminal_replay(db, &replay, self.replication).unwrap_or_else(|e| Err(Refused::open(refusal(&e))))
            }
            Ok(_) => Err(Refused::open(unavailable())),
            Err(error) => Err(replay_refusal(&error)),
        }
    }

    async fn dispatch_suspend(
        &self, caller: &CallerScope, creator: Option<&TenantSelector>, capability: Option<&AdmittedCapability>,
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
        &self, caller: &CallerScope, creator: Option<&TenantSelector>, capability: Option<&AdmittedCapability>,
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
                tracing::warn!(database = %db, code = %error.code.name, "the receipt of a birth is told without the salt of its audience");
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
        let signed = rtdb_log::sealed_frame::SealedRestore::decode_with_replication(&cut.sealed_restore, self.frame_facts, self.replication)?;
        let mut exact = restore_cut_anchor(&cut.marker)?;
        exact.frame = Some(crate::protocol::seal_evidence::frame_evidence(&signed.frame)?);
        let opening = crate::protocol::seal_evidence::restored_record_opening(&wire(database), &signed.opening)?;
        let exact_frame = match &cut.proof {
            rtdb_history::lineage::restore::RestoreCutProof::Exact(exact) => {
                let frame = FrameProof::decode(&exact.frame, self.replication)?;
                Some(crate::protocol::seal_evidence::frame_evidence(&frame)?)
            }
            _ => None,
        };
        Ok((
            carried::restored_message(RestoredForm { cap: cut.mark.cap.0, at: cut.mark.at.0, cap_time: cut.mark.cap_time_micros }),
            proto::RestoreCutEvidence {
                surviving_cut: Some(proto::Cut { database_id: wire(database), position: Some(cut.mark.cap.0), time_micros: cut.mark.cap_time_micros }),
                source_through: cut.source_through.0,
                source_root: Bytes::copy_from_slice(&cut.source_root),
                proof: Some(self.restore_cut_proof(receipt, &cut.proof).await?),
                exact_frame,
            },
            proto::RestoreMarkerEvidence {
                cut: Some(proto::Cut { database_id: wire(database), position: Some(cut.mark.at.0), time_micros: cut.mark.cap_time_micros }),
                exact: Some(exact),
                opening: Some(opening),
            },
        ))
    }

    async fn render_restored_outcome(
        &self, database: Db, kept: Option<Db>, receipt: Option<&rtdb_cell_registers::records::RestoreReceipt>,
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
            kept_database_id: kept.map(wire),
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
            let sealed = SealedBirth::decode_with_replication(birth_bytes, self.replication)?;
            Some(crate::protocol::seal_evidence::birth_evidence(&sealed)?)
        };
        let audience_salt = if hosted_step::created_reads_receipt_salt(birth.is_some()) { self.receipt_salt(database).await } else { None };
        Ok(Done::Created(proto::Created { database_id: wire(database), scope: Some(scope_proto(&scope)), audience_salt, birth }))
    }

    async fn render_forked_outcome(
        &self, child: &Db, writer_epoch: &u64, pool: &Pool, birth_bytes: &[u8], cell: &Cell,
    ) -> Result<Done> {
        let scope = ServingScope { r#ref: ScopeRef { database_id: *child, writer_epoch: *writer_epoch }, pool: pool.clone(), cell: cell.clone() };
        Ok({
            let sealed_birth = SealedBirth::decode_with_replication(birth_bytes, self.replication)?;
            let birth = crate::protocol::seal_evidence::fork_birth(&sealed_birth)?;
            let audience_salt = self.receipt_salt(*child).await;
            Done::Forked(ForkedChild { child: *child, scope: scope_proto(&scope), birth, audience_salt })
        })
    }

    async fn render_outcome(&self, outcome: &LifecycleOutcome) -> Result<Ordered<Done>> {
        let cell = self.desk.cell();
        Ok(Ok(match outcome {
            LifecycleOutcome::Created { database, writer_epoch, pool, birth_bytes } =>
                self.render_created_outcome(*database, *writer_epoch, pool, birth_bytes, cell).await?,
            LifecycleOutcome::Forked { child, writer_epoch, pool, birth_bytes, .. } =>
                self.render_forked_outcome(child, writer_epoch, pool, birth_bytes, cell).await?,
            LifecycleOutcome::Dropped { database, record, .. } => {
                Done::Dropped(proto::Dropped {
                    database_id: wire(*database),
                    unreadable_by_micros: Some(record.unreadable_by_micros),
                    caller_label: Some(Bytes::copy_from_slice(&record.origin.caller_label)),
                    owner_counters_lost: record.counters.lost,
                })
            }
            LifecycleOutcome::Restored { database, kept, receipt, .. } =>
                self.render_restored_outcome(*database, *kept, receipt.as_deref()).await?,
            LifecycleOutcome::Suspended { identity, cut, sealed } =>
                Done::Suspended(render_suspension_receipt(identity, cut, sealed.as_ref(), &self.pool, cell, self.replication)?),
            LifecycleOutcome::Resumed { identity, successor_epoch, evidence } =>
                render_resumed_outcome(identity, *successor_epoch, evidence, cell, self.replication)?,
            other => return Ok(Err(render_refused_outcome(other))),
        }))
    }

    async fn restore_imported_birth(
        &self, receipt: &rtdb_cell_registers::records::RestoreReceipt, birth: &SealedBirth,
        fork: rtdb_history::lineage::ForkedBirth,
    ) -> Result<proto::restore_cut_evidence::Proof> {
        let imports = rtdb_cell::lifecycle::region_recovery::installer::RegionImports::new(
            self.desk.records().store().clone(), self.desk.cell().as_str().to_owned(),
        );
        let genesis = &birth.witness.genesis;
        let cap_matches = receipt.restored.as_ref().is_some_and(|cut| fork.point().is_some_and(|point| {
            point.cut.basis.version() == cut.mark.cap && point.time_micros() == cut.mark.cap_time_micros
        }));
        let valid = hosted_step::restore_import_valid(
            fork.child().uuid() == receipt.successor.r#ref.database_id.0,
            genesis.log_ref.cluster.as_str() == self.desk.cell().as_str(),
            cap_matches,
            matches!(genesis.predecessor, rtdb_log::physical::Predecessor::Empty { .. }),
            fork.open_import(genesis.base.0, birth.frame.opening.header.coordinates()?.place()).is_some(),
        );
        if !valid {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::READ_ANSWER,
                "The imported opening does not belong to this restore"));
        }
        let proof = imports.restore_birth(fork, genesis.log_ref.owner.group.as_str()).await?;
        Ok(proto::restore_cut_evidence::Proof::DeclaredLossBirth(
            rtdb_adapter_api::evidence::recovery_certificate::encode_birth(&proof),
        ))
    }

    async fn restore_cut_proof(
        &self, receipt: &rtdb_cell_registers::records::RestoreReceipt, proof: &rtdb_history::lineage::restore::RestoreCutProof,
    ) -> Result<proto::restore_cut_evidence::Proof> {
        use proto::restore_cut_evidence::Proof;
        use rtdb_history::lineage::restore::RestoreCutProof;

        let birth = match proof {
            RestoreCutProof::Genesis => return Ok(Proof::Exact(proto::ReadCutEvidence {
                frame: None,
                anchor: Some(proto::read_cut_evidence::Anchor::Genesis(Empty {})),
                sealed: None,
                certificate: None,
            })),
            RestoreCutProof::Exact(exact) => return Ok(Proof::Exact(restore_cut_anchor(&exact.seal)?)),
            RestoreCutProof::ForkBirth(bytes) => SealedBirth::decode_with_replication(bytes, self.replication)?,
            RestoreCutProof::DeclaredLoss => SealedBirth::decode_with_replication(&self.desk.restore_loss_birth(receipt).await?, self.replication)?,
        };
        if let Some(fork) = birth.forked(self.frame_facts)? && fork.imported_root().is_some() {
            return self.restore_imported_birth(receipt, &birth, fork).await;
        }
        Ok(Proof::ForkBirth(crate::protocol::seal_evidence::fork_birth(&birth)?))
    }

    async fn render_discard(
        &self,
        outcome: &LifecycleOutcome,
        feed_key: &[u8],
        order: ForkDiscard,
    ) -> Result<Ordered<Done>> {
        use proto::{discarded_fork_head::Birth, fork_discarded::Fence};
        let LifecycleOutcome::ForkDiscarded { child, pool, fence } = outcome else {
            return Ok(Err(Refused::open(unavailable())));
        };
        let fence = match fence {
            ForkDiscardFence::Born { head_version, position, unreadable_by_micros, birth } => {
                let birth = match birth {
                    DiscardedBirth::Sealed(bytes) => {
                        let birth = SealedBirth::decode_with_replication(bytes, self.replication)?;
                        Birth::Sealed(crate::protocol::seal_evidence::fork_birth(&birth)?)
                    }
                    DiscardedBirth::EndedBeforeSeal => Birth::EndedBeforeBirthSeal(Empty {}),
                };
                Fence::Ended(proto::DiscardedForkHead {
                    head_version: *head_version,
                    position: *position,
                    unreadable_by_micros: Some(*unreadable_by_micros),
                    birth: Some(birth),
                })
            }
            ForkDiscardFence::Unborn(bytes) => Fence::RetiredUnborn(Bytes::copy_from_slice(bytes)),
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
    ) -> Result<Ordered<Done>> {
        let end_version = match outcome {
            LifecycleOutcome::TerminalSealed { end_version, .. } | LifecycleOutcome::TerminalSplit { end_version, .. } => {
                *end_version
            }
            _ => return Ok(Err(Refused::open(unavailable()))),
        };
        let evidence = self.desk.records().read_terminal_evidence(self.desk.cell(), db, end_version).await?;
        if evidence.digest() != requested_digest {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::TERMINAL_SEAL, "The terminal receipt's evidence does not match the admitted request"));
        }
        render_terminal_sealed(db, &evidence, self.replication).map(|sealed| Ok(Done::TerminalSealed(sealed)))
    }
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
    evidence: &rtdb_cell_registers::records::ResumeEvidence, cell: &Cell, replication: Replication,
) -> Result<Done> {
    let db = Db(identity.database_id);
    let suspension = render_suspension_receipt(
        identity, &evidence.suspension, evidence.fence_sealed.as_ref(), &evidence.pool, cell, replication,
    )?;
    let (sealed, resumed_frame) = kept_evidence(evidence.sealed.as_ref(), replication)?;
    Ok(Done::Resumed(proto::ResumptionReceipt {
        suspension: Some(suspension),
        successor: Some(placed_scope(ScopeRef { database_id: db, writer_epoch: successor_epoch }, &evidence.pool, cell)),
        retry_key: Bytes::copy_from_slice(&evidence.retry_key),
        resumed_cut: Some(told_cut(db, &evidence.cut)),
        sealed,
        resumed_frame: resumed_frame.map(|frame| crate::protocol::seal_evidence::frame_evidence(&frame)).transpose()?,
    }))
}

pub(super) fn told_end(db: Db, end: &DatabaseEnd) -> Reason {
    crate::cell::heads::name_gone(rtdb_cell::head_evidence::NameGone::of_end(db, end))
}

fn standing_service_parts<'a>(
    service: &'a Service, pool: &'a Pool,
) -> (Stands, Option<(&'a SuspensionId, &'a SuspensionCut, &'a Pool)>) {
    match service {
        Service::Serving { .. } => (Stands::Serving, None),
        Service::Suspending { identity, .. } => (Stands::Suspending { epoch: identity.writer_epoch }, None),
        Service::Suspended { identity, fence, .. } =>
            (Stands::Held { epoch: identity.writer_epoch }, Some((identity, fence, pool))),
        Service::Resuming { identity, selected, .. } => (
            Stands::Held { epoch: identity.writer_epoch },
            Some((identity, &selected.fence, &selected.pool)),
        ),
    }
}

/// Answers for the scope `asked`. An epoch that was retired before the suspension that stands is gone: a caller that asks
/// what became of its suspension must not be told that its scope still runs. That refusal carries the suspended scope, or the
/// scope of the `current` epoch if nothing is suspended, so that nobody takes the database for an ended one. Whoever asks
/// again for that scope is told how the database stands ([`scope_answer`]). Every later epoch than the suspended one is
/// refused with the suspension, also the one that an erase under it wrote with.
pub(super) fn render_standing_read(
    asked: ScopeRef, seen: &SealedView, pool: &Pool, cell: &Cell, replication: Replication,
) -> Result<Reply<SuspensionRead>> {
    let (current, standing) = (seen.view().writer_epoch, &seen.view().standing);
    let (service, quarantined) = match standing {
        Standing::Live { service, quarantine, .. } => (service, quarantine.is_some()),
        Standing::Ended(decision) => return Ok(Err(told_end(asked.database_id, &DatabaseEnd::decided(decision, None)))),
    };
    let (stands, held) = standing_service_parts(service, pool);
    Ok(match (scope_answer(asked.writer_epoch, current, service.retired_through(), stands), held) {
        (ScopeAnswer::Retired { in_force }, _) => Err(Reason::Gone(proto::refusal::Gone {
            cause: GoneCause::Unspecified.into(), rescope: None,
            current_scope: Some(placed_scope(ScopeRef { writer_epoch: in_force, ..asked }, pool, cell)),
        })),
        (ScopeAnswer::AnotherSuspension, Some((identity, fence, ..))) => Err(refusal(&identity.refusal(fence, pool, cell))),
        (ScopeAnswer::Receipt, Some((identity, fence, pool))) => {
            Ok(SuspensionRead::Suspended(render_suspension_receipt(identity, fence, seen.fence_seal(), pool, cell, replication)?))
        }
        (ScopeAnswer::Running, _) => Ok(SuspensionRead::Running(placed_scope(asked, pool, cell))),
        (ScopeAnswer::NoWriter, _) if hosted_step::standing_quarantine_refused(true, quarantined) => Err(Reason::WriterQuarantined(Empty {})),
        (ScopeAnswer::NoWriter | ScopeAnswer::NotYet, _) | (ScopeAnswer::AnotherSuspension | ScopeAnswer::Receipt, None) => Err(unavailable()),
    })
}

/// Whether another fork can begin. A database that has not ended is judged for the scope `asked` as a read of its suspension
/// is, so a page never answers for another suspension than the pages before it.
pub(super) fn render_growth(
    asked: ScopeRef, view: &ForksView, pool: &Pool, cell: &Cell, replication: Replication,
) -> Result<Reply<proto::forks_page::More>> {
    use proto::forks_page::More;

    let receipt = if view.head.view().standing.is_ended() { None } else {
        match render_standing_read(asked, &view.head, pool, cell, replication)? {
            Ok(SuspensionRead::Suspended(receipt)) => Some(receipt),
            Ok(SuspensionRead::Running(_)) => None,
            Err(reason) => return Ok(Err(reason)),
        }
    };
    Ok(Ok(match (more_forks(view.growth, receipt.is_some()), receipt) {
        (MoreForks::Never, _) => More::Never(Empty {}),
        (MoreForks::WhileSuspended, Some(receipt)) => More::Suspended(receipt),
        (MoreForks::WhileSuspended, None) | (MoreForks::Open, _) => More::Open(Empty {}),
    }))
}

pub(super) fn render_fork(fork: &ForkEntry, attached: bool) -> proto::ForkListing {
    use proto::fork_listing::State;

    let (state, successor) = match fork.state {
        ForkState::BirthUnderWay => (State::BirthUnderWay, None),
        ForkState::Living => (State::Living, None),
        ForkState::Ended => (State::Ended, None),
        ForkState::Lost { successor } => (State::Lost, Some(successor)),
        ForkState::Unread => (State::Unread, None),
    };
    proto::ForkListing {
        database_id: wire(fork.child),
        state: state.into(),
        cut_position: fork.birth.map(|parent| parent.source_through),
        cut_time_micros: fork.birth.and_then(|parent| parent.birth.as_of()),
        attached,
        continues_parent: fork.birth.is_some_and(|parent| parent.birth.fork_at().is_none()),
        successor: successor.map(wire).unwrap_or_default(),
    }
}

/// The cut of a suspension as it is told: its version, and never its log position.
fn told_cut(db: Db, cut: &SuspensionCut) -> proto::Cut {
    let told = cut.told();
    proto::Cut { database_id: wire(db), position: Some(told.position), time_micros: told.time_micros }
}

/// The exact seal that is kept for a cut, and the frame at the cut that it opens.
fn kept_evidence(kept: Option<&KeptSeal>, replication: Replication) -> Result<(Option<proto::SealEvidence>, Option<FrameProof>)> {
    let Some(kept) = kept else { return Ok((None, None)) };
    Ok((custody_seal(Some(&kept.seal))?, Some(FrameProof::decode(&kept.frame, replication)?)))
}

fn render_suspension_receipt(
    identity: &SuspensionId,
    cut: &SuspensionCut,
    kept: Option<&KeptSeal>,
    pool: &Pool,
    cell: &Cell,
    replication: Replication,
) -> Result<proto::SuspensionReceipt> {
    let db = Db(identity.database_id);
    let (sealed, frame) = kept_evidence(kept, replication)?;
    let digest = frame.as_ref().map(|frame| frame.opening.header.digest()).or(cut.frame_digest);
    let anchor = if hosted_step::suspension_anchor_is_genesis(cut.head_position) {
        Some(proto::read_cut_evidence::Anchor::Genesis(Empty {}))
    } else {
        digest.map(|digest| proto::read_cut_evidence::Anchor::Record(proto::read_cut_evidence::Record {
            frame_digest: Bytes::copy_from_slice(&digest),
        }))
    };
    let frame = frame.map(|frame| crate::protocol::seal_evidence::frame_evidence(&frame)).transpose()?;
    Ok(proto::SuspensionReceipt {
        scope: Some(placed_scope(ScopeRef { database_id: db, writer_epoch: identity.writer_epoch }, pool, cell)),
        retry_key: Bytes::copy_from_slice(&identity.retry_key),
        fence_cut: Some(told_cut(db, cut)),
        fence_head_version: cut.head_version,
        cut_evidence: anchor.map(|anchor| proto::ReadCutEvidence { frame, anchor: Some(anchor), sealed: None, certificate: None }),
        sealed,
    })
}

fn render_terminal_replay(db: Db, replay: &TerminalReplay, replication: Replication) -> Result<Ordered<Done>> {
    match replay {
        TerminalReplay::NoDecision => Ok(Err(Refused::settled(Reason::NoDecision(Empty {})))),
        TerminalReplay::Sealed { evidence, .. } | TerminalReplay::Split { evidence, .. } => {
            render_terminal_sealed(db, evidence, replication).map(|sealed| Ok(Done::TerminalSealed(sealed)))
        }
        TerminalReplay::Ended(decision) => Ok(Err(Refused::settled(told_end(db, &DatabaseEnd::decided(decision, None))))),
        // Only the birth record tells whether an absent head is an end (`LifecycleApi::unserved`).
        TerminalReplay::Gone => Ok(Err(Refused::open(unavailable()))),
    }
}

fn render_terminal_sealed(db: Db, evidence: &TerminalSealEvidenceRecord, replication: Replication) -> Result<proto::TerminalSealed> {
    let final_cut = proto::Cut { database_id: wire(db), position: Some(evidence.cut_version.0), time_micros: evidence.cut_time_micros };
    let cause = if hosted_step::terminal_cause_is_split(evidence.is_split()) {
        proto::terminal_sealed::Cause::Split(terminal_split(&evidence.split_children, evidence.split_source))
    } else {
        proto::terminal_sealed::Cause::SuccessorDatabaseId(wire(Db(evidence.successor)))
    };
    let (sealed, frame) = kept_evidence(evidence.sealed_batch.as_ref(), replication)?;
    Ok(proto::TerminalSealed {
        database_id: wire(db),
        cause: Some(cause),
        r#final: Some(final_cut),
        capture_digest: Bytes::copy_from_slice(&evidence.capture_digest),
        sealed,
        frame: frame.as_ref().map(crate::protocol::seal_evidence::frame_evidence).transpose()?,
        retain_for: Some(evidence.retain_for),
    })
}

fn fork_discard_order(cell: &Cell, pool: &Pool, req: &crate::protocol::decode::cell::DecodedFork) -> ForkDiscard {
    use rtdb_frame_evidence::fence_evidence::{DiscardOrder, ForkSource};
    let order = DiscardOrder {
        cell: cell.as_str(), pool: pool.as_str(), child: *req.child.0.as_bytes(),
        feed_key: &req.feed_key, retry_key: req.retry_key.wire_bytes(),
        source: ForkSource { parent: *req.parent.0.as_bytes(), cut: req.cut, filtered: req.filter.is_some() },
    };
    let digests = order.digests();
    ForkDiscard { reservation: digests.reservation, decision: digests.decision }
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
            position: Some(source.cut.position),
            time_micros: source.cut.time_micros,
        }),
    }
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


fn restore_cut_anchor(exact: &rtdb_history::lineage::restore::RestoredCutSeal) -> Result<proto::ReadCutEvidence> {
    use proto::read_cut_evidence::{Anchor, Record};
    Ok(proto::ReadCutEvidence {
        frame: None,
        anchor: Some(Anchor::Record(Record { frame_digest: Bytes::copy_from_slice(&exact.frame_digest) })),
        sealed: custody_seal(Some(&exact.sealed))?,
        certificate: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_cell::lifecycle::desk::HeadView;
    use rtdb_cell_registers::standing::TerminalDecision;

    fn seen(writer_epoch: u64, standing: &Standing, seal: Option<&KeptSeal>) -> SealedView {
        let view = HeadView { version: 3, position: rtdb_value::coord::Lsn(0), time_micros: None, writer_epoch, standing: standing.clone() };
        SealedView::of(view, seal.cloned()).unwrap()
    }

    /// The steps of a caller that asks for `asked` and then for the scope that each refusal names.
    fn follow(asked: u64, current: u64, standing: &Standing) -> (Vec<u64>, Reply<SuspensionRead>) {
        let (db, pool, cell) = (Db(uuid::Uuid::from_u128(1)), Pool::new("p"), Cell::new("c"));
        let mut asked = vec![asked];
        loop {
            let scope = ScopeRef { database_id: db, writer_epoch: *asked.last().unwrap() };
            let answer = render_standing_read(scope, &seen(current, standing, None), &pool, &cell, Replication::Standard).unwrap();
            let named = match &answer {
                Err(Reason::Gone(told)) => told.current_scope.as_ref(),
                Err(Reason::Suspended(told)) => told.scope.as_ref(),
                _ => None,
            };
            let Some(named) = super::super::placed_ref(named) else { return (asked, answer) };
            asked.push(named.writer_epoch);
            assert!(asked.len() < 4, "{asked:?} at {current} leads nowhere");
        }
    }

    #[test]
    fn a_refusal_that_names_a_scope_leads_to_where_the_database_stands() {
        let serving = |retired_through| Standing::Live {
            service: Service::Serving { retired_through, resumed: None }, quarantine: None, retired_move: None, unbound: false,
        };
        // Epoch 4 was suspended and resumed, 8 is suspended now, and two erases wrote as 10 and 12 under that suspension.
        let suspended = |retired_through| {
            let cut = SuspensionCut { head_position: 0, cut_version: Version(0), head_version: 9, time_micros: None, frame_digest: None };
            Standing::Live {
                service: Service::Suspended {
                    identity: SuspensionId {
                        database_id: uuid::Uuid::from_u128(1), writer_epoch: 8, retry_key: vec![9; 16],
                        began_by: rtdb_cell_registers::standing::SuspensionParty::caller("owner"),
                    },
                    fence: cut, cut, verified_through: 0, non_erase_at: None, retired_through, relied_on: false, fence_sealed: None,
                },
                quarantine: None, retired_move: None, unbound: false,
            }
        };
        for (current, retired) in [(8, 4), (10, 10), (12, 12)] {
            let standing = suspended(retired);
            for asked in 1..=13 {
                let (steps, answer) = follow(asked, current, &standing);
                assert!(matches!(answer, Ok(SuspensionRead::Suspended(_))), "{asked} at {current}");
                assert_eq!(steps, if asked == 8 { vec![8] } else { vec![asked, 8] });
            }
        }
        // The resume retired the epochs of the erases too. The serving scope is named again, not the one that was suspended.
        for asked in 1..=14 {
            let (steps, answer) = follow(asked, 14, &serving(12));
            assert!(matches!(answer, Ok(SuspensionRead::Running(_))), "{asked}");
            assert_eq!(steps, if asked <= 12 { vec![asked, 14] } else { vec![asked] });
        }
        // The writer that a resume seated was quarantined, which retires its own epoch 14.
        let mut quarantined = serving(14);
        if let Standing::Live { quarantine, .. } = &mut quarantined {
            *quarantine = Some(rtdb_cell_registers::standing::Quarantine { evidence_digest: [7; 32], verified_through: None });
        }
        for asked in [8, 14] {
            assert_eq!(follow(asked, 14, &quarantined).1, Err(Reason::WriterQuarantined(Empty {})), "{asked}");
        }
        assert_eq!(follow(8, 14, &serving(14)).1, Err(unavailable()), "a writer is not seated yet");
        let (steps, answer) = follow(8, 14, &Standing::Ended(TerminalDecision::Dropped { end_position: 9 }));
        assert!(steps == [8] && matches!(answer, Err(Reason::Gone(told)) if told.cause == i32::from(GoneCause::Dropped)));
    }

    #[test]
    fn split_refusals_keep_the_child_and_cause_across_pool_dispatch() {
        use proto::refusal::{SplitChildRejected, split_child_rejected::Cause};
        let db = Db(uuid::Uuid::from_u128(1));
        let child = Db(uuid::Uuid::from_u128(2));
        let asked = TerminalCut { position: 12, time_micros: Some(120) };
        for (rejection, cause) in [
            (SplitChildRefusal::NotReserved(child), Cause::NotReserved),
            (SplitChildRefusal::WrongCut(child), Cause::WrongCut),
            (SplitChildRefusal::WrongFilter(child), Cause::WrongFilter),
        ] {
            let carried = serde_json::to_vec(&rejection.refusal()).unwrap();
            let refused = OrderRefused::from(serde_json::from_slice::<Anomaly>(&carried).unwrap());
            assert_eq!(seal_refusal(db, asked, &refused).reason(), &Reason::SplitChildRejected(SplitChildRejected {
                child_database_id: wire(child), cause: cause.into(),
            }));
        }
    }

    #[test]
    fn a_seal_at_an_inherited_cut_is_refused_with_the_version_of_the_birth() {
        let db = Db(uuid::Uuid::from_u128(1));
        let asked = TerminalCut { position: 12, time_micros: Some(120) };
        let refused = OrderRefused::from(rtdb_writer::cut_evidence::inherited_cut(12, Version(15)));
        assert_eq!(seal_refusal(db, asked, &refused).reason(), &Reason::CutUnsealable(proto::refusal::CutUnsealable {
            cut: Some(proto::Cut { database_id: wire(db), position: Some(12), time_micros: Some(120) }), inherited_through: Some(15),
        }));
    }

    #[test]
    fn standing_read_maps_suspended_and_serving_cleanly() {
        let db = Db(uuid::Uuid::from_u128(1));
        let pool = Pool::new("p");
        let cell = Cell::new("c");
        let identity = SuspensionId { database_id: db.0, writer_epoch: 4, retry_key: vec![9; 16], began_by: rtdb_cell_registers::standing::SuspensionParty::caller("owner") };
        let cut = SuspensionCut { head_position: 7, cut_version: Version(107), head_version: 6, time_micros: Some(7), frame_digest: Some([3; 32]) };
        let writer = logkeeper_contract::Signer::generate().unwrap();
        let segment = crate::protocol::seal_evidence::tests::genesis(&writer, 1, crate::protocol::seal_evidence::tests::empty());
        let frame = crate::protocol::seal_evidence::tests::frame_at(&writer, &segment, 3, 7, 7, 100);
        let kept = KeptSeal::of(&frame).unwrap();
        let suspended = Standing::Live {
            service: Service::Suspended { identity, fence: cut, cut, verified_through: 7, non_erase_at: None, retired_through: 0, relied_on: false, fence_sealed: Some(kept.digest().unwrap()) },
            quarantine: None,
            retired_move: None, unbound: false,
        };
        let read = render_standing_read(ScopeRef { database_id: db, writer_epoch: 4 }, &seen(4, &suspended, Some(&kept)), &pool, &cell, Replication::Standard).unwrap().unwrap();
        let SuspensionRead::Suspended(receipt) = read else {
            panic!("expected suspended read");
        };
        assert_eq!(receipt.fence_cut.as_ref().and_then(|c| c.position), Some(107), "the version, and not the log position");
        assert_eq!(receipt.sealed, custody_seal(frame.witness.bytes().as_deref()).unwrap(), "the read answers the seal kept with the fence");
        let told = receipt.cut_evidence.unwrap();
        assert_eq!(told.anchor, Some(proto::read_cut_evidence::Anchor::Record(proto::read_cut_evidence::Record {
            frame_digest: Bytes::copy_from_slice(&frame.digest()),
        })));
        assert_eq!(told.frame, Some(crate::protocol::seal_evidence::frame_evidence(&frame.frame).unwrap()), "with the frame that states it");
        assert_eq!(super::super::placed_ref(receipt.scope.as_ref()).map(|s| s.writer_epoch), Some(4));

        let other = render_standing_read(ScopeRef { database_id: db, writer_epoch: 3 }, &seen(4, &suspended, Some(&kept)), &pool, &cell, Replication::Standard).unwrap();
        assert!(matches!(other, Err(Reason::Suspended(_))), "a scope that is not the suspended one gets no receipt");

        let Standing::Live { service: Service::Suspended { identity, fence, cut, fence_sealed, .. }, .. } = suspended.clone() else {
            panic!("expected a suspension");
        };
        let resuming = Standing::Live {
            service: Service::Resuming {
                identity, retired_through: 4,
                selected: Box::new(rtdb_cell_registers::standing::ResumeSelection {
                    order: rtdb_cell_registers::standing::ResumeOrder {
                        key: ReceiptKey { issued_at_millis: 1, principal: "owner".into(), key: "resume".into() }, fingerprint: [0; 32], retry_key: vec![7; 16],
                    },
                    pool: pool.clone(), fence, cut, verified_through: 7, successor_epoch: 8, fence_sealed, sealed: None,
                    due: Default::default(),
                }),
            },
            quarantine: None,
            retired_move: None, unbound: false,
        };
        let read = |epoch| render_standing_read(ScopeRef { database_id: db, writer_epoch: epoch }, &seen(4, &resuming, Some(&kept)), &pool, &cell, Replication::Standard).unwrap();
        assert!(matches!(read(4), Ok(SuspensionRead::Suspended(_))), "the suspension is answered until its resume is done");
        assert!(matches!(read(3), Err(Reason::Gone(_))));
        assert!(matches!(read(5), Err(Reason::Suspended(_))), "the receipt of one scope is no answer for another");

        let resumed = suspended.after_restore(4).unwrap().expect("a restore ends the suspension");
        let ended = render_standing_read(ScopeRef { database_id: db, writer_epoch: 4 }, &seen(5, &resumed, None), &pool, &cell, Replication::Standard).unwrap();
        let Err(Reason::Gone(retired)) = ended else { panic!("the suspended epoch is retired, so its scope does not run") };
        assert_eq!(super::super::placed_ref(retired.current_scope.as_ref()).map(|scope| scope.writer_epoch), Some(5), "the database lives");

        let asked = ScopeRef { database_id: db, writer_epoch: 5 };
        let running = render_standing_read(asked, &seen(5, &resumed, None), &pool, &cell, Replication::Standard).unwrap().unwrap();
        let SuspensionRead::Running(scope) = running else {
            panic!("expected running read");
        };
        assert_eq!(super::super::placed_ref(Some(&scope)).map(|s| s.writer_epoch), Some(5));

        for (decision, cause) in [
            (TerminalDecision::Dropped { end_position: 9 }, GoneCause::Dropped),
            (TerminalDecision::Split { children: Vec::new(), end_position: 9, evidence_digest: [0; 32] }, GoneCause::Ended),
            (TerminalDecision::Lost { successor: uuid::Uuid::from_u128(8), end_position: 9 }, GoneCause::Lost),
        ] {
            let Err(Reason::Gone(told)) = render_standing_read(asked, &seen(5, &Standing::Ended(decision), None), &pool, &cell, Replication::Standard).unwrap() else {
                panic!("an ended database has no suspension");
            };
            assert_eq!(told.cause, i32::from(cause), "each end is told as what it is");
        }
    }
}

#[cfg(test)]
mod cell_tests;
