//! Translates hosted lifecycle proto requests into [`LifecycleRequest`] / [`LifecycleRead`]
//! for [`LifecycleDesk`] and renders [`LifecycleOutcome`] / [`LifecycleReadAnswer`] into proto
//! replies (Pass C §3.5, I09-48).

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use rtdb_cell::lifecycle::placement::InstallationCreate;
use rtdb_cell::lifecycle::desk::{
    CallerScope, DropScope, ForkEntry, ForkState, ForksView, LifecycleDesk, LifecycleRead, LifecycleReadAnswer, LifecycleReadRequest,
    LifecycleRequest, OutsiderStep, OwnOrder, TerminalReplay,
};
use rtdb_cell::lifecycle::fork_list_step::ForkGrowth;
use rtdb_cell_records::name::DatabaseName;
use rtdb_cell_records::standing::ReceiptKey;
use rtdb_cell_records::records::{
    Cell, DatabaseEnd, Db, DiscardedBirth, DropHolds, DropOrigin, ForkDiscard, HoldStatement,
    ForkDiscardFence, ForkDiscardTarget, ForkSource, LifecycleOutcome, NameRecord, NamedRecord, Pool, ScopeRef,
    ServingScope, TerminalSealEvidenceRecord,
};
use rtdb_cell_records::standing::{ResumeTarget, Service, Standing, SuspensionCut, SuspensionId, SuspensionParty, TerminalDecision};
use logkeeper_contract::effects::WallClock;
use rtdb_domain::tenant::TenantSelector;
use rtdb_log::sealed_frame::SealedBirth;
use rtdb_log::terminal_register::TerminalSource;
use rtdb_trust::{capability::Coverage, trust_roots::AdmittedCapability};
use rtdb_wire::admin::v1 as admin;
use rtdb_value::coord::TerminalCut;
use rtdb_value::error::{Anomaly, ForbiddenKind, Kind, Result};
use sha2::{Digest, Sha256};

use super::{Done, ForkedChild, Request, custody_seal};
use crate::protocol::proto::refusal::{GoneCause, Reason, Unsupported};
use crate::protocol::proto::{self, Empty};
use crate::protocol::{Outcome as Reply, SuspensionRead, gone, lifecycle::{refusal, unavailable}};

pub(super) struct LifecycleApi {
    desk: Arc<LifecycleDesk>,
    pool: Pool,
    wall: Arc<dyn WallClock>,
    placement: Arc<dyn rtdb_cell::lifecycle::placement::BirthPlacement>,

    pub(super) frame_facts: &'static dyn rtdb_history::frame_facts::FrameFacts,
    pub(super) replication: logkeeper_contract::Replication,
}

/// Who sends this call: it begins a suspension, ends one, or restores under one. Only the configured operator presents no capability.
fn sender(caller: &CallerScope, capability: Option<&AdmittedCapability>) -> SuspensionParty {
    match capability {
        Some(_) => SuspensionParty::caller(caller.principal()),
        None => SuspensionParty::operator(caller.principal()),
    }
}

impl LifecycleApi {
    pub(super) fn new(
        desk: Arc<LifecycleDesk>, pool: Pool, wall: Arc<dyn WallClock>, placement: Arc<dyn rtdb_cell::lifecycle::placement::BirthPlacement>,
        frame_facts: &'static dyn rtdb_history::frame_facts::FrameFacts,
    ) -> Arc<Self> {
        Self::with_replication(desk, pool, wall, placement, frame_facts, logkeeper_contract::Replication::Standard)
    }

    pub(super) fn with_replication(
        desk: Arc<LifecycleDesk>, pool: Pool, wall: Arc<dyn WallClock>, placement: Arc<dyn rtdb_cell::lifecycle::placement::BirthPlacement>,
        frame_facts: &'static dyn rtdb_history::frame_facts::FrameFacts,
        replication: logkeeper_contract::Replication,
    ) -> Arc<Self> {
        Arc::new(Self { desk, pool, wall, placement, frame_facts, replication })
    }


    fn now_millis(&self) -> i64 {
        self.wall.now().as_millis().max(0)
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

    pub(super) async fn resolve_name_for_db(&self, db: Db) -> Result<DatabaseName> {
        if let Some(binding) = self.desk.records().binding(self.desk.cell(), db).await?
            && let Some(name) = binding.birth.name.as_deref()
        {
            return DatabaseName::parse(name);
        }
        DatabaseName::parse(&db.to_string())
    }

    async fn fork_time_lower(&self, caller: &CallerScope, name: &DatabaseName) -> Result<i64> {
        match self
            .desk
            .read(
                caller,
                LifecycleReadRequest { name: name.clone(), pool: self.pool.clone(), read: LifecycleRead::fork_time() },
            )
            .await?
        {
            LifecycleReadAnswer::ForkTime { lo_micros, .. } => Ok(lo_micros),
            _ => Err(Anomaly::from_code(rtdb_cell_records::errors::READ_ANSWER, "Expected ForkTime answer")),
        }
    }

    pub(super) fn desk(&self) -> &LifecycleDesk { &self.desk }

    pub(super) fn pool(&self) -> &Pool { &self.pool }

    pub(super) fn installation_realm(&self) -> Result<rtdb_domain::names::CellName> {
        rtdb_domain::names::CellName::try_from(self.desk.cell().as_str().to_owned())
    }

    pub(super) async fn require_current_installation_actor(&self, actor: &rtdb_domain::tenant::TenantSelector) -> Result<()> {
        self.desk.records().require_current_actor(self.desk.cell(), actor).await
    }

    pub(super) async fn create_installation(
        &self,
        caller: &CallerScope,
        request: &admin::CreateInstallationRequest,
        actor: &rtdb_domain::tenant::TenantSelector,
    ) -> Reply<Done> {
        let name = DatabaseName::parse(&request.installation).map_err(|e| refusal(&e))?;
        let planned = match request.database_id.as_deref() {
            Some(bytes) => chosen_id(bytes).map_err(|e| refusal(&e))?,
            None => Db(uuid::Uuid::from_bytes(rtdb_effects::entropy::random_uuid_bytes())),
        };
        let statement = rtdb_history::lineage::BirthStatement::from_slice(&request.statement).ok_or_else(|| refusal(&Anomaly::from_code(
            rtdb_cell_records::errors::CONFIGURATION, "An installation's birth statement is exactly 32 bytes, not all zero",
        )))?;
        let (_, key) = self.fresh_receipt_key(caller);
        let req = InstallationCreate {
            name, database: planned, id_chosen: request.database_id.is_some(), actor: actor.clone(), statement,
        };
        match self.placement.create_installation(&key, req).await {
            Ok(outcome) => self.render_outcome(&outcome).await.unwrap_or_else(|e| Err(refusal(&e))),
            Err(error) => Err(refusal(&error)),
        }
    }

    pub(super) async fn delete_installation(
        &self,
        caller: &CallerScope,
        request: &admin::DeleteInstallationRequest,
        holds: HoldStatement,
    ) -> Reply<Done> {
        let name = DatabaseName::parse(&request.installation).map_err(|e| refusal(&e))?;
        let db = self.installed(&name, holds.dropped).await?;
        let holds = DropHolds::ordered(holds, db).map_err(|e| refusal(&e))?;
        let lo_micros = self.fork_time_lower(caller, &name).await.map_err(|e| refusal(&e))?;
        let record = self.desk.drop_record(lo_micros, DropOrigin {
            caller_label: caller.principal().as_bytes().to_vec(), retry: None, scope_epoch: Some(request.writer_epoch),
        }, holds);
        let (now, key) = self.fresh_receipt_key(caller);
        let req = LifecycleRequest::Drop {
            name,
            pool: self.pool.clone(),
            db,
            record,
            scope: DropScope::Ordinary,
            lost: None,
        };
        match self.desk.admit(caller, &key, now, req).await {
            Ok(outcome) => self.render_outcome(&outcome).await.unwrap_or_else(|e| Err(refusal(&e))),
            Err(error) => Err(refusal(&error)),
        }
    }

    /// The database that `name` serves or served in this pool, read from the cell's route and from the binding in the pool of
    /// that route. A name that a move just left is read again through its new route. `asked` is the database that the caller
    /// means. It decides what a name without a route is told, because a birth binds its name last.
    async fn installed(&self, name: &DatabaseName, asked: Db) -> Reply<Db> {
        let records = self.desk.records();
        for _ in 0..2 {
            let route = records.read_named_route(self.desk.cell(), name.as_str()).await.map_err(|error| refusal(&error))?;
            let Some(route) = route.map(|route| route.value) else {
                return Err(self.unserved(asked, |birth| birth.name.as_deref() == Some(name.as_str())).await);
            };
            let state = records.name(&route.pool, name.as_str()).await.map_err(|error| refusal(&error))?;
            match state.map(|observed| observed.value) {
                Some(NameRecord::Moved { .. }) => {}
                Some(NameRecord::Bound { db, .. } | NameRecord::Dropped { db }) if route.pool == self.pool => return Ok(db),
                Some(NameRecord::Bound { .. } | NameRecord::Dropped { .. }) =>
                    return Err(crate::cell::heads::moved(route.pool, route.generation)),
                Some(NameRecord::Retiring { db, .. }) => return Err(self.unserved(db, |_| true).await),
                None => return Err(self.unserved(route.database, |_| true).await),
            }
        }
        Err(unavailable())
    }

    /// The answer about a database that no head or name shows. It is gone only without a birth record, which disposal deletes
    /// last. While that record stands, the birth or the disposal is under way, and the caller asks again. `tells` says whether
    /// the caller may learn from the birth record that it stands.
    async fn unserved(&self, db: Db, tells: impl FnOnce(&NamedRecord) -> bool) -> Reason {
        match self.desk.records().binding(self.desk.cell(), db).await {
            Ok(Some(binding)) if tells(&binding.birth) => unavailable(),
            Ok(_) => gone(GoneCause::Unspecified),
            Err(error) => refusal(&error),
        }
    }

    pub(super) async fn authorize_copy_parent(
        &self, capability: &rtdb_trust::trust_roots::AdmittedCapability, actor: &rtdb_domain::tenant::TenantSelector, parent: Db,
    ) -> Reply<()> {
        let denied = || Reason::Forbidden(Empty {});
        let cell = self.desk.cell();
        let records = self.desk.records();
        let member = actor.member_in(capability.cell()).ok_or_else(denied)?;
        let binding = records.binding(cell, parent).await.map_err(|_| denied())?.ok_or_else(denied)?;
        if !binding.access.admits(Some(member)) { return Err(denied()); }
        let route = records.read_route(cell, parent).await.map_err(|_| denied())?.ok_or_else(denied)?;
        if route.value.pool != self.pool { return Err(denied()); }
        capability.authorize_copy_export(self.pool.as_str(), parent.0.into_bytes(), &binding.birth.feed_key,
            binding.access.explicit_ceilings(), actor.clone(), self.wall.now()).map_err(|_| denied())?;
        Ok(())
    }

    /// Whether a hosted caller may order something of `database`: its `actor` is in the audience that the birth recorded, and
    /// its grant covers that birth, compared by id and birth key and never by name. A database that this cell does not know
    /// has no audience, so a caller cannot tell it from another tenant's. Coverage of the whole cell says nothing about whose
    /// a database is.
    async fn reaches(
        &self, capability: &AdmittedCapability, actor: Option<&TenantSelector>, database: Db,
    ) -> Reply<bool> {
        let Some(member) = actor.and_then(|actor| actor.member_in(capability.cell())) else { return Ok(false) };
        let binding = self.desk.records().binding(self.desk.cell(), database).await.map_err(|error| refusal(&error))?;
        Ok(binding.is_some_and(|binding| binding.access.admits(Some(member))
            && capability.covers_database(database.0.into_bytes(), &binding.birth.feed_key)))
    }

    /// One page of the forks of the database in `scope`. A fork that nobody was given yet is named, because it holds data of
    /// this database. One in an audience that the caller is not in is only counted, also where its birth record is gone.
    async fn list_forks(
        &self, caller: &CallerScope, capability: Option<&AdmittedCapability>, actor: Option<&TenantSelector>,
        scope: ScopeRef, mut after: Option<Db>,
    ) -> Reply<proto::ForksPage> {
        use proto::forks_page::More;
        use rtdb_database::serving::AttachmentAccess;

        let fault = |error: Anomaly| refusal(&error);
        let name = self.resolve_name_for_db(scope.database_id).await.map_err(fault)?;
        let member = capability.and_then(|capability| actor.and_then(|actor| actor.member_in(capability.cell())));
        let mut page = proto::ForksPage::default();
        // Those behind the last one named. The next page counts them, because its cursor is an id that the caller was told.
        let mut trailing = 0;
        loop {
            let read = LifecycleReadRequest {
                name: name.clone(), pool: self.pool.clone(), read: LifecycleRead::Forks { db: scope.database_id, after },
            };
            let view = match self.desk.read(caller, read).await {
                Ok(LifecycleReadAnswer::Forks(Some(view))) => view,
                Ok(LifecycleReadAnswer::Forks(None)) => return Err(self.unserved(scope.database_id, |_| true).await),
                Ok(_) => return Err(unavailable()),
                Err(error) => return Err(refusal(&error)),
            };
            let more = render_growth(scope, &view, &self.pool, self.desk.cell()).unwrap_or_else(|error| Err(refusal(&error)))?;
            if page.more.is_none() || matches!(more, More::Open(_)) { page.more = Some(more); }
            if let Standing::Ended(TerminalDecision::Lost { successor, .. }) = &view.head.standing {
                page.successor = wire(Db(*successor));
            }
            for fork in &view.forks {
                let access = self.desk.records().binding(self.desk.cell(), fork.child).await.map_err(fault)?.map(|binding| binding.access);
                let attached = !matches!(&access, None | Some(AttachmentAccess::Closed));
                let named = capability.is_none() || access.is_some_and(|access| !attached || access.admits(member));
                if !named {
                    trailing += 1;
                    continue;
                }
                page.withheld += std::mem::take(&mut trailing);
                page.forks.push(render_fork(fork, attached));
            }
            let Some(next) = view.next else {
                page.withheld += trailing;
                return Ok(page);
            };
            if let Some(last) = page.forks.last() {
                page.next = last.database_id.clone();
                return Ok(page);
            }
            after = Some(next);
        }
    }

    /// Refuses a hosted caller that does not reach `database`, before anything of the database is read or changed. The
    /// refusal is the same for another tenant's database, one outside the grant, an unattached one, an unknown one and one
    /// whose disposal deleted its birth record. The configured operator presents no capability and belongs to no audience.
    pub(super) async fn require_reach(
        &self, capability: Option<&AdmittedCapability>, actor: Option<&TenantSelector>, database: Db,
    ) -> Reply<()> {
        match capability {
            Some(capability) if !self.reaches(capability, actor, database).await? => Err(Reason::Forbidden(Empty {})),
            _ => Ok(()),
        }
    }

    /// [`Self::require_reach`] for an order that keeps a receipt. Disposal deletes the birth record, so a repeat of the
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
        match self.require_reach(capability, actor, database).await {
            Err(Reason::Forbidden(_)) => self.require_own_order(key, order).await,
            answer => answer,
        }
    }

    /// Admits only a repeat of the caller's own order, which its receipt in this pool holds.
    async fn require_own_order(&self, key: &ReceiptKey, order: OwnOrder<'_>) -> Reply<()> {
        match self.desk.outsider(&self.pool, key, order).await.map_err(|error| refusal(&error))? {
            OutsiderStep::Replay => Ok(()),
            OutsiderStep::Expired => Err(refusal(&rtdb_cell_records::errors::receipt_expired())),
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
        &self, capability: Option<&AdmittedCapability>, actor: Option<&TenantSelector>, database: Db, error: &Anomaly,
    ) -> Reason {
        if !error.is(&Kind::Forbidden(ForbiddenKind::IdTaken)) { return refusal(error); }
        match self.require_reach(capability, actor, database).await {
            Ok(()) => Reason::DatabaseIdTaken(Empty {}),
            Err(refused) => refused,
        }
    }

    /// Refuses a split whose children were forked from a database in whose audience the hosted caller is not. The answers about
    /// the children would tell it of that database. The source is `split`'s own database or an ancestor of it, which the grant
    /// over the split database need not cover. The caller's own order is answered from its receipt after the source is gone.
    async fn require_split_source(
        &self, capability: Option<&AdmittedCapability>, actor: Option<&TenantSelector>, split: Db,
        source: Option<TerminalSource>, key: &ReceiptKey, order: OwnOrder<'_>,
    ) -> Reply<()> {
        let Some(capability) = capability else { return Ok(()) };
        let Some(source) = source.map(|source| source.database).filter(|source| *source != split) else { return Ok(()) };
        let member = actor.and_then(|actor| actor.member_in(capability.cell())).ok_or_else(|| Reason::Forbidden(Empty {}))?;
        let binding = self.desk.records().binding(self.desk.cell(), source).await.map_err(|error| refusal(&error))?;
        if binding.is_some_and(|binding| binding.access.admits(Some(member))) { return Ok(()); }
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

    /// What a reader of `db` is told of the `decision` that ended it. A lost database lives on in its successor, so it is
    /// never told as ended.
    async fn decided_end(&self, db: Db, decision: &TerminalDecision) -> Reason {
        let loss = match decision {
            TerminalDecision::Lost { .. } => match self.desk.records().loss_record(self.desk.cell(), db).await {
                Ok(loss) => loss,
                Err(error) => return refusal(&error),
            },
            TerminalDecision::Dropped { .. } | TerminalDecision::Sealed { .. } | TerminalDecision::Split { .. } => None,
        };
        told_end(db, &DatabaseEnd::decided(decision, loss))
    }

    /// The source that the birth record of `child` names. A hosted caller that asks for a fork of another source is refused,
    /// so it learns nothing of a child that is not the fork it asks about.
    async fn recorded_source(
        &self, capability: Option<&AdmittedCapability>, child: Db, parent: Db, cut: TerminalCut,
    ) -> Reply<Option<ForkSource>> {
        let record = self.desk.records().named(self.desk.cell(), child).await.map_err(|error| refusal(&error))?;
        let Some(record) = record else { return Ok(None) };
        match record.value.fork_source {
            source if capability.is_none() || source == Some(ForkSource { parent, cut }) => Ok(source),
            _ => Err(Reason::Forbidden(Empty {})),
        }
    }

    pub(super) async fn dispatch(
        &self, caller: &CallerScope, creator: Option<&rtdb_domain::tenant::TenantSelector>,
        capability: Option<&rtdb_trust::trust_roots::AdmittedCapability>, request: Request,
    ) -> Reply<Done> {
        let audience = |additional| {
            let creator = creator.cloned().ok_or_else(|| Anomaly::from_code(
                rtdb_cell_records::errors::ACCESS_DENIED, "Publication requires an authenticated creator",
            ))?;
            rtdb_domain::tenant::TenantSelectors::provision(creator, additional)
        };
        match request {
            Request::Create(req) => {
                Self::require_own_birth(capability, req.placement.database, &req.placement.feed_key)?;
                Self::require_own_name(capability, Some(&req.placement.name))?;
                let (_, key) = self.receipt_key(caller, &req.retry_key)?;
                let database = req.placement.database;
                let placement = req.placement.map_audience(audience).map_err(|error| refusal(&error))?;
                match self.placement.create(&key, placement).await {
                    Ok(outcome) => self.render_outcome(&outcome).await.unwrap_or_else(|e| Err(refusal(&e))),
                    Err(error) => Err(self.refused_birth(capability, creator, database, &error).await),
                }
            }
            Request::Drop(req) => {
                let (now, key) = self.receipt_key(caller, &req.retry_key)?;
                let database = req.scope.database_id;
                self.require_reach_or_own_order(capability, creator, database, &key, OwnOrder::Drop(database)).await?;
                match self.desk.admit_scoped_drop(
                    caller, &key, now, self.pool.clone(), database,
                    req.scope.writer_epoch, req.caller_label.to_vec(), req.holds,
                ).await {
                    Ok(outcome) => self.render_outcome(&outcome).await.unwrap_or_else(|e| Err(refusal(&e))),
                    Err(error) => Err(refusal(&error)),
                }
            }
            Request::Fork(req) => {
                let child = req.child;
                let parent_db = req.parent;
                let mode = req.mode.ok_or_else(|| Reason::Unsupported(Unsupported { feature: "mode".into() }))?;
                let now = self.now_millis();
                let key = req.retry_key.receipt_key(caller.principal());
                let cell_req = LifecycleRequest::PrepareFork {
                    parent: None,
                    parent_db,
                    child,
                    pool: self.pool.clone(),
                    cut: req.cut,
                    evidence: req.evidence.clone(),
                    filter: req.filter,
                    feed_key: req.feed_key,
                    history_window: None,
                    custody_edep: req.custody_edep,
                    statement: req.statement,
                    audience: req.audience,
                    purpose: req.purpose,
                };
                self.require_reach_or_own_order(capability, creator, parent_db, &key, OwnOrder::Request(&cell_req)).await?;
                if mode == proto::LifecycleMode::ReplayOnly {
                    let recorded = self.recorded_source(capability, child, parent_db, req.cut).await?;
                    let parent_name = self.resolve_name_for_db(parent_db).await.map_err(|e| refusal(&e))?;
                    let log_cut = Some((parent_db, req.cut, req.evidence));
                    let read_req = LifecycleReadRequest {
                        name: parent_name,
                        pool: self.pool.clone(),
                        read: LifecycleRead::ForkBirth { child, log_cut },
                    };
                    return match self.desk.read(caller, read_req).await {
                        Ok(LifecycleReadAnswer::ForkBirth(Some(bytes))) => {
                            let birth = SealedBirth::decode_with_replication(&bytes, self.replication).map_err(|e| refusal(&e))?;
                            let forked = birth.forked(self.frame_facts).map_err(|e| refusal(&e))?;
                            // The birth record is written after the birth. Until then only the signed birth names the parent.
                            if capability.is_some() && recorded.is_none()
                                && forked.and_then(|born| born.point()).is_none_or(|point| point.cut.basis.database.0 != parent_db.0.into_bytes())
                            {
                                return Err(Reason::Forbidden(Empty {}));
                            }
                            let terms = forked.map(|born| born.terms());
                            if req.statement.is_some_and(|sent| terms.is_none_or(|signed| signed.statement != sent))
                                || req.audience.is_some_and(|sent| terms.is_none_or(|signed| signed.audience != sent))
                            {
                                return Err(self.refused_birth(capability, creator, child, &Anomaly::from_code(
                                    rtdb_cell_records::errors::CLAIMED_ID_TAKEN,
                                    "The child id already belongs to a birth with another statement or audience",
                                )).await);
                            }
                            let birth = crate::protocol::seal_evidence::fork_birth(&birth).map_err(|e| refusal(&e))?;
                            let scope = ServingScope {
                                r#ref: ScopeRef { database_id: child, writer_epoch: 1 },
                                pool: self.pool.clone(),
                                cell: self.desk.cell().clone(),
                            };
                            Ok(Done::Forked(ForkedChild { child, scope: scope_proto(&scope), birth }))
                        }
                        Ok(LifecycleReadAnswer::ForkBirth(None)) => Err(Reason::NoDecision(Empty {})),
                        Ok(LifecycleReadAnswer::ForkEnded { end, birth, unread }) => {
                            let ours = capability.is_none() || recorded.is_some()
                                || self.ended_fork_of(&key, (parent_db, child), birth.as_deref()).await?;
                            Err(match end {
                                end if ours => told_end(child, &end),
                                // The birth that could not be read may name this parent, and a spent id is told for good.
                                DatabaseEnd::Dropped | DatabaseEnd::Ended if !unread => Reason::ForkIdSpent(Empty {}),
                                _ => Reason::NoDecision(Empty {}),
                            })
                        }
                        Ok(_) => Err(unavailable()),
                        Err(error) => Err(refusal(&error)),
                    };
                }
                match self.desk.admit(caller, &key, now, cell_req).await {
                    Ok(outcome) => self.render_outcome(&outcome).await.unwrap_or_else(|e| Err(refusal(&e))),
                    Err(error) => Err(self.refused_birth(capability, creator, child, &error).await),
                }
            }
            Request::DiscardFork(req) => {
                let child = req.child;
                let child_name = DatabaseName::parse(&child.to_string()).map_err(|e| refusal(&e))?;
                let now = self.now_millis();
                let key = req.retry_key.discard_receipt_key(caller.principal());
                let (parent, cut) = (req.parent, req.cut);
                let order = fork_discard_order(self.desk.cell(), &self.pool, child, &req.feed_key, &req.retry_key.wire_bytes());
                let target = ForkDiscardTarget {
                    parent: req.parent,
                    cut: req.cut,
                    filtered: req.filter.is_some(),
                    feed_key: req.feed_key.clone(),
                };
                let cell_req = LifecycleRequest::DiscardFork {
                    child: child_name,
                    pool: self.pool.clone(),
                    db: child,
                    order,
                    target,
                };
                self.require_reach_or_own_order(capability, creator, parent, &key, OwnOrder::Request(&cell_req)).await?;
                self.recorded_source(capability, child, parent, cut).await?;
                match self.desk.admit(caller, &key, now, cell_req).await {
                    Ok(outcome) => self.render_discard(&outcome, &req.feed_key, order).await.unwrap_or_else(|e| Err(refusal(&e))),
                    Err(error) => Err(refusal(&error)),
                }
            }
            Request::Attach(req) => {
                use crate::protocol::decode::cell::AttachAudience;
                use rtdb_cell::lifecycle::placement::PlacedAttachAudience;
                use rtdb_cell::lifecycle::copy_export::CopyExportProof;

                Self::require_own_name(capability, req.name.as_ref())?;
                let reservation = req.fork_retry_key.receipt_key(caller.principal());
                // The order names no parent. A grant over one database attaches only a fork of that database.
                if let Some(capability) = capability
                    && let Coverage::Database { id, .. } = capability.coverage()
                {
                    let parent = Db(uuid::Uuid::from_bytes(*id));
                    let fork = OwnOrder::Fork { parent, child: req.child };
                    let prepared = self.desk.records().named(self.desk.cell(), req.child).await.map_err(|error| refusal(&error))?
                        .and_then(|record| record.value.fork_source);
                    if prepared.is_some_and(|source| source.parent == parent) {
                        self.require_reach_or_own_order(Some(capability), creator, parent, &reservation, fork).await?;
                    } else {
                        // The caller's own fork, which disposal has deleted, or a child of somebody else.
                        self.require_own_order(&reservation, fork).await?;
                    }
                }
                let audience = match req.audience {
                    AttachAudience::Inherited(additional) => PlacedAttachAudience::Inherited(audience(additional)
                        .map_err(|error| refusal(&error))?),
                    AttachAudience::Fresh { audience, consent } => {
                        let actor = creator.cloned().ok_or_else(|| Reason::Forbidden(Empty {}))?;
                        let capability = capability.ok_or_else(|| Reason::Forbidden(Empty {}))?;
                        PlacedAttachAudience::Fresh { audience, proof: CopyExportProof {
                            actor, subject_public_key: consent.subject_public_key, signed_chain: capability.signed_chain().to_vec(),
                            signed_consent: consent.signed_statement,
                        } }
                    }
                };
                let request = rtdb_cell::lifecycle::placement::PlacedAttach {
                    child: req.child,
                    name: req.name,
                    reservation,
                    audience,
                    ceilings: req.ceilings,
                };
                match self.placement.attach(request).await {
                    Ok(outcome) => self.render_outcome(&outcome).await.unwrap_or_else(|e| Err(refusal(&e))),
                    Err(error) => Err(refusal(&error)),
                }
            }
            Request::Restore(req) => {
                let mode = req.mode.ok_or_else(|| Reason::Unsupported(Unsupported { feature: "mode".into() }))?;
                Self::require_own_name(capability, req.keep_name.as_ref())?;
                let (now, key) = self.receipt_key(caller, &req.retry_key)?;
                let cell_req = LifecycleRequest::Restore {
                    name: None,
                    pool: self.pool.clone(),
                    db: req.scope.database_id,
                    target: req.target,
                    statement: req.statement,
                    sender: sender(caller, capability),
                    custody_edep: req.custody_edep,
                    keep_as: req.keep_name,
                    history_window: None,
                };
                self.require_reach_or_own_order(capability, creator, req.scope.database_id, &key, OwnOrder::Request(&cell_req)).await?;
                if mode == proto::LifecycleMode::ReplayOnly {
                    return match self.desk.replay_restore(caller, &key, &cell_req).await {
                        Ok(Some(outcome)) => self.render_outcome(&outcome).await.unwrap_or_else(|e| Err(refusal(&e))),
                        Ok(None) => Err(Reason::NoDecision(Empty {})),
                        Err(error) => Err(refusal(&error)),
                    };
                }
                match self.desk.admit(caller, &key, now, cell_req).await {
                    Ok(outcome) => self.render_outcome(&outcome).await.unwrap_or_else(|e| Err(refusal(&e))),
                    Err(error) => Err(refusal(&error)),
                }
            }
            Request::SealTerminal(req) => {
                let db = req.evidence.database;
                let mode = req.mode.ok_or_else(|| Reason::Unsupported(Unsupported { feature: "mode".into() }))?;
                let requested_digest = req.evidence.digest();
                let source = req.evidence.split_source;
                let (now, key) = self.receipt_key(caller, &req.retry_key)?;
                let cell_req = LifecycleRequest::SealTerminal {
                    pool: self.pool.clone(),
                    db,
                    evidence: req.evidence,
                };
                self.require_reach_or_own_order(capability, creator, db, &key, OwnOrder::Request(&cell_req)).await?;
                self.require_split_source(capability, creator, db, source, &key, OwnOrder::Request(&cell_req)).await?;
                if mode == proto::LifecycleMode::ReplayOnly {
                    let name = self.resolve_name_for_db(db).await.map_err(|e| refusal(&e))?;
                    let read_req = LifecycleReadRequest {
                        name,
                        pool: self.pool.clone(),
                        read: LifecycleRead::ReplayTerminal { db },
                    };
                    return match self.desk.read(caller, read_req).await {
                        Ok(LifecycleReadAnswer::Terminal(TerminalReplay::Ended(decision))) => Err(self.decided_end(db, &decision).await),
                        Ok(LifecycleReadAnswer::Terminal(TerminalReplay::Gone)) => Err(self.unserved(db, |_| true).await),
                        Ok(LifecycleReadAnswer::Terminal(replay)) => {
                            render_terminal_replay(db, &replay).unwrap_or_else(|e| Err(refusal(&e)))
                        }
                        Ok(_) => Err(unavailable()),
                        Err(error) => Err(refusal(&error)),
                    };
                }
                match self.desk.admit(caller, &key, now, cell_req).await {
                    Ok(outcome) => self.render_terminal_outcome(db, &outcome, requested_digest).await.unwrap_or_else(|e| Err(refusal(&e))),
                    Err(error) => Err(refusal(&error)),
                }
            }
            Request::Suspend(req) => {
                let scope = req.scope;
                let identity = SuspensionId {
                    database_id: scope.database_id.0,
                    writer_epoch: scope.writer_epoch,
                    retry_key: req.retry_key.to_vec(),
                    began_by: sender(caller, capability),
                };
                let (now, key) = self.receipt_key(caller, &req.retry_key)?;
                let cell_req = LifecycleRequest::Suspend { pool: self.pool.clone(), db: scope.database_id, identity };
                self.require_reach_or_own_order(capability, creator, scope.database_id, &key, OwnOrder::Request(&cell_req)).await?;
                match self.desk.admit(caller, &key, now, cell_req).await {
                    Ok(outcome) => self.render_outcome(&outcome).await.unwrap_or_else(|e| Err(refusal(&e))),
                    Err(error) => Err(refusal(&error)),
                }
            }
            Request::ReadSuspension(req) => {
                let scope = req.0;
                self.require_reach(capability, creator, scope.database_id).await?;
                let name = self.resolve_name_for_db(scope.database_id).await.map_err(|e| refusal(&e))?;
                let read_req = LifecycleReadRequest {
                    name,
                    pool: self.pool.clone(),
                    read: LifecycleRead::Suspension { db: scope.database_id },
                };
                match self.desk.read(caller, read_req).await {
                    Ok(LifecycleReadAnswer::Head(Some(rtdb_cell::lifecycle::desk::HeadView { standing: Standing::Ended(decision), .. }))) =>
                        Err(self.decided_end(scope.database_id, &decision).await),
                    Ok(LifecycleReadAnswer::Head(Some(view))) => {
                        render_standing_read(scope, view.writer_epoch, &view.standing, &self.pool, self.desk.cell())
                            .unwrap_or_else(|error| Err(refusal(&error)))
                    }
                    Ok(LifecycleReadAnswer::Head(None)) => Err(self.unserved(scope.database_id, |_| true).await),
                    Ok(_) => Err(unavailable()),
                    Err(error) => Err(refusal(&error)),
                }
            }
            Request::ListForks(req) => {
                self.require_reach(capability, creator, req.scope.database_id).await?;
                self.list_forks(caller, capability, creator, req.scope, req.after).await.map(Done::ForksListed)
            }
            Request::Resume(req) => {
                let scope = req.scope;
                let (now, key) = self.receipt_key(caller, &req.retry_key)?;
                let cell_req = LifecycleRequest::Resume {
                    pool: self.pool.clone(),
                    db: scope.database_id,
                    suspension: ResumeTarget {
                        writer_epoch: scope.writer_epoch,
                        retry_key: req.suspension_retry_key.to_vec(),
                        by: sender(caller, capability),
                    },
                    expected_cut: req.expected,
                    retry_key: req.retry_key.to_vec(),
                };
                self.require_reach_or_own_order(capability, creator, scope.database_id, &key, OwnOrder::Request(&cell_req)).await?;
                match self.desk.admit(caller, &key, now, cell_req).await {
                    Ok(outcome) => self.render_outcome(&outcome).await.unwrap_or_else(|e| Err(refusal(&e))),
                    Err(error) => Err(refusal(&error)),
                }
            }
        }
    }

    async fn render_outcome(
        &self,
        outcome: &LifecycleOutcome,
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
                    let sealed = SealedBirth::decode_with_replication(birth_bytes, self.replication)?;
                    Some(crate::protocol::seal_evidence::birth_evidence(&sealed)?)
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
                let sealed_birth = SealedBirth::decode_with_replication(birth_bytes, self.replication)?;
                let birth = crate::protocol::seal_evidence::fork_birth(&sealed_birth)?;
                Done::Forked(ForkedChild { child: *child, scope: scope_proto(&scope), birth })
            }
            LifecycleOutcome::Dropped { database, record, .. } => {
                Done::Dropped(proto::Dropped {
                    database_id: wire(*database),
                    unreadable_by_micros: record.unreadable_by_micros,
                    caller_label: Some(Bytes::copy_from_slice(&record.origin.caller_label)),
                })
            }
            LifecycleOutcome::Restored { database, kept, receipt, .. } => {
                let receipt = receipt
                    .as_ref()
                    .ok_or_else(|| Anomaly::from_code(crate::protocol::errors::RESTORE_RECEIPT, "A restore answered no receipt"))?;
                let (restored, cut_evidence, marker_evidence) = match &receipt.restored {
                    Some(cut) => {
                        let signed = rtdb_log::sealed_frame::SealedRestore::decode_with_replication(&cut.sealed_restore, self.frame_facts, self.replication)?;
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
                                proof: Some(self.restore_cut_proof(receipt, &cut.proof).await.map_err(Anomaly::with_prior_use_unknown)?),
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
                Done::Restored(proto::RestoreDone {
                    restored,
                    cut_evidence,
                    marker_evidence,
                    kept_database_id: kept.map(wire),
                    predecessor: Some(scope_proto(&receipt.predecessor)),
                    successor: Some(scope_proto(&receipt.successor)),
                })
            }
            LifecycleOutcome::Suspended { identity, cut, sealed } => {
                Done::Suspended(render_suspension_receipt(identity, cut, sealed.as_deref(), &self.pool, cell)?)
            }
            LifecycleOutcome::Resumed { identity, successor_epoch, resumed_position, evidence } => {
                let db = Db(identity.database_id);
                let suspension = render_suspension_receipt(
                    identity, &evidence.suspension, evidence.fence_sealed.as_deref(), &evidence.pool, cell,
                )?;
                Done::Resumed(proto::ResumptionReceipt {
                    suspension: Some(suspension),
                    successor: Some(placed_scope(
                        ScopeRef { database_id: db, writer_epoch: *successor_epoch }, &evidence.pool, cell,
                    )),
                    retry_key: Bytes::copy_from_slice(&evidence.retry_key),
                    resumed_cut: Some(proto::Cut {
                        database_id: wire(db),
                        position: *resumed_position,
                        time_micros: evidence.cut.time_micros,
                    }),
                    sealed: crate::cell::lifecycle::custody_seal(evidence.sealed.as_deref())?,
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

    async fn restore_cut_proof(
        &self, receipt: &rtdb_cell_records::records::RestoreReceipt, proof: &rtdb_history::lineage::restore::RestoreCutProof,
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
            let imports = rtdb_cell::lifecycle::region_recovery::installer::RegionImports::new(
                self.desk.records().store().clone(), self.desk.cell().as_str().to_owned(),
            );
            let genesis = &birth.witness.genesis;
            if fork.child().uuid() != receipt.successor.r#ref.database_id.0
                || genesis.db.cell.as_str() != self.desk.cell().as_str()
                || !receipt.restored.as_ref().is_some_and(|cut| fork.point().is_some_and(|point| {
                    point.cut.basis.version() == cut.mark.cap && point.time_micros() == cut.mark.cap_time_micros
                }))
                || !matches!(genesis.predecessor, logkeeper_contract::Predecessor::Empty)
                || fork.open_import(genesis.base.0, birth.frame.opening.header.coordinates()?).is_none()
            {
                return Err(Anomaly::from_code(rtdb_cell_records::errors::READ_ANSWER,
                    "The imported opening does not belong to this restore").with_prior_use_unknown());
            }
            let proof = imports.restore_birth(fork, genesis.db.pool.name.as_str()).await?;
            return Ok(Proof::DeclaredLossBirth(rtdb_adapter_api::evidence::recovery_certificate::encode_birth(&proof)));
        }
        Ok(Proof::ForkBirth(crate::protocol::seal_evidence::fork_birth(&birth)?))
    }

    async fn render_discard(
        &self,
        outcome: &LifecycleOutcome,
        feed_key: &[u8],
        order: ForkDiscard,
    ) -> Result<Reply<Done>> {
        use proto::{discarded_fork_head::Birth, fork_discarded::Fence};
        let LifecycleOutcome::ForkDiscarded { child, pool, fence } = outcome else {
            return Ok(Err(unavailable()));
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
                    unreadable_by_micros: *unreadable_by_micros,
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
    ) -> Result<Reply<Done>> {
        let end_version = match outcome {
            LifecycleOutcome::TerminalSealed { end_version, .. } | LifecycleOutcome::TerminalSplit { end_version, .. } => {
                *end_version
            }
            _ => return Ok(Err(unavailable())),
        };
        let evidence = self.desk.records().read_terminal_evidence(self.desk.cell(), db, end_version).await?;
        if evidence.digest() != requested_digest {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::TERMINAL_SEAL, "The terminal receipt's evidence does not match the admitted request"));
        }
        render_terminal_sealed(db, &evidence).map(|reply| reply.map(Done::TerminalSealed))
    }
}

fn told_end(db: Db, end: &DatabaseEnd) -> Reason {
    crate::cell::heads::name_gone(rtdb_cell::head_evidence::NameGone::of_end(db, end))
}

/// Answers for the scope `asked`. A retired epoch is gone, whatever stands now, unless it is the suspended one: a caller that
/// asks what became of its suspension must not be told that its scope still runs. That refusal carries the scope of the
/// `current` epoch, so that nobody takes the database for an ended one. A suspension of another epoch is refused with its own
/// scope.
fn render_standing_read(asked: ScopeRef, current: u64, standing: &Standing, pool: &Pool, cell: &Cell) -> Result<Reply<Done>> {
    if let Standing::Live { service, .. } = standing
        && asked.writer_epoch <= service.retired_through()
        && service.suspension_identity().is_none_or(|identity| identity.writer_epoch != asked.writer_epoch)
    {
        return Ok(Err(Reason::Gone(proto::refusal::Gone {
            cause: GoneCause::Unspecified.into(), rescope: None,
            current_scope: Some(placed_scope(ScopeRef { writer_epoch: current, ..asked }, pool, cell)),
        })));
    }
    Ok(match standing {
        Standing::Live { service: Service::Suspended { identity, fence: cut, .. }, .. } if identity.writer_epoch != asked.writer_epoch => {
            Err(refusal(&Anomaly::suspended(
                *identity.database_id.as_bytes(), identity.writer_epoch, Some((cut.head_position, cut.time_micros)),
            ).with_context("pool", pool.as_str().into()).with_context("cell", cell.as_str().into())))
        }
        Standing::Live {
            service: Service::Suspended { identity, fence, fence_sealed, .. },
            ..
        } => Ok(Done::SuspensionRead(SuspensionRead::Suspended(
            render_suspension_receipt(identity, fence, fence_sealed.as_deref(), pool, cell)?,
        ))),
        // No sealed head carries it (`Standing::read_live` refuses one), so there is no receipt to answer yet.
        Standing::Live { service: Service::Suspending { .. }, .. } => Err(unavailable()),
        Standing::Live { service: Service::Resuming { identity, selected, .. }, .. } => {
            Ok(Done::SuspensionRead(SuspensionRead::Suspended(render_suspension_receipt(
                identity, &selected.fence, selected.fence_sealed.as_deref(), &selected.pool, cell,
            )?)))
        }
        Standing::Live { service: Service::Serving { .. }, .. } => {
            Ok(Done::SuspensionRead(SuspensionRead::Running(placed_scope(asked, pool, cell))))
        }
        Standing::Ended(decision) => Err(told_end(asked.database_id, &DatabaseEnd::decided(decision, None))),
    })
}

/// Whether another fork can begin. A database that has not ended is judged for the scope `asked` as a read of its suspension
/// is, so a page never answers for another suspension than the pages before it.
fn render_growth(asked: ScopeRef, view: &ForksView, pool: &Pool, cell: &Cell) -> Result<Reply<proto::forks_page::More>> {
    use proto::forks_page::More;

    let receipt = if view.head.standing.is_ended() { None } else {
        match render_standing_read(asked, view.head.writer_epoch, &view.head.standing, pool, cell)? {
            Ok(Done::SuspensionRead(SuspensionRead::Suspended(receipt))) => Some(receipt),
            Ok(_) => None,
            Err(reason) => return Ok(Err(reason)),
        }
    };
    Ok(Ok(match (view.growth, receipt) {
        (ForkGrowth::Never, _) => More::Never(Empty {}),
        (ForkGrowth::Paused, Some(receipt)) => More::Suspended(receipt),
        (ForkGrowth::Paused | ForkGrowth::Open, _) => More::Open(Empty {}),
    }))
}

fn render_fork(fork: &ForkEntry, attached: bool) -> proto::ForkListing {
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

fn render_suspension_receipt(
    identity: &SuspensionId,
    cut: &SuspensionCut,
    sealed: Option<&[u8]>,
    pool: &Pool,
    cell: &Cell,
) -> Result<proto::SuspensionReceipt> {
    let db = Db(identity.database_id);
    let database_id = wire(db);
    let anchor = if cut.head_position == 0 {
        Some(proto::read_cut_evidence::Anchor::Genesis(Empty {}))
    } else {
        cut.frame_digest.map(|digest| proto::read_cut_evidence::Anchor::Record(proto::read_cut_evidence::Record {
            frame_digest: Bytes::copy_from_slice(&digest),
        }))
    };
    Ok(proto::SuspensionReceipt {
        scope: Some(placed_scope(ScopeRef { database_id: db, writer_epoch: identity.writer_epoch }, pool, cell)),
        retry_key: Bytes::copy_from_slice(&identity.retry_key),
        fence_cut: Some(proto::Cut {
            database_id,
            position: cut.head_position,
            time_micros: cut.time_micros,
        }),
        fence_head_version: cut.head_version,
        cut_evidence: anchor.map(|anchor| proto::ReadCutEvidence { frame: None, anchor: Some(anchor), sealed: None, certificate: None }),
        sealed: crate::cell::lifecycle::custody_seal(sealed)?,
    })
}

fn render_terminal_replay(db: Db, replay: &TerminalReplay) -> Result<Reply<Done>> {
    match replay {
        TerminalReplay::NoDecision => Ok(Err(Reason::NoDecision(Empty {}))),
        TerminalReplay::Sealed { evidence, .. } | TerminalReplay::Split { evidence, .. } => {
            render_terminal_sealed(db, evidence).map(|reply| reply.map(Done::TerminalSealed))
        }
        TerminalReplay::Ended(decision) => Ok(Err(told_end(db, &DatabaseEnd::decided(decision, None)))),
        // Only the birth record tells whether an absent head is an end (`LifecycleApi::unserved`).
        TerminalReplay::Gone => Ok(Err(unavailable())),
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
        .ok_or_else(|| Anomaly::from_code(crate::protocol::errors::DATABASE_ID, "A installation's database id is 16 nonzero bytes"))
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

    #[test]
    fn standing_read_maps_suspended_and_serving_cleanly() {
        let db = Db(uuid::Uuid::from_u128(1));
        let pool = Pool::new("p");
        let cell = Cell::new("c");
        let identity = SuspensionId { database_id: db.0, writer_epoch: 4, retry_key: vec![9; 16], began_by: rtdb_cell_records::standing::SuspensionParty::caller("owner") };
        let cut = SuspensionCut { head_position: 7, head_version: 6, time_micros: Some(7), frame_digest: Some([3; 32]) };
        let writer = logkeeper_contract::Signer::generate().unwrap();
        let segment = crate::protocol::seal_evidence::tests::genesis(&writer, 1, logkeeper_contract::Predecessor::Empty);
        let kept = rtdb_log::writer_seal::WriterSeal {
            seal: Some(crate::protocol::seal_evidence::tests::seal(&writer, &segment, 3, 7, [1; 32], [2; 32], 7)), genesis: segment,
        };
        let suspended = Standing::Live {
            service: Service::Suspended { identity, fence: cut, cut, verified_through: 7, non_erase_at: None, retired_through: 0, relied_on: false, fence_sealed: kept.bytes() },
            quarantine: None,
            retired_move: None,
        };
        let read = render_standing_read(ScopeRef { database_id: db, writer_epoch: 4 }, 4, &suspended, &pool, &cell).unwrap().unwrap();
        let Done::SuspensionRead(SuspensionRead::Suspended(receipt)) = read else {
            panic!("expected suspended read");
        };
        assert_eq!(receipt.fence_cut.as_ref().map(|c| c.position), Some(7));
        assert_eq!(receipt.sealed, crate::cell::lifecycle::custody_seal(kept.bytes().as_deref()).unwrap(), "the read answers the seal kept with the fence");
        assert_eq!(receipt.cut_evidence.unwrap().anchor, Some(proto::read_cut_evidence::Anchor::Record(proto::read_cut_evidence::Record {
            frame_digest: vec![3; 32].into(),
        })));
        assert_eq!(super::super::placed_ref(receipt.scope.as_ref()).map(|s| s.writer_epoch), Some(4));

        let other = render_standing_read(ScopeRef { database_id: db, writer_epoch: 3 }, 4, &suspended, &pool, &cell).unwrap();
        assert!(matches!(other, Err(Reason::Suspended(_))), "a scope that is not the suspended one gets no receipt");

        let resumed = suspended.after_restore(4).unwrap().expect("a restore ends the suspension");
        let ended = render_standing_read(ScopeRef { database_id: db, writer_epoch: 4 }, 5, &resumed, &pool, &cell).unwrap();
        let Err(Reason::Gone(retired)) = ended else { panic!("the suspended epoch is retired, so its scope does not run") };
        assert_eq!(super::super::placed_ref(retired.current_scope.as_ref()).map(|scope| scope.writer_epoch), Some(5), "the database lives");

        let asked = ScopeRef { database_id: db, writer_epoch: 5 };
        let running = render_standing_read(asked, 5, &resumed, &pool, &cell).unwrap().unwrap();
        let Done::SuspensionRead(SuspensionRead::Running(scope)) = running else {
            panic!("expected running read");
        };
        assert_eq!(super::super::placed_ref(Some(&scope)).map(|s| s.writer_epoch), Some(5));

        for (decision, cause) in [
            (TerminalDecision::Dropped { end_position: 9 }, GoneCause::Dropped),
            (TerminalDecision::Split { children: Vec::new(), end_position: 9, evidence_digest: [0; 32] }, GoneCause::Ended),
            (TerminalDecision::Lost { successor: uuid::Uuid::from_u128(8), end_position: 9 }, GoneCause::Lost),
        ] {
            let Err(Reason::Gone(told)) = render_standing_read(asked, 5, &Standing::Ended(decision), &pool, &cell).unwrap() else {
                panic!("an ended database has no suspension");
            };
            assert_eq!(told.cause, i32::from(cause), "each end is told as what it is");
        }
    }
}

#[cfg(test)]
mod cell_tests;
