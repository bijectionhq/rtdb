//! Creation, fork preparation, attachment and discard.

use rtdb_value::error::public;
use std::convert::Infallible;
use std::time::Duration;
use rtdb_effects::plan::{drive, lent};
use rtdb_store::register::Db;
use rtdb_store::register::{CasOutcome, Tagged};
use rtdb_storage_encoding::coord::Lsn;
use rtdb_value::error::{Anomaly, Result};
use rtdb_history::attachment::tenant_access::TenantAccess;
use rtdb_history::attachment::access::AttachmentAccess;
use super::*;
use rtdb_cell_records::outcome::Outcome;
use rtdb_fold_contract::obligations::{Disposition, EndDisposition};
use crate::lifecycle::desk::{GenesisDatabase, IdClaim};
use rtdb_cell_registers::ended_name::{BoundHead, NameNext, name_next};
use rtdb_cell_registers::name::DatabaseName;
use rtdb_cell_registers::records::{ForkSource, LifecycleOutcome, NamedRecord, Rebuildable, RouteClaim};
use crate::seat::SeatKind;
use crate::residency::Tenancy;
use rtdb_cell_registers::standing::{Standing, StandingEvent, TerminalDecision};
use rtdb_cell_records::head_look::told_end::{EndKind, read_end};
use super::bind_run::{self, Unborn};
use super::create_run;
use super::verbs::{ended, quarantined_during};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod birth_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod birth_w46_step;

fn unsigned_birth() -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::SEAL_UNAVAILABLE, "The writer has not signed the birth yet")
}

pub(super) fn birth_conflict(db: Db) -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::CLAIMED_ID_BOUND, format!("{db} is already bound to another name"))
}

/// Whether the record `bound` is the one that the birth of `named` writes.
fn same_birth(bound: &NamedRecord, named: &NamedRecord) -> bool {
    birth_step::same_terms(
        bound.name == named.name, bound.fork_source == named.fork_source,
        bound.birth_access == named.birth_access, bound.statement == named.statement,
        bound.audience_seed == named.audience_seed,
        bound.succeeds == named.succeeds, bound.succeeds_at == named.succeeds_at,
    )
}

pub(super) fn fork_id_spent(child: Db) -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::FORK_ID_SPENT,
        format!("{child} is spent: no fork exists under this id and none ever will; fork under another id"))
}

fn standing_bound_tag(standing: Option<&Standing>) -> (birth_step::StandingBoundTag, Option<Db>) {
    match standing {
        None => (birth_step::StandingBoundTag::Absent, None),
        Some(Standing::Live { .. }) => (birth_step::StandingBoundTag::Live, None),
        // Both ended with nothing that carries the data on.
        Some(Standing::Ended(TerminalDecision::Unborn | TerminalDecision::Dropped { .. })) => (birth_step::StandingBoundTag::Dropped, None),
        Some(Standing::Ended(TerminalDecision::Sealed { .. })) => (birth_step::StandingBoundTag::Sealed, None),
        Some(Standing::Ended(TerminalDecision::Lost { successor, .. })) => (birth_step::StandingBoundTag::Lost, Some(Db(*successor))),
    }
}

/// What the head of a database says of the name that was just bound to it.
fn bound_head(standing: Option<&Standing>) -> BoundHead<Db> {
    let (tag, successor) = standing_bound_tag(standing);
    match birth_step::bound_head_kind(tag) {
        birth_step::BoundHeadKind::Absent => BoundHead::Absent,
        birth_step::BoundHeadKind::Living => BoundHead::Living,
        birth_step::BoundHeadKind::Dropped => BoundHead::Ended { end: read_end(EndKind::Terminal { named: false }), successor: None },
        birth_step::BoundHeadKind::Sealed => BoundHead::Ended { end: read_end(EndKind::Terminal { named: true }), successor: None },
        birth_step::BoundHeadKind::Lost => BoundHead::Ended { end: read_end(EndKind::Lost { succeeded: true }), successor },
    }
}

/// What leads to a database once its birth is published.
#[derive(Clone, Copy)]
enum Publication<'a> {
    /// The name of a create or of a fork.
    Name(&'a str),
    /// The name of an attached fork, or its route alone.
    /// It leads to the database already: a name that a stopped attempt bound, or the End of a lost database that names this one
    /// as its successor.
    Standing(Option<&'a str>),
}

impl<'a> Publication<'a> {
    fn name(self) -> Option<&'a str> {
        match self {
            Self::Name(name) => Some(name),
            Self::Standing(name) => name,
        }
    }
}

/// What a caller hears of a publication that did not end with "born".
fn unborn(db: Db, unborn: Unborn<Anomaly>) -> Anomaly {
    use birth_step::{BirthRefusal, Unpublished};
    let why = match unborn {
        Unborn::Over => Unpublished::Over,
        Unborn::Moving => Unpublished::Moving,
        Unborn::Unsettled => Unpublished::Unsettled,
        Unborn::Failed(error) => Unpublished::Failed(error),
    };
    match birth_step::unborn_step(why) {
        BirthRefusal::LifecycleConflict => Anomaly::from_code(
            rtdb_cell_registers::errors::LIFECYCLE_CONFLICT, format!("{db} ended before its birth was published; retry"),
        ),
        BirthRefusal::ActOutcome => Anomaly::from_code(
            rtdb_cell_registers::errors::ACT_OUTCOME, format!("{db}: whether the birth was published is unknown; retry"),
        ),
        BirthRefusal::Propagate(error) => error,
    }
}

enum BirthStart {
    Published(Born),
    Attempt(BirthAdmission),
}

impl LifecycleActs {
    /// Births `db` under its turn, records its create-only birth binding and claims the pool name and route.
    /// It then reports the exact `Sealed` birth and runs hygiene. There is no cover: nothing stood before a birth. A
    /// declared loss's successor takes the lost database's name only once the loss is sealed.
    pub(super) async fn execute_birth(
        &self,
        db: Db,
        plan: BirthPlan,
        named: NamedRecord,
        claim: IdClaim,
    ) -> Result<Born> {
        let born = {
            let tenancy = self.residency.tenancy(db);
            let _turn = tenancy.lock_turn().await;
            self.birth_under_turn(db, &tenancy, plan, named, claim).await
        };

        born
    }

    async fn birth_under_turn(
        &self,
        db: Db,
        tenancy: &Tenancy,
        plan: BirthPlan,
        named: NamedRecord,
        claim: IdClaim,
    ) -> Result<Born> {
        let takes_name = !matches!(plan, BirthPlan::LossSuccessor { .. });
        let name = named.name.as_deref().ok_or_else(|| {
            Anomaly::from_code(rtdb_cell_registers::errors::NAME_TRANSITION, "A named birth requires a name")
        })?;
        let admission = match self.prepare_birth(db, tenancy, name, &named, claim, takes_name).await? {
            BirthStart::Published(born) => return Ok(born),
            BirthStart::Attempt(admission) => admission,
        };
        let order = create_run::Order {
            fresh: admission == BirthAdmission::Fresh, records: claim != IdClaim::Genesis, names: takes_name,
        };
        let named = &named;
        let port = |(act, mut plan): (_, Option<BirthPlan>)| async move {
            let told = self.create_act(db, act, name, named, admission, &mut plan).await;
            let reply = match told {
                Ok(reply) => reply,
                Err(error) => create_run::Told::Failed(error),
            };
            Ok::<_, Infallible>((reply, plan))
        };
        let attempt = drive(lent(create_run::begin(order), Some(plan)), port);
        // The arm, the record, the birth and the publication spend the same bound. It is polled first, so an attempt that
        // slept past it issues no further write.
        let Ok((attempted, _)) = tokio::select! {
            biased;
            outlived = self.heads.birth_outlived() => return Err(outlived),
            attempted = attempt => attempted,
        };
        let completed = attempted.map_err(|why| match why {
            create_run::Unborn::Failed(error) => error,
            create_run::Unborn::Odd => Anomaly::from_code(
                rtdb_cell_registers::errors::ACT_ANSWER, format!("{db}: an act of the birth was answered as another one"),
            ),
        })?;
        self.complete_birth(db, tenancy, takes_name, completed).await
    }

    async fn prepare_birth(
        &self, db: Db, tenancy: &Tenancy, name: &str, named: &NamedRecord, claim: IdClaim, takes_name: bool,
    ) -> Result<BirthStart> {
        if claim == IdClaim::Genesis {
            self.claim_genesis_birth(db, name, named).await?;
        }
        let already_bound = takes_name
            && self.records.name(&self.pool, name).await?.and_then(|observed| observed.value.serving()) == Some(db);
        let admission = match birth_step::birth_admission_kind(claim == IdClaim::First, already_bound) {
            birth_step::BirthAdmissionTag::Fresh => BirthAdmission::Fresh,
            birth_step::BirthAdmissionTag::Replay => BirthAdmission::Replay,
        };
        if birth_step::check_replay(takes_name, claim == IdClaim::Genesis, admission == BirthAdmission::Replay)
            && let Some(born) = self.replay_birth(db, tenancy, named, already_bound).await?
        {
            return Ok(BirthStart::Published(born));
        }
        Ok(BirthStart::Attempt(admission))
    }

    /// Compare the recorded terms even if the name is not yet bound.
    /// Once published, opening the cold root again would reject a database whose writer has advanced.
    async fn replay_birth(&self, db: Db, tenancy: &Tenancy, named: &NamedRecord, already_bound: bool) -> Result<Option<Born>> {
        let Some(bound) = self.records.named(&self.cell, db).await? else { return Ok(None) };
        if !same_birth(&bound.value, named) { return Err(birth_conflict(db)); }
        if !already_bound { return Ok(None); }
        let Some(head) = self.heads.head_view(db).await? else { return Ok(None) };
        if !birth_step::published_head(head.standing.is_ended(), head.standing.is_unbound()) { return Ok(None); }
        let (head, birth_bytes) = match self.heads.birth_evidence(db).await? {
            Some(proof) => (head, proof),
            None => {
                // Publication can have succeeded just before the first writer was interrupted.
                self.sign_birth(db, tenancy, head.version).await?;
                let proof = self.heads.birth_evidence(db).await?.ok_or_else(unsigned_birth)?;
                let head = self.heads.head_view(db).await?.ok_or_else(rtdb_log::no_head)?;
                if head.standing.is_ended() { return Err(Anomaly::ended()); }
                (head, proof)
            }
        };
        Ok(Some(Born {
            version: head.version, lsn: head.position.0, writer_epoch: head.writer_epoch, birth_bytes, loss_cut: None,
        }))
    }

    async fn complete_birth(
        &self, db: Db, tenancy: &Tenancy, takes_name: bool,
        completed: create_run::Borne<Option<crate::dues::due_queue::ArmedTimer>, Born>,
    ) -> Result<Born> {
        let create_run::Borne { timer, birth: mut born, cleared } = completed;
        if birth_step::clear_unbound_timer_needed(cleared, timer.is_some())
            && let Some(armed) = &timer
        {
            let _ = self.heads.clear_unbound_birth(armed).await;
        }
        if birth_step::post_birth_wake_needed(takes_name, born.birth_bytes.is_empty()) {
            self.wake_for_birth(db, tenancy, &mut born).await?;
        }
        if !birth_step::may_report_birth(takes_name, born.birth_bytes.is_empty()) { return Err(unsigned_birth()); }
        let exact = self.heads.derive(db, Disposition::Parked).await?;
        self.due_reporter.report(db.0, self.report_position(&self.residency.tenancy(db), false, born.writer_epoch, born.version, Lsn(born.lsn)), &exact).await?;
        self.heads.run_hygiene(db).await?;
        Ok(born)
    }

    async fn wake_for_birth(&self, db: Db, tenancy: &Tenancy, born: &mut Born) -> Result<()> {
        let _permit = self.residency.admit_wake(db)?;
        if matches!(
            self.wake_locked(db, tenancy, &super::WakeBasis::Ordinary, SeatKind::Serving, None).await?,
            Outcome::Writing { .. }
        ) {
            if let Some(birth_bytes) = self.heads.birth_evidence(db).await? {
                born.birth_bytes = birth_bytes;
            }
            if let Some(head) = self.heads.head_view(db).await? {
                born.writer_epoch = head.writer_epoch;
            }
        }
        Ok(())
    }

    /// Carries out one act of an attempt to bear `db`. An error says nothing of whether a write landed. The birth signs the
    /// terms of the record that is written, and nothing else can give it terms.
    async fn create_act(
        &self, db: Db, act: create_run::Act, name: &str, named: &NamedRecord, admission: BirthAdmission, plan: &mut Option<BirthPlan>,
    ) -> Result<create_run::Told<Option<crate::dues::due_queue::ArmedTimer>, Born, Anomaly>> {
        use create_run::{Act, Told};
        Ok(match act {
            // A retry over a bound name arms it too. It writes the birth root again, and the database can be dropped and
            // disposed of on another node meanwhile. The timer ends no database whose name binds it.
            Act::Arm => Told::Armed(self.heads.arm_unbound_birth(db).await?),
            // A first claim leaves no record under an id that storage has already.
            Act::Check => {
                self.heads.require_unused_media(db).await?;
                Told::Unused
            }
            // The record takes the id against an import from a lost region, it fixes the access that the birth signs, and it
            // says which loss an unborn or unnamed successor waits for.
            Act::Record => {
                self.record_birth(db, named).await?;
                Told::Recorded
            }
            Act::Bear => {
                let plan = plan.take().ok_or_else(|| Anomaly::from_code(
                    rtdb_cell_registers::errors::ACT_ANSWER, format!("{db}: one attempt was asked for two births"),
                ))?;
                let born = self.heads.birth(db, plan, named.terms(db)?, admission).await?;
                Told::Born(born)
            }
            Act::Publish => {
                self.bind_born(db, name).await?;
                Told::Published
            }
        })
    }

    /// Takes `name` off `db` as [`name_next`] says, by the head that was read after `db` took it. The caller holds the turn of
    /// `db`.
    async fn give_name_back(&self, db: Db, name: &str, standing: Option<&Standing>) -> Result<()> {
        match name_next(bound_head(standing)) {
            NameNext::Serves | NameNext::Keep => {}
            NameNext::Free => self.records.drop_name(&self.pool, name, db).await?,
            NameNext::PassOn(successor) => {
                let cut = rtdb_cell_registers::records::LossRecord::decided(successor, self.heads.surviving_cut(successor).await?);
                self.write_name(super::NameWrite::Succeed {
                    name: DatabaseName::parse(name)?, lost: db, successor, loss_cut: Some(cut),
                }).await?;
            }
        }
        Ok(())
    }

    /// Binds `name` to the born `db`, claims its route and publishes its birth ([`bind_run`]).
    async fn bind_born(&self, db: Db, name: &str) -> Result<()> {
        self.publish_birth(db, Publication::Name(name)).await.map_err(|why| unborn(db, why))
    }

    /// Publishes a birth whose name or End leads to `db` already, where the attempt that bore it stopped before it did. A name
    /// that leads to an ended `db` is given back. A `db` that ended, or that left this pool, has nothing to publish here.
    pub(super) async fn publish_standing(&self, db: Db, name: Option<&str>) -> Result<()> {
        match self.publish_birth(db, Publication::Standing(name)).await {
            Ok(()) | Err(Unborn::Over) => Ok(()),
            Err(Unborn::Failed(error))
                if birth_step::standing_publish_ignores_error(error.is_gone(), super::left_this_pool(&error)) =>
            {
                Ok(())
            }
            Err(why) => Err(unborn(db, why)),
        }
    }

    async fn publish_birth(&self, db: Db, way: Publication<'_>) -> std::result::Result<(), Unborn<Anomaly>> {
        let port = |act| async move {
            Ok::<_, Infallible>(self.publish_act(db, way, act).await.unwrap_or_else(bind_run::Told::Failed))
        };
        let Ok(end) = drive(bind_run::begin(matches!(way, Publication::Standing(_))), port).await;
        end
    }

    async fn publish_act_bind(&self, db: Db, way: Publication<'_>) -> Result<bind_run::Told<(u64, Standing), Option<Standing>, Anomaly>> {
        if !matches!(way, Publication::Standing(_)) { crate::lifecycle::may_stand(); }
        match way {
            Publication::Name(name) =>
                self.records.bind_name(&self.cell, &self.pool, name, db, RouteClaim::Claim).await?,
            Publication::Standing(_) => {}
        }
        Ok(bind_run::Told::Bound)
    }

    async fn publish_act_look(&self, db: Db, way: Publication<'_>) -> Result<bind_run::Told<(u64, Standing), Option<Standing>, Anomaly>> {
        use bind_run::{Found, Told};
        let view = match way {
            Publication::Name(_) | Publication::Standing(_) => self.heads.head_view(db).await?,
        };
        let Some(view) = view else { return Ok(Told::Found(Found::Over(None))) };
        if view.standing.is_ended() { return Ok(Told::Found(Found::Over(Some(view.standing)))); }
        if !view.standing.is_unbound() { return Ok(Told::Found(Found::Published)); }
        Ok(Told::Found(Found::Unpublished((view.version, view.standing))))
    }

    async fn publish_act_seal(
        &self, db: Db, version: u64, standing: Standing,
    ) -> Result<bind_run::Told<(u64, Standing), Option<Standing>, Anomaly>> {
        use bind_run::Told;
        let publish = SealOp::CommitStanding { expected_version: version, next_standing: standing.bound() };
        match self.heads.apply_seal(db, publish).await.map_err(Anomaly::from) {
            Ok(SealOutcome::Sealed { .. }) => Ok(Told::Published),
            Ok(SealOutcome::Equivocated(_)) => Err(quarantined_during("the publication of a birth")),
            Err(error) if error.code == rtdb_log::errors::HEAD_MOVED => Ok(Told::Moved),
            Err(error) => Err(error),
        }
    }

    /// Carries out one act of a publication. An error says nothing of whether a write landed.
    async fn publish_act(
        &self, db: Db, way: Publication<'_>, act: bind_run::Act<(u64, Standing), Option<Standing>>,
    ) -> Result<bind_run::Told<(u64, Standing), Option<Standing>, Anomaly>> {
        use bind_run::{Act, Told};
        match act {
            Act::Bind => self.publish_act_bind(db, way).await,
            Act::Look => self.publish_act_look(db, way).await,
            Act::Publish((version, standing)) => self.publish_act_seal(db, version, standing).await,
            Act::GiveBack(standing) => {
                if let Some(name) = way.name() { self.give_name_back(db, name, standing.as_ref()).await?; }
                Ok(Told::GivenBack)
            }
        }
    }

    /// Gives the born `db` the name that its create reserved, where the attempt stopped before it. The first writer signs
    /// the birth. `false` when another database holds the name or the pool closed: a retry of the create cannot finish then
    /// either. The caller holds the turn of `db`.
    pub(super) async fn finish_birth_locked(&self, db: Db, name: &str, view: &super::HeadView) -> Result<bool> {
        match self.bind_born(db, name).await {
            Ok(()) => {}
            Err(refused) if birth_step::finish_birth_conflict_returns_false(
                refused.has_detail(public::NAME_TAKEN),
                refused.has_detail(public::POOL_CLOSED),
            ) => return Ok(false),
            Err(error) => return Err(error),
        }
        let exact = self.heads.derive(db, self.standing_disposition(db)).await?;
        self.due_reporter.report(db.0, self.report_position(&self.residency.tenancy(db), false, view.writer_epoch, view.version, view.position), &exact).await?;
        self.heads.run_hygiene(db).await?;
        Ok(true)
    }

    /// Whether a create may still be born in this pool.
    pub(super) async fn births_open(&self) -> Result<bool> {
        match self.records.require_open_route_pool(&self.cell, &self.pool).await {
            Ok(()) => Ok(true),
            Err(refused) if refused.has_detail(public::POOL_CLOSED) => Ok(false),
            Err(error) => Err(error),
        }
    }

    async fn claim_genesis_birth(&self, db: Db, name: &str, named: &NamedRecord) -> Result<()> {
        let name = DatabaseName::parse(name)?;
        let access = named.birth_access.as_ref().ok_or_else(|| {
            Anomaly::from_code(rtdb_cell_registers::errors::CONFIGURATION, "A genesis birth requires creator access")
        })?;
        let statement = named.statement.ok_or_else(|| {
            Anomaly::from_code(rtdb_cell_registers::errors::CONFIGURATION, "A genesis birth requires a birth statement")
        })?;
        let declaration = GenesisDatabase::require_pending(&self.records, &self.cell, &self.pool, &name, db, access, statement).await?;
        let claim = self.heads.require_unused_media(db).await;
        if claim.is_ok() {
            let _ = self.records.create_named(&self.cell, db, named).await?;
        }
        // The birth binding precedes storage writes so a replica can distinguish an interrupted
        // genesis from a pre-existing, unrelated use of this id.
        match self.records.named(&self.cell, db).await?.map(|record| record.value) {
            Some(bound) if GenesisDatabase::matches_birth(&name, access, statement, &bound) => Ok(()),
            Some(_) => Err(declaration.conflict()),
            None => {
                claim?;
                Err(Anomaly::from_code(rtdb_cell_registers::errors::ACT_OUTCOME, format!("Genesis birth binding for {db} is unavailable")))
            }
        }
    }

    /// Create: births `db` `Sealed(Empty)` under its window, and binds `name` to it with its birth statement, fixed for the database's life.
    pub async fn create(&self, db: Db, name: &DatabaseName, created: Created) -> Result<LifecycleOutcome> {
        let Created { window, access, statement, claim } = created;
        let founder = self.records.open_founder_birth(&self.cell, db, &self.pool).await?;
        // A reserved id has its record before its founder entry, and every other one gets its record from its first attempt, with
        // the seed of the founder entry. Neither seed changes, so each attempt signs the same bytes.
        let reserved = self.records.named(&self.cell, db).await?.and_then(|record| record.value.audience_seed);
        let named = NamedRecord {
            birth_access: Some(access), audience_seed: Some(match reserved { Some(seed) => seed, None => founder.birth_seed()? }),
            ..NamedRecord::new(name.as_str(), statement)
        };
        let born = self.execute_birth(db, BirthPlan::Created { founder, window }, named, claim).await?;
        Ok(LifecycleOutcome::Created {
            database: db,
            writer_epoch: born.writer_epoch,
            pool: self.pool.clone(),
            birth_bytes: born.birth_bytes,
        })
    }

    /// Fork: births `child` `Sealed{ForkRoot}` from `parent` at `cut_position`, filtered to admitted
    /// key ranges, and binds `name` with the fork source.
    pub async fn fork(
        &self,
        parent: Db,
        child: Db,
        name: &DatabaseName,
        cut_position: u64,
        window: Option<Duration>,
    ) -> Result<LifecycleOutcome> {
        match self.fork_under_turn(parent, child, name, cut_position, window).await {
            Err(refused) => {
                let origin = ForkSource { parent, cut: rtdb_storage_encoding::coord::TerminalCut { position: cut_position, time_micros: None } };
                Err(self.refused_fork(child, origin, refused).await)
            }
            forked => forked,
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn fork_under_turn(
        &self,
        parent: Db,
        child: Db,
        name: &DatabaseName,
        cut_position: u64,
        window: Option<Duration>,
    ) -> Result<LifecycleOutcome> {
        if !birth_w46_step::distinct_child(parent.0.as_u128(), child.0.as_u128()) {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::FORK, "A fork requires a distinct child database"));
        }
        // Release the parent's turn before taking the child's, even for two forks with reversed ids.
        {
            let tenancy = self.residency.tenancy(parent);
            let _turn = tenancy.lock_turn().await;
            crate::lifecycle::aside(self.heads.settle_standing_restore(parent)).await?;
        }
        let source = self.records.require_rebuildable(&self.cell, parent).await?;
        // The child takes its parent's whole audience, so it keeps its parent's statement.
        let (terms, seed) = self.records.birth_terms(&self.cell, parent).await?;
        let named = NamedRecord {
            birth_access: Some(self.inherited_tenant_access(parent).await?),
            fork_source: Some(ForkSource {
                parent,
                cut: rtdb_storage_encoding::coord::TerminalCut { position: cut_position, time_micros: None },
            }),
            audience_seed: Some(seed.of_fork(child.0.into())),
            ..NamedRecord::new(name.as_str(), terms.statement)
        };
        let plan = BirthPlan::Forked { parent: source, cut_position, window };
        let born = self.execute_birth(child, plan, named, IdClaim::Again).await?;
        Ok(LifecycleOutcome::Forked {
            child,
            parent,
            writer_epoch: born.writer_epoch,
            pool: self.pool.clone(),
            birth_bytes: born.birth_bytes,
        })
    }

    /// Creates the birth record of `db`. One that stands must say the same. It is read after `create_named` looked at the route,
    /// so an import that took the id shows here.
    async fn record_birth(&self, db: Db, named: &NamedRecord) -> Result<()> {
        if let CasOutcome::Conflict = self.records.create_named(&self.cell, db, named).await? {
            let bound = self.records.binding(&self.cell, db).await?;
            if bound.as_ref().is_none_or(|bound| !same_birth(&bound.birth, named)) {
                return Err(birth_conflict(db));
            }
        }
        Ok(())
    }

    pub(super) async fn inherited_tenant_access(&self, source: Db) -> Result<TenantAccess> {
        let access = self.records.binding(&self.cell, source).await?.map(|binding| binding.access);
        let tag = match &access {
            Some(AttachmentAccess::Open) => birth_step::AttachmentAccessTag::Open,
            Some(AttachmentAccess::Restricted { .. }) => birth_step::AttachmentAccessTag::Restricted,
            Some(AttachmentAccess::Closed) | None => birth_step::AttachmentAccessTag::ClosedOrAbsent,
        };
        Ok(match (birth_step::inherited_access_kind(tag), access) {
            (birth_step::TenantAccessTag::Open, _) => TenantAccess::Open,
            // Inherited history keeps its source's explicit ceilings with its audience.
            (birth_step::TenantAccessTag::Restricted, Some(AttachmentAccess::Restricted { identities, ceilings, .. })) => {
                TenantAccess::restricted(identities, ceilings)
            }
            _ => TenantAccess::Hidden,
        })
    }

    /// The answer to a fork of `parent` as `child` that `refused` ended. It is
    /// [`FORK_ID_SPENT`](rtdb_cell_registers::errors::FORK_ID_SPENT) once no fork can exist under `child`, and `refused`
    /// otherwise, also when that could not be settled. An id that was spent on a birth of another origin is answered as a
    /// taken one ([`Self::require_fork_of`]). The answer is read from what lasts and never from this attempt, so a retry after
    /// a crash or a lost reply gets the same one.
    pub(super) async fn refused_fork(&self, child: Db, origin: ForkSource, refused: Anomaly) -> Anomaly {
        use birth_step::ForkRefusal;
        let parent = origin.parent;
        let settlement = self.spend_refused_fork(child, origin).await
            .map_err(|error| (error.has_detail(public::ID_TAKEN), error));
        match birth_step::fork_refusal(refused, settlement) {
            ForkRefusal::Spent => {
                crate::lifecycle::nothing_stands();
                fork_id_spent(child)
            }
            ForkRefusal::Report(error) => error,
            ForkRefusal::Unsettled { refused, cause } => {
                tracing::warn!(%child, %parent, code = cause.code.name, "Could not settle whether a refused fork spent its id; the next retry settles it");
                refused
            }
        }
    }

    /// Whether no birth gets the id `db` any more: its head slot is fenced, or a database had it and ended.
    pub async fn is_spent(&self, db: Db) -> Result<bool> { self.heads.fork_id_spent(db).await }

    /// Whether the id `db` is spent and no database ever had it.
    pub async fn is_fenced_unborn(&self, db: Db) -> Result<bool> { self.heads.is_fenced_unborn(db).await }

    async fn fence_refused_fork_slot(&self, child: Db, origin: ForkSource) -> Result<bool> {
        match self.fence_unborn(child, &NamedRecord { fork_source: Some(origin), ..NamedRecord::of_fence() }).await? {
            AbandonedUnborn::Occupied => Ok(false),
            // The timer of an attempt that wrote anything arms the same disposal when this one does not.
            AbandonedUnborn::Retired => {
                self.heads.arm_unborn_disposal(child).await?;
                Ok(true)
            }
        }
    }

    /// Whether `child` is spent, after fencing it when its parent forks no more. An attempt that still runs under `child`
    /// and this one compete for the create-only head slot: either it has its head and `child` is not spent, or no
    /// attempt gets one any more.
    async fn spend_refused_fork(&self, child: Db, origin: ForkSource) -> Result<bool> {
        let parent = origin.parent;
        let tenancy = self.residency.tenancy(child);
        let _turn = tenancy.lock_turn().await;
        if self.heads.fork_id_spent(child).await? {
            self.require_fork_of(child, parent).await?;
            return Ok(true);
        }
        if !self.heads.forks_no_more(parent, child).await? { return Ok(false); }
        if !self.claims_refused_id(child, parent).await? { return Ok(false); }
        self.fence_refused_fork_slot(child, origin).await
    }

    /// Whether the refused fork `child` of `parent` may take its id, and arms the timer of the record that this writes.
    async fn claims_refused_id(&self, child: Db, parent: Db) -> Result<bool> {
        // The id may be planned for another birth, whose head slot this is.
        match self.records.named(&self.cell, child).await? {
            Some(named) if named.value.fork_source.as_ref().is_none_or(|source| source.parent != parent)
                => return Ok(false),
            Some(_) => {}
            // The fence below writes a record, and this timer ends it if this call stops in between.
            None => { self.heads.arm_unbound_birth(child).await?; }
        }
        Ok(true)
    }

    /// Fences the head slot of `db`, whose birth does not come any more. It takes the id as a birth does, with the record that
    /// stands or with `lost`, so an import from a lost region that has the id is never fenced off, and one that comes later finds
    /// the record. The caller holds the turn of `db`, and its timer ends the record.
    pub(super) async fn fence_unborn(&self, db: Db, lost: &NamedRecord) -> Result<AbandonedUnborn> {
        // Both outcomes say that a record stands and that no import held the route after that. A held id is an error.
        let (CasOutcome::Applied(_) | CasOutcome::Conflict) = self.records.create_named(&self.cell, db, lost).await?;
        self.heads.retire_abandoned_unborn(db).await
    }

    /// Refuses `parent` as the origin of the ended or spent `child` when its birth record, the end that its disposal kept or
    /// its signed birth names another one: the id belongs to that birth, and its end is not for whoever asks about `parent`.
    /// When none of them names an origin, the id may have been fenced unborn, and the caller needs the final answer.
    pub(super) async fn require_fork_of(&self, child: Db, parent: Db) -> Result<()> {
        // Disposal records the end before it deletes the birth record, so reading them in this order misses neither.
        let origin = match self.records.named(&self.cell, child).await? {
            Some(named) if !named.value.is_of_fence() => Some(named.value.fork_source.map(|source| source.parent)),
            _ => match self.records.ended(&self.cell, child).await? {
                Some(ended) => Some(ended.forked_from),
                None => self.heads.signed_source(child).await?,
            },
        };
        if origin.is_some_and(|origin| origin != Some(parent)) {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::CLAIMED_ID_TAKEN,
                format!("{child} belongs to a birth of another origin")));
        }
        Ok(())
    }

}

#[cfg(test)]
mod tests {
    use super::birth_step::{check_replay, may_report_birth, published_head};

    #[test]
    fn only_a_failed_publication_propagates_its_cause() {
        use super::birth_step::{BirthRefusal, Unpublished, unborn_step};

        assert_eq!(unborn_step::<u64>(Unpublished::Over), BirthRefusal::LifecycleConflict);
        assert_eq!(unborn_step::<u64>(Unpublished::Moving), BirthRefusal::ActOutcome);
        assert_eq!(unborn_step::<u64>(Unpublished::Unsettled), BirthRefusal::ActOutcome);
        assert_eq!(unborn_step(Unpublished::Failed(73u64)), BirthRefusal::Propagate(73));
    }

    #[test]
    fn only_a_named_non_genesis_replay_checks_for_publication() {
        assert!(check_replay(true, false, true));
        assert!(!check_replay(false, false, true));
        assert!(!check_replay(true, true, true));
        assert!(!check_replay(true, false, false));
        assert!(published_head(false, false));
        assert!(!published_head(true, false));
        assert!(!published_head(false, true));
    }

    #[test]
    fn only_a_loss_successor_can_be_reported_without_signed_evidence() {
        assert!(!may_report_birth(true, true));
        assert!(may_report_birth(true, false));
        assert!(may_report_birth(false, true));
        assert!(may_report_birth(false, false));
    }
}
