//! Creation, fork preparation, attachment and discard.

use std::convert::Infallible;
use std::time::Duration;
use rtdb_effects::plan::{drive, lent};
use rtdb_history::fork_scope::ForkScopeFilter;
use rtdb_store::register::Db;
use rtdb_store::register::{CasOutcome, Tagged};
use rtdb_value::coord::Lsn;
use rtdb_value::error::{Anomaly, ConflictKind, ForbiddenKind, Kind, Result};
use rtdb_database::attached::TenantAccess;
use rtdb_database::serving::AttachmentAccess;
use rtdb_value::census::CensusRegister;
use super::*;
use rtdb_cell_membership::outcome::Outcome;
use rtdb_cell_due::due::{Disposition, EndDisposition};
use rtdb_history::fork_scope::admit_fork_filter;
use crate::lifecycle::desk::{GenesisDatabase, IdClaim};
use rtdb_cell_records::ended_name::{BoundHead, NameNext, name_next};
use rtdb_cell_records::name::DatabaseName;
use rtdb_history::lineage::{BirthStatement, LineagePolicy};
use rtdb_cell_records::records::fork_step::AttachStep;
use rtdb_cell_records::records::{DiscardedBirth, ForkDiscard, ForkDiscardFence, ForkDiscardTarget, ForkDisposition, ForkSource, LifecycleOutcome, NamedRecord, Rebuildable, RouteClaim};
use crate::lifecycle::pool_heads::RetireOutcome;
use crate::seat::SeatKind;
use crate::residency::Tenancy;
use rtdb_cell_records::standing::{Standing, StandingEvent, TerminalDecision};
use rtdb_head_look::told_end::{EndKind, read_end};
use super::bind_run::{self, Unborn};
use super::create_run;
use super::discard_run::{self, Undone};
use super::verbs::{ended, quarantined_during};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod birth_step;

pub(super) fn birth_conflict(db: Db) -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::CLAIMED_ID_BOUND, format!("{db} is already bound to another name"))
}

/// Another preparation has `child`. It may have been refused, and its record stands until the timer of its reservation.
fn fork_conflict(child: Db) -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::CLAIMED_ID_BOUND, format!(
        "{child} is already bound to another fork order. If that fork is not attached, its \
         reservation ends by itself at most {} minutes after it was made, and the id is spent then. Fork under another id",
        rtdb_value::birth::FORK_RESERVATION_MILLIS / 60_000,
    ))
}

/// Whether the record `bound` is the one that the birth of `named` writes.
fn same_birth(bound: &NamedRecord, named: &NamedRecord) -> bool {
    bound.name == named.name && bound.custody == named.custody && bound.lineage_policy == named.lineage_policy && bound.fork_source == named.fork_source
        && bound.birth_access == named.birth_access && bound.statement == named.statement
        && bound.audience_seed == named.audience_seed
        && bound.succeeds == named.succeeds && bound.succeeds_at == named.succeeds_at
}

pub(super) fn fork_id_spent(child: Db) -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::FORK_ID_SPENT,
        format!("{child} is spent: no fork exists under this id and none ever will; fork under another id"))
}

fn standing_bound_tag(standing: Option<&Standing>) -> (birth_step::StandingBoundTag, Option<Db>) {
    match standing {
        None => (birth_step::StandingBoundTag::Absent, None),
        Some(Standing::Live { .. }) => (birth_step::StandingBoundTag::Live, None),
        Some(Standing::Ended(TerminalDecision::Dropped { .. })) => (birth_step::StandingBoundTag::Dropped, None),
        Some(Standing::Ended(TerminalDecision::Sealed { .. })) => (birth_step::StandingBoundTag::Sealed, None),
        Some(Standing::Ended(TerminalDecision::Split { .. })) => (birth_step::StandingBoundTag::Split, None),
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
        birth_step::BoundHeadKind::Split => BoundHead::Ended { end: read_end(EndKind::Split), successor: None },
        birth_step::BoundHeadKind::Lost => BoundHead::Ended { end: read_end(EndKind::Lost { succeeded: true }), successor },
    }
}

/// What leads to a database once its birth is published.
#[derive(Clone, Copy)]
enum Publication<'a> {
    /// The name of a create or of a fork.
    Name(&'a str),
    /// The name of an attached fork, or its route alone.
    Attach(Option<&'a str>),
    /// It leads to the database already: a name that a stopped attempt bound, or the End of a lost database that names this one
    /// as its successor.
    Standing(Option<&'a str>),
}

impl<'a> Publication<'a> {
    fn name(self) -> Option<&'a str> {
        match self {
            Self::Name(name) => Some(name),
            Self::Attach(name) | Self::Standing(name) => name,
        }
    }
}

/// What a caller hears of a publication that did not end with "born".
fn unborn(db: Db, unborn: Unborn<Anomaly>) -> Anomaly {
    let (tag, failed) = match unborn {
        Unborn::Over => (birth_step::UnbornTag::Over, None),
        Unborn::Moving => (birth_step::UnbornTag::Moving, None),
        Unborn::Unsettled => (birth_step::UnbornTag::Unsettled, None),
        Unborn::Failed(error) => (birth_step::UnbornTag::Failed, Some(error)),
    };
    match (birth_step::unborn_error_kind(tag), failed) {
        (birth_step::UnbornErrorKind::LifecycleConflict, _) => Anomaly::from_code(
            rtdb_cell_records::errors::LIFECYCLE_CONFLICT, format!("{db} ended before its birth was published; retry"),
        ),
        (birth_step::UnbornErrorKind::ActOutcome, _) => Anomaly::from_code(
            rtdb_cell_records::errors::ACT_OUTCOME, format!("{db}: whether the birth was published is unknown; retry"),
        ),
        (birth_step::UnbornErrorKind::Propagate, Some(error)) => error,
        (birth_step::UnbornErrorKind::Propagate, None) => Anomaly::from_code(
            rtdb_cell_records::errors::ACT_OUTCOME, format!("{db}: whether the birth was published is unknown; retry"),
        ),
    }
}

/// What a create births: its history window, lineage policy and census register.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Created {
    pub custody_edep: Option<u64>,
    pub window: Duration,
    pub custody: rtdb_history::disposal::Custody,
    pub lineage_policy: LineagePolicy,
    pub census: CensusRegister,
    pub access: TenantAccess,
    /// Signed in the birth and kept for the database's life.
    pub statement: BirthStatement,
    pub claim: IdClaim,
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
            Anomaly::from_code(rtdb_cell_records::errors::NAME_TRANSITION, "A named birth requires a name")
        })?;
        if claim == IdClaim::Genesis {
            self.claim_genesis_birth(db, name, &named).await?;
        }
        let already_bound = takes_name
            && self.records.name(&self.pool, name).await?.and_then(|observed| observed.value.serving()) == Some(db);
        let admission = match birth_step::birth_admission_kind(claim == IdClaim::First, already_bound) {
            birth_step::BirthAdmissionTag::Fresh => BirthAdmission::Fresh,
            birth_step::BirthAdmissionTag::Replay => BirthAdmission::Replay,
        };
        let is_created = matches!(plan, BirthPlan::Created { .. });
        // The birth root holds the lineage policy and signs the creator's access, so storage refuses the root of another birth as a
        // conflict of bytes. The record says whose birth the id has, before anything is written. A genesis compared it above.
        if is_created && claim != IdClaim::Genesis && admission == BirthAdmission::Replay
            && self.records.named(&self.cell, db).await?.is_some_and(|bound| !same_birth(&bound.value, &named))
        {
            return Err(birth_conflict(db));
        }
        let order = create_run::Order {
            fresh: admission == BirthAdmission::Fresh, records: claim != IdClaim::Genesis, names: takes_name,
        };
        let named = &named;
        let port = |(act, mut plan): (_, Option<BirthPlan>)| async move {
            let told = self.create_act(db, act, name, named, admission, &mut plan).await;
            Ok::<_, Infallible>((told.unwrap_or_else(create_run::Told::Failed), plan))
        };
        let attempt = drive(lent(create_run::begin(order), Some(plan)), port);
        // The arm, the record, the birth and the publication spend the same bound. It is polled first, so an attempt that
        // slept past it issues no further write.
        let Ok((attempted, _)) = tokio::select! {
            biased;
            outlived = self.heads.birth_outlived() => return Err(outlived),
            attempted = attempt => attempted,
        };
        let create_run::Borne { timer, birth: mut born, cleared } = attempted.map_err(|why| match why {
            create_run::Unborn::Failed(error) => error,
            create_run::Unborn::Odd => Anomaly::from_code(
                rtdb_cell_records::errors::ACT_ANSWER, format!("{db}: an act of the birth was answered as another one"),
            ),
        })?;
        if birth_step::clear_unbound_timer_needed(cleared, timer.is_some())
            && let Some(armed) = &timer
        {
            let _ = self.heads.clear_unbound_birth(armed).await;
        }
        if birth_step::post_birth_wake_needed(is_created, born.birth_bytes.is_empty()) {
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
        }
        let exact = self.heads.derive(db, Disposition::Parked).await?;
        self.due_reporter.report(db.0, rtdb_cell_due::due::ReportPosition::sealed(born.version, Lsn(born.lsn)), &exact).await?;
        self.heads.run_hygiene(db).await?;
        Ok(born)
    }

    /// Carries out one act of an attempt to bear `db`. An error says nothing of whether a write landed. The birth signs the
    /// terms of the record that is written, and nothing else can give it terms.
    async fn create_act(
        &self, db: Db, act: create_run::Act, name: &str, named: &NamedRecord, admission: BirthAdmission, plan: &mut Option<BirthPlan>,
    ) -> Result<create_run::Told<Option<rtdb_cell_due::due_queue::ArmedTimer>, Born, Anomaly>> {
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
                    rtdb_cell_records::errors::ACT_ANSWER, format!("{db}: one attempt was asked for two births"),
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
                let cut = rtdb_cell_records::records::LossRecord::decided(successor, self.heads.surviving_cut(successor).await?);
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
                if birth_step::standing_publish_ignores_error(error.is_gone(), super::terminal::left_this_pool(&error)) =>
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
            Publication::Name(name) | Publication::Attach(Some(name)) =>
                self.records.bind_name(&self.cell, &self.pool, name, db, RouteClaim::Claim).await?,
            Publication::Attach(None) => self.records.publish_unnamed_route(&self.cell, &self.pool, db).await?,
            Publication::Standing(_) => {}
        }
        Ok(bind_run::Told::Bound)
    }

    async fn attach_head_moving(&self, db: Db) -> Result<bool> {
        // The Move of an attach holds the head until its route stands. No End passes it, and its last write takes
        // the mark away.
        match self.heads.head_view(db).await {
            Err(error) if error.code == rtdb_log::errors::MOVING => Ok(true),
            read => {
                read?;
                Ok(false)
            }
        }
    }

    async fn publish_act_look(&self, db: Db, way: Publication<'_>) -> Result<bind_run::Told<(u64, Standing), Option<Standing>, Anomaly>> {
        use bind_run::{Found, Told};
        let view = match way {
            Publication::Attach(_) => self.heads.head_for_attach(db).await?,
            Publication::Name(_) | Publication::Standing(_) => self.heads.head_view(db).await?,
        };
        let Some(view) = view else { return Ok(Told::Found(Found::Over(None))) };
        if view.standing.is_ended() { return Ok(Told::Found(Found::Over(Some(view.standing)))); }
        if !view.standing.is_unbound() { return Ok(Told::Found(Found::Published)); }
        if matches!(way, Publication::Attach(_)) && self.attach_head_moving(db).await? {
            return Ok(Told::Found(Found::Published));
        }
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
                refused.is(&Kind::Conflict(ConflictKind::NameTaken)),
                refused.is(&Kind::Conflict(ConflictKind::PoolClosed)),
            ) => return Ok(false),
            Err(error) => return Err(error),
        }
        let exact = self.heads.derive(db, self.standing_disposition(db)).await?;
        self.due_reporter.report(db.0, rtdb_cell_due::due::ReportPosition::sealed(view.version, view.position), &exact).await?;
        self.heads.run_hygiene(db).await?;
        Ok(true)
    }

    /// Whether a create may still be born in this pool.
    pub(super) async fn births_open(&self) -> Result<bool> {
        match self.records.require_open_route_pool(&self.cell, &self.pool).await {
            Ok(()) => Ok(true),
            Err(refused) if refused.is(&Kind::Conflict(ConflictKind::PoolClosed)) => Ok(false),
            Err(error) => Err(error),
        }
    }

    async fn claim_genesis_birth(&self, db: Db, name: &str, named: &NamedRecord) -> Result<()> {
        let name = DatabaseName::parse(name)?;
        let access = named.birth_access.as_ref().ok_or_else(|| {
            Anomaly::from_code(rtdb_cell_records::errors::CONFIGURATION, "A genesis birth requires creator access")
        })?;
        let statement = named.statement.ok_or_else(|| {
            Anomaly::from_code(rtdb_cell_records::errors::CONFIGURATION, "A genesis birth requires a birth statement")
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
                Err(Anomaly::from_code(rtdb_cell_records::errors::ACT_OUTCOME, format!("Genesis birth binding for {db} is unavailable")))
            }
        }
    }

    /// Create: births `db` `Sealed(Empty)` under its window and census register, and binds `name` to it with its lineage policy, fixed for the database's life.
    pub async fn create(&self, db: Db, name: &DatabaseName, created: Created) -> Result<LifecycleOutcome> {
        let Created { window, custody, lineage_policy, census, access, statement, claim, custody_edep } = created;
        let founder = self.records.open_founder_birth(&self.cell, db, &self.pool).await?;
        // A reserved id has its record before its founder entry, and every other one gets its record from its first attempt, with
        // the seed of the founder entry. Neither seed changes, so each attempt signs the same bytes.
        let reserved = self.records.named(&self.cell, db).await?.and_then(|record| record.value.audience_seed);
        let named = NamedRecord {
            custody, lineage_policy, birth_access: Some(access), audience_seed: Some(match reserved { Some(seed) => seed, None => founder.birth_seed()? }),
            ..NamedRecord::new(name.as_str(), statement)
        };
        let born = self.execute_birth(db, BirthPlan::Created { founder, window, lineage_policy, census, custody_edep }, named, claim).await?;
        Ok(LifecycleOutcome::Created {
            database: db,
            writer_epoch: born.writer_epoch,
            pool: self.pool.clone(),
            birth_bytes: born.birth_bytes,
        })
    }

    /// Fork: births `child` `Sealed{ForkRoot}` from `parent` at `cut_position`, filtered to admitted
    /// key ranges, and binds `name` with the fork source. A restore that another caller left pending on `parent` is ended
    /// first. [`Self::fork_kept_by`] does not do that: a restore calls it under the turn of `parent`.
    pub async fn fork(
        &self,
        parent: Db,
        child: Db,
        name: &DatabaseName,
        cut_position: u64,
        filter: Option<ForkScopeFilter>,
        window: Option<Duration>,
        custody_edep: Option<u64>,
    ) -> Result<LifecycleOutcome> {
        let forked = async {
            self.settle_hidden_restore(parent).await?;
            self.fork_kept_by(parent, child, name, cut_position, filter, window, custody_edep, None).await
        }.await;
        match forked {
            Err(refused) => {
                let origin = ForkSource { parent, cut: rtdb_value::coord::TerminalCut { position: cut_position, time_micros: None } };
                Err(self.refused_fork(child, origin, refused).await)
            }
            forked => forked,
        }
    }

    /// [`Self::fork`], or with `kept_by` the fork that keeps the head this restore undoes.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn fork_kept_by(
        &self,
        parent: Db,
        child: Db,
        name: &DatabaseName,
        cut_position: u64,
        filter: Option<ForkScopeFilter>,
        window: Option<Duration>,
        custody_edep: Option<u64>,
        kept_by: Option<AdmittedRestore>,
    ) -> Result<LifecycleOutcome> {
        if let Some(filter) = &filter {
            admit_fork_filter(filter)?;
        }
        let source = self.records.require_rebuildable(&self.cell, parent).await?;
        // The child takes its parent's whole audience, so it keeps its parent's statement.
        let (terms, seed) = self.records.birth_terms(&self.cell, parent).await?;
        let named = NamedRecord {
            custody: self.records.custody(&self.cell, parent).await?,
            birth_access: Some(self.inherited_tenant_access(parent).await?),
            fork_source: Some(ForkSource {
                parent,
                cut: rtdb_value::coord::TerminalCut { position: cut_position, time_micros: None },
            }),
            audience_seed: Some(seed.of_fork(child.0.into())),
            ..NamedRecord::new(name.as_str(), terms.statement)
        };
        let plan = BirthPlan::Forked { parent: source, cut_position, filter, window, custody_edep, kept_by };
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

    fn check_fork_precheck(same_database: bool, is_filtered: bool, has_cut_time: bool) -> Result<()> {
        match birth_step::fork_precheck(same_database, is_filtered, has_cut_time) {
            birth_step::ForkPrecheckVerdict::Admitted => Ok(()),
            birth_step::ForkPrecheckVerdict::SameDatabase => {
                Err(Anomaly::from_code(rtdb_cell_records::errors::FORK, "A fork requires a distinct child database"))
            }
            birth_step::ForkPrecheckVerdict::MissingCutTime => {
                Err(Anomaly::from_code(rtdb_cell_records::errors::FORK_EVIDENCE, "A filtered fork requires an exact cut time"))
            }
        }
    }

    /// Two-phase fork preparation (`PrepareFork` / `PrepareFilteredFork`): verifies parent cut evidence and
    /// cut time, stages and adopts the child's root under its turn, then seats its writer to commit the
    /// signed birth proof. Attach publishes the route and any pool name.
    pub async fn prepare_fork(&self, child: Db, fork: PreparedFork) -> Result<LifecycleOutcome> {
        if let Some(filter) = &fork.filter {
            admit_fork_filter(filter)?;
        }
        Self::check_fork_precheck(fork.parent == child, fork.filter.is_some(), fork.cut.time_micros.is_some())?;
        let parent = fork.parent;
        let origin = ForkSource { parent, cut: fork.cut };
        let prepared = async {
            let source = self.records.require_rebuildable(&self.cell, parent).await?;
            // Before the child's turn, because a restore of `parent` takes the turn of its kept fork under its own.
            self.settle_hidden_restore(parent).await?;
            let tenancy = self.residency.tenancy(child);
            let _turn = tenancy.lock_turn().await;
            self.prepare_fork_under_turn(child, &tenancy, source, fork).await
        }.await;
        match prepared {
            Err(refused) => Err(self.refused_fork(child, origin, refused).await),
            prepared => prepared,
        }
    }

    /// What the fork `child` of `parent` is born with, and the seed of the salt under which its birth signs that.
    pub(super) async fn fork_terms(
        &self, parent: Db, child: Db, statement: Option<BirthStatement>, audience: Option<rtdb_history::lineage::AdmittedDigest>,
    ) -> Result<(rtdb_history::lineage::AdmittedTerms, rtdb_history::lineage::AudienceSeed)> {
        let (terms, seed) = self.records.birth_terms(&self.cell, parent).await?;
        let admitted = terms.fork(statement, audience)
            .ok_or_else(|| Anomaly::from_code(rtdb_cell_records::errors::FORK_STATEMENT,
                "A fork for its source's audience keeps its birth statement, and one for another audience sends its own"))?;
        Ok((admitted, seed.of_fork(child.0.into())))
    }

    /// The answer to a fork of `parent` as `child` that `refused` ended. It is
    /// [`FORK_ID_SPENT`](rtdb_cell_records::errors::FORK_ID_SPENT) once no fork can exist under `child`, and `refused`
    /// otherwise, also when that could not be settled. An id that was spent on a birth of another origin is answered as a
    /// taken one ([`Self::require_fork_of`]). The answer is read from what lasts and never from this attempt, so a retry after
    /// a crash or a lost reply gets the same one.
    pub(super) async fn refused_fork(&self, child: Db, origin: ForkSource, refused: Anomaly) -> Anomaly {
        let parent = origin.parent;
        match self.spend_refused_fork(child, origin).await {
            Ok(true) => {
                crate::lifecycle::nothing_stands();
                fork_id_spent(child)
            }
            Err(taken) if taken.is(&Kind::Forbidden(ForbiddenKind::IdTaken)) => taken,
            Ok(false) => refused,
            Err(error) => {
                tracing::warn!(%child, %parent, code = %error.code.name, "Could not settle whether a refused fork spent its id; the next retry settles it");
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
                || named.value.fork_reservation_pool.as_ref().is_some_and(|pool| pool != &self.pool) => return Ok(false),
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
            return Err(Anomaly::from_code(rtdb_cell_records::errors::CLAIMED_ID_TAKEN,
                format!("{child} belongs to a birth of another origin")));
        }
        Ok(())
    }

    fn prepared_matches(bound: Option<&NamedRecord>, named: &NamedRecord) -> bool {
        let Some(bound) = bound else {
            return birth_step::prepared_record_matches(false, false, false, false, false, false, false);
        };
        birth_step::prepared_record_matches(
            true,
            bound.fork_source == named.fork_source,
            bound.feed_key == named.feed_key,
            bound.fork_reservation_pool == named.fork_reservation_pool,
            bound.custody == named.custody && bound.statement == named.statement,
            bound.preparation == named.preparation,
            bound.audience_seed == named.audience_seed,
        )
    }

    /// Creates the birth record of the prepared fork `child`. One that stands must say the same, except that the fork may have an
    /// audience by now.
    async fn record_prepared(&self, child: Db, named: &NamedRecord) -> Result<()> {
        if let CasOutcome::Conflict = self.records.create_named(&self.cell, child, named).await? {
            let bound = self.records.named(&self.cell, child).await?.map(|tagged| tagged.value);
            if !Self::prepared_matches(bound.as_ref(), named) {
                let has_pool = bound.as_ref().is_some_and(|bound| bound.fork_reservation_pool.is_some());
                return Err(if birth_step::prepared_conflict_is_fork(bound.is_some(), has_pool) {
                    fork_conflict(child)
                } else {
                    birth_conflict(child)
                });
            }
        }
        Ok(())
    }

    fn fork_disposition_tag(state: &ForkDisposition) -> birth_step::ForkDispositionTag {
        match state {
            ForkDisposition::Ended { .. } => birth_step::ForkDispositionTag::Ended,
            ForkDisposition::Expired => birth_step::ForkDispositionTag::Expired,
            ForkDisposition::Discarding { .. } => birth_step::ForkDispositionTag::Discarding,
            ForkDisposition::Discarded { .. } => birth_step::ForkDispositionTag::Discarded,
            ForkDisposition::Claimed { .. } | ForkDisposition::Attaching { .. } | ForkDisposition::Attached { .. } => {
                birth_step::ForkDispositionTag::Active
            }
        }
    }

    async fn finish_prepared_fork_birth(&self, child: Db, tenancy: &Tenancy, born: Born) -> Result<(u64, Vec<u8>)> {
        if born.birth_bytes.is_empty() {
            let _permit = self.residency.admit_wake(child)?;
            if !matches!(self.wake_locked(child, tenancy, &super::WakeBasis::UnpublishedChild { version: born.version }, SeatKind::Serving, None).await?, Outcome::Writing { .. }) {
                return Err(Anomaly::from_code(rtdb_cell_records::errors::ACT_OUTCOME, "The prepared fork is waiting for its birth writer"));
            }
            let birth_bytes = self.heads.fork_birth(child).await?.ok_or_else(|| {
                Anomaly::from_code(rtdb_cell_records::errors::ACT_OUTCOME, "The prepared fork has no signed birth record")
            })?;
            let head = self.heads.head_view(child).await?.ok_or_else(|| {
                Anomaly::from_code(rtdb_cell_records::errors::ACT_OUTCOME, "The prepared fork has no committed head")
            })?;
            Ok((head.writer_epoch, birth_bytes))
        } else {
            let exact = self.heads.derive(child, self.standing_disposition(child)).await?;
            self.due_reporter.report(child.0, rtdb_cell_due::due::ReportPosition::sealed(born.version, Lsn(born.lsn)), &exact).await?;
            self.heads.run_hygiene(child).await?;
            Ok((born.writer_epoch, born.birth_bytes))
        }
    }

    async fn prepare_fork_under_turn(
        &self, child: Db, tenancy: &Tenancy, source: Rebuildable, fork: PreparedFork,
    ) -> Result<LifecycleOutcome> {
        if self.records.fork_disposition(&self.pool, child).await?
            .is_some_and(|state| birth_step::fork_disposition_blocks_prepare(Self::fork_disposition_tag(&state.value)))
        {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::FORK_DISCARD_SELECTED, "Discard owns the reserved fork"));
        }
        let parent = fork.parent;
        let named = NamedRecord {
            custody: self.records.custody(&self.cell, parent).await?,
            feed_key: rtdb_log::feed_key::at_birth(&fork.feed_key, child.0),
            fork_source: Some(ForkSource { parent, cut: fork.cut }),
            fork_reservation_pool: Some(self.pool.clone()),
            preparation: Some(rtdb_cell_records::records::ForkPreparation {
                retry_digest: fork.retry_digest,
                reservation: fork.reservation,
                filtered: fork.filter.is_some(),
                audience: fork.admitted.audience,
            }),
            audience_seed: Some(fork.seed),
            ..NamedRecord::at_birth(None, Some(fork.admitted.statement))
        };
        let born = self.heads.prepare_fork(child, source, fork, Box::pin(self.record_prepared(child, &named))).await?;
        let (writer_epoch, birth_bytes) = self.finish_prepared_fork_birth(child, tenancy, born).await?;
        Ok(LifecycleOutcome::Forked {
            child,
            parent,
            writer_epoch,
            pool: self.pool.clone(),
            birth_bytes,
        })
    }

    /// Publishes the prepared fork with a database route and, if supplied, a name binding.
    pub async fn attach(&self, db: Db, name: Option<&DatabaseName>) -> Result<LifecycleOutcome> {
        let attached = {
            let tenancy = self.residency.tenancy(db);
            let _turn = tenancy.lock_turn().await;
            self.attach_under_turn(db, name).await
        };

        attached
    }

    async fn require_attach_not_discarded(&self, db: Db) -> Result<()> {
        if let Some(reservation) = self.records.named(&self.cell, db).await?.and_then(|record| record.value.fork_reservation_pool)
            && self.records.fork_disposition(&reservation, db).await?
                .is_some_and(|state| state.value.attach_step() == AttachStep::GivenUp)
        {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::FORK_DISCARD_SELECTED, "Discard owns the reserved fork"));
        }
        Ok(())
    }

    async fn attach_under_turn(&self, db: Db, name: Option<&DatabaseName>) -> Result<LifecycleOutcome> {
        self.require_attach_not_discarded(db).await?;
        let Some(before) = self.heads.head_for_attach(db).await? else {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::UNKNOWN_DATABASE, format!("{db} does not exist")));
        };
        if before.standing.is_ended() {
            return Err(ended(db));
        }
        self.publish_birth(db, Publication::Attach(name.map(DatabaseName::as_str))).await.map_err(|why| unborn(db, why))?;
        let birth_bytes = self.heads.fork_birth(db).await?.unwrap_or_default();
        self.heads.run_hygiene(db).await?;
        Ok(LifecycleOutcome::Created {
            database: db,
            writer_epoch: before.writer_epoch,
            pool: self.pool.clone(),
            birth_bytes,
        })
    }

    /// Discards a reserved fork that was never attached: verifies the retry key and `(parent, cut, filtered, feed_key)`
    /// against the child's reservation, rejects if `Attach` already owns it, retires an unborn child
    /// (or verifies the birth and ends a born child by drop) under its turn, and records the discard
    /// fence before answering.
    pub async fn discard_fork(
        &self,
        child: Db,
        order: ForkDiscard,
        target: ForkDiscardTarget,
    ) -> Result<LifecycleOutcome> {
        Self::check_fork_precheck(target.parent == child, target.filtered, target.cut.time_micros.is_some())?;
        let discarded = {
            let tenancy = self.residency.tenancy(child);
            let _turn = tenancy.lock_turn().await;
            self.discard_under_turn(child, order, &target).await
        };

        discarded
    }

    /// The caller holds the turn of `child`. [`discard_run`] says what comes next.
    pub(super) async fn discard_under_turn(
        &self,
        child: Db,
        order: ForkDiscard,
        target: &ForkDiscardTarget,
    ) -> Result<LifecycleOutcome> {
        let port = |act| async move {
            Ok::<_, Infallible>(self.discard_act(child, order, target, act).await.unwrap_or_else(discard_run::Told::Failed))
        };
        let Ok(end) = drive(discard_run::begin(), port).await;
        let fence = end.map_err(|why| undiscarded(child, why))?;
        Ok(LifecycleOutcome::ForkDiscarded { child, pool: self.pool.clone(), fence })
    }

    async fn discard_act_look(
        &self, child: Db, order: ForkDiscard, target: &ForkDiscardTarget,
    ) -> Result<discard_run::Told<Tagged<ForkDisposition>, DiscardedHead, ForkDiscardFence, Anomaly>> {
        let state = self.records.fork_disposition(&self.pool, child).await?;
        Ok(discard_run::Told::Found(state.map_or(discard_run::Found::Free, |state| Self::discard_found(state, order, target))))
    }

    /// What the reservation `state` says to a discard under `order` of `target`.
    fn discard_found(
        state: Tagged<ForkDisposition>, order: ForkDiscard, target: &ForkDiscardTarget,
    ) -> discard_run::Found<Tagged<ForkDisposition>, ForkDiscardFence> {
        use discard_run::Found;
        match &state.value {
            ForkDisposition::Claimed { .. } | ForkDisposition::Attaching { .. } | ForkDisposition::Attached { .. } => Found::Attached,
            ForkDisposition::Ended { .. } | ForkDisposition::Expired => Found::EndsItself,
            ForkDisposition::Discarded { order: recorded, target: original, fence } if *recorded == order && original == target =>
                Found::Finished { end: fence.clone(), fenced: fences_unborn(fence) },
            ForkDisposition::Discarding { order: recorded, target: original } if *recorded == order && original == target => Found::Mine(state),
            ForkDisposition::Discarded { .. } | ForkDisposition::Discarding { .. } => Found::Another,
        }
    }

    /// Carries out one act of a discard. An error says nothing of whether a write landed.
    async fn discard_act(
        &self, child: Db, order: ForkDiscard, target: &ForkDiscardTarget,
        act: discard_run::Act<Tagged<ForkDisposition>, DiscardedHead, ForkDiscardFence>,
    ) -> Result<discard_run::Told<Tagged<ForkDisposition>, DiscardedHead, ForkDiscardFence, Anomaly>> {
        use discard_run::{Act, Told};
        let expected_feed_key = rtdb_log::feed_key::at_birth(&target.feed_key, child.0);
        Ok(match act {
            Act::Look => self.discard_act_look(child, order, target).await?,
            // The disposal of a fork that ended may have deleted its birth record, and the attach that ended may be forgotten
            // too. No timer would end a birth record that is written now.
            Act::AskSpent =>
                Told::Spent(self.heads.fork_id_spent(child).await? || self.heads.database_end(child).await?.is_some()),
            Act::Name => self.discard_act_name(child, order, target, &expected_feed_key).await?,
            Act::Claim => self.discard_act_claim(child, order, target).await?,
            Act::Retire(claim) => match self.heads.retire_unborn(child, order, &expected_feed_key).await? {
                RetireOutcome::Unborn(bytes) => Told::Fenced(claim, ForkDiscardFence::Unborn(bytes)),
                RetireOutcome::Occupied => Told::Occupied(claim),
            },
            other => self.discard_act_finish(child, order, target, other).await?,
        })
    }

    async fn discard_act_name(
        &self, child: Db, order: ForkDiscard, target: &ForkDiscardTarget, expected_feed_key: &[u8],
    ) -> Result<discard_run::Told<Tagged<ForkDisposition>, DiscardedHead, ForkDiscardFence, Anomaly>> {
        use discard_run::Told;
        let expected_source = ForkSource { parent: target.parent, cut: target.cut };
        let named = NamedRecord {
            feed_key: expected_feed_key.to_vec(),
            fork_source: Some(expected_source),
            fork_reservation_pool: Some(self.pool.clone()),
            // The discard may come before any birth. An earlier preparation's record keeps its statement.
            ..NamedRecord::at_birth(None, None)
        };
        if self.records.create_named(&self.cell, child, &named).await? == CasOutcome::Conflict {
            let recorded = self.records.named(&self.cell, child).await?.map(|tagged| tagged.value);
            if recorded.as_ref().is_none_or(|record| {
                record.fork_reservation_pool != named.fork_reservation_pool
                    || crate::lifecycle::desk::another_reservation(record, order, target, expected_feed_key)
            }) {
                return Ok(Told::Another);
            }
        }
        Ok(Told::Named)
    }

    async fn discard_act_claim(
        &self, child: Db, order: ForkDiscard, target: &ForkDiscardTarget,
    ) -> Result<discard_run::Told<Tagged<ForkDisposition>, DiscardedHead, ForkDiscardFence, Anomaly>> {
        use discard_run::Told;
        let claim = ForkDisposition::Discarding { order, target: target.clone() };
        let claiming = self.records.put_fork_disposition(&self.pool, child, None, &claim);
        // A claim that stands gives the fork to this discard, and nothing takes it back.
        Ok(match crate::lifecycle::own_write(claiming, |answer| matches!(answer, Ok(CasOutcome::Conflict))).await? {
            CasOutcome::Applied(tag) => Told::Claimed(Tagged { value: claim, tag }),
            CasOutcome::Conflict => Told::Moved,
        })
    }

    async fn discard_act_see(
        &self, child: Db, target: &ForkDiscardTarget, claim: Tagged<ForkDisposition>,
    ) -> Result<discard_run::Told<Tagged<ForkDisposition>, DiscardedHead, ForkDiscardFence, Anomaly>> {
        use discard_run::Told;
        let birth = self.heads.verify_discard_birth(child, target).await?;
        let (version, lsn, standing) = self.heads.read_standing(child).await?;
        Ok(match standing {
            Standing::Ended(TerminalDecision::Dropped { end_position }) =>
                Told::HasEnd(claim, DiscardedHead { birth, version, position: end_position, standing }),
            Standing::Ended(_) => Told::Another,
            Standing::Live { .. } => Told::Lives(claim, DiscardedHead { birth, version, position: lsn, standing }),
        })
    }

    async fn discard_act_judge(
        &self, child: Db, order: ForkDiscard, target: &ForkDiscardTarget, claim: Tagged<ForkDisposition>,
        head: DiscardedHead,
    ) -> Result<discard_run::Told<Tagged<ForkDisposition>, DiscardedHead, ForkDiscardFence, Anomaly>> {
        use discard_run::Told;
        if self.heads.selected_drop(child, head.version).await? != discard_evidence(order, target) {
            return Ok(Told::Another);
        }
        Ok(discarded(claim, head.birth, head.version, head.position))
    }

    async fn discard_act_drop(
        &self, child: Db, order: ForkDiscard, target: &ForkDiscardTarget, claim: Tagged<ForkDisposition>,
        head: DiscardedHead,
    ) -> Result<discard_run::Told<Tagged<ForkDisposition>, DiscardedHead, ForkDiscardFence, Anomaly>> {
        let DiscardedHead { birth, version, position, mut standing } = head;
        let dropped_set = self.heads.derive(child, Disposition::Ended(EndDisposition::Dropped)).await?;
        standing.step(StandingEvent::End(TerminalDecision::Dropped { end_position: position })).map_err(|r| r.into_anomaly())?;
        let standing_set = self.heads.derive(child, self.standing_disposition(child)).await?;
        let plan = SealPlan::for_drop(
            &standing_set,
            dropped_set,
            SealOp::Drop { expected_version: version, standing, evidence: discard_evidence(order, target) },
            version + 1,
        );
        let tenancy = self.residency.tenancy(child);
        match self.execute_seal_plan_locked(child, &tenancy, plan, Vec::new()).await? {
            SealOutcome::Sealed { version, lsn, .. } => Ok(discarded(claim, birth, version, lsn)),
            SealOutcome::Equivocated(_) => Err(quarantined_during("fork discard")),
        }
    }

    async fn discard_act_record(
        &self, child: Db, order: ForkDiscard, target: &ForkDiscardTarget, claim: Tagged<ForkDisposition>,
        fence: ForkDiscardFence,
    ) -> Result<discard_run::Told<Tagged<ForkDisposition>, DiscardedHead, ForkDiscardFence, Anomaly>> {
        use discard_run::Told;
        let finished = ForkDisposition::Discarded { order, target: target.clone(), fence: fence.clone() };
        Ok(match self.records.put_fork_disposition(&self.pool, child, Some(&claim), &finished).await? {
            CasOutcome::Applied(_) => Told::Recorded(fence),
            CasOutcome::Conflict => {
                let latest = self.records.fork_disposition(&self.pool, child).await?.map(|t| t.value);
                if latest == Some(finished) { Told::Recorded(fence) } else { Told::Moved }
            }
        })
    }

    async fn discard_act_finish(
        &self, child: Db, order: ForkDiscard, target: &ForkDiscardTarget,
        act: discard_run::Act<Tagged<ForkDisposition>, DiscardedHead, ForkDiscardFence>,
    ) -> Result<discard_run::Told<Tagged<ForkDisposition>, DiscardedHead, ForkDiscardFence, Anomaly>> {
        use discard_run::{Act, Told};
        match act {
            Act::See(claim) => self.discard_act_see(child, target, claim).await,
            Act::Judge(claim, head) => self.discard_act_judge(child, order, target, claim, head).await,
            Act::Drop(claim, head) => self.discard_act_drop(child, order, target, claim, head).await,
            Act::Arm(claim, fence) => {
                self.heads.arm_unborn_disposal(child).await?;
                Ok(Told::Armed(claim, fence))
            }
            Act::Record(claim, fence) => self.discard_act_record(child, order, target, claim, fence).await,
            Act::Tidy(fence) => {
                self.heads.run_hygiene(child).await?;
                Ok(Told::Tidied(fence))
            }
            Act::Look | Act::AskSpent | Act::Name | Act::Claim | Act::Retire(_) => {
                Err(Anomaly::from_code(rtdb_cell_records::errors::ACT_ANSWER, format!("{child}: unexpected discard act")))
            }
        }
    }
}

/// The head of a fork that its discard ends or ended, with the verified birth under it.
struct DiscardedHead {
    birth: VerifiedDiscardBirth,
    version: u64,
    /// The end of the log, or the position of the End that stands.
    position: u64,
    standing: Standing,
}

/// Whether a discard fenced the head slot of a fork that was never born.
fn fences_unborn(fence: &ForkDiscardFence) -> bool { matches!(fence, ForkDiscardFence::Unborn(_)) }

fn discard_evidence(order: ForkDiscard, target: &ForkDiscardTarget) -> DropEvidence {
    DropEvidence::ForkDiscard { order, target: Box::new(target.clone()) }
}

/// The fence of a born fork that ended at `position`. An unsigned birth ended before its writer sealed anything, or it is not
/// the fork that was verified.
fn discarded<P>(
    claim: P, birth: VerifiedDiscardBirth, head_version: u64, position: u64,
) -> discard_run::Told<P, DiscardedHead, ForkDiscardFence, Anomaly> {
    let birth = match birth {
        VerifiedDiscardBirth::Sealed(bytes) => DiscardedBirth::Sealed(bytes),
        VerifiedDiscardBirth::Unsealed { root_lsn } if Lsn(position) == root_lsn => DiscardedBirth::EndedBeforeSeal,
        VerifiedDiscardBirth::Unsealed { .. } => return discard_run::Told::Another,
    };
    discard_run::Told::Ended(claim, ForkDiscardFence::Born { head_version, position, unreadable_by_micros: 0, birth })
}

fn undone_tag(why: Undone<Anomaly>) -> (birth_step::UndoneTag, Option<Anomaly>) {
    match why {
        Undone::Spent => (birth_step::UndoneTag::Spent, None),
        Undone::EndsItself => (birth_step::UndoneTag::EndsItself, None),
        Undone::Attached => (birth_step::UndoneTag::Attached, None),
        Undone::Another => (birth_step::UndoneTag::Another, None),
        Undone::Moved => (birth_step::UndoneTag::Moved, None),
        Undone::Unsettled => (birth_step::UndoneTag::Unsettled, None),
        Undone::Failed(error) => (birth_step::UndoneTag::Failed, Some(error)),
    }
}

/// What a caller hears of a discard that did not finish.
fn undiscarded(child: Db, why: Undone<Anomaly>) -> Anomaly {
    use rtdb_cell_records::errors::{ACT_OUTCOME, FORK_ATTACH_SELECTED, FORK_DISPOSITION_MOVED};
    let (tag, failed) = undone_tag(why);
    match (birth_step::undiscarded_error_kind(tag), failed) {
        // The caller learns from the evidence whether this was its fork (`fork_step::over_fork`).
        (birth_step::UndiscardedErrorKind::ForkIdSpent, _) => fork_id_spent(child),
        (birth_step::UndiscardedErrorKind::EndsItself, _) => Anomaly::from_code(FORK_DISPOSITION_MOVED, format!("The end of the fork {child} has not finished; retry")),
        (birth_step::UndiscardedErrorKind::AttachSelected, _) => Anomaly::from_code(FORK_ATTACH_SELECTED, "Attach owns the reserved fork"),
        (birth_step::UndiscardedErrorKind::AnotherReservation, _) => Anomaly::from_code(
            rtdb_log::errors::FORK_DISPOSITION, format!("{child}: the disposal names another fork reservation"),
        ),
        (birth_step::UndiscardedErrorKind::DispositionMoved, _) => Anomaly::from_code(
            FORK_DISPOSITION_MOVED, format!("{child}'s fork disposition moved under the discard; retry"),
        ),
        (birth_step::UndiscardedErrorKind::ActOutcome, _) => Anomaly::from_code(ACT_OUTCOME, format!("{child}: whether the fork was discarded is unknown; retry")),
        (birth_step::UndiscardedErrorKind::Propagate, Some(error)) => error,
        (birth_step::UndiscardedErrorKind::Propagate, None) => Anomaly::from_code(ACT_OUTCOME, format!("{child}: whether the fork was discarded is unknown; retry")),
    }
}
