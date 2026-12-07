use std::time::Duration;

use rtdb_store::directory::Db;
use crate::registers::due::DueKind;
use logkeeper_contract::{Refusal, WriteError};
use rtdb_log::{log_error, write_error};
use rtdb_format::census::CensusRegister;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};

use crate::seam::SourceDeclaration;
use crate::decide::{self, CLAIMED_ID_TAKEN, Outcome, Unbound, claim_refused, create_window, unended};
use crate::timers::disposal_marker;

use super::{CellLifecycle, not_writing, unknown};

/// The id a create's database is born under, chosen before it acted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Planned {
    /// Planned by the request's retry record, which no other request shares: a head of it is an earlier attempt's.
    Recorded(Db),
    /// The caller's own id, which this attempt is the first to claim: born only where nothing ever used it.
    Claimed(Db),
}

impl Planned {
    pub fn db(self) -> Db {
        match self {
            Planned::Recorded(db) | Planned::Claimed(db) => db,
        }
    }
}

pub(crate) enum CreateHistory {
    Unrecorded,
    SelfId,
    Explicit { history: Db, census: CensusRegister },
}

impl CellLifecycle {
    /// Create (born `Cold{empty}` keeping `window` from its first cut): `unbound` timer, then the head, then the name,
    /// then a re-read of the head. Storage refuses a window of zero or past 35 days before the head; the tier's cap is
    /// the caller's.
    pub async fn create(&self, name: &str, window: Duration) -> Result<Outcome> { self.create_as(name, window, None, None).await }

    /// [`CellLifecycle::create`] of the database `planned`, when the caller chose its id before acting (the adapter's
    /// lifecycle API records it under the request's retry key). A repeat with the same id finds the head and the name
    /// its earlier attempt made and finishes that attempt, rather than make another database. A planned head its
    /// `unbound` timer already ended refuses [`PLANNED_ENDED`]: that attempt made nothing, and a new id may be planned.
    ///
    /// With `source`, the new database's own writer binds it before the name binds, under the planned id as its retry
    /// key, and parks it again, so it is born parked and bound: a create exists bound or not at all. A refused binding
    /// leaves a parked head no name binds, which the `unbound` timer ends, as it ends a crashed creator's; a repeat binds
    /// again under the same key and answers from its receipt.
    ///
    /// A [`Planned::Claimed`] id is judged only from what is authoritative and read fresh: unless the name already binds
    /// it, a head, a birth root or a tombstone of it refuses, and so does a head another claim creates first, so of two
    /// claims of one id exactly one is born.
    pub async fn create_as(&self, name: &str, window: Duration, planned: Option<Planned>, source: Option<SourceDeclaration>) -> Result<Outcome> {
        self.create_routed_as(name, window, planned, source, None, CreateHistory::Unrecorded).await
    }

    pub(crate) async fn create_routed_as(&self, name: &str, window: Duration, planned: Option<Planned>, source: Option<SourceDeclaration>,
        tier: Option<crate::registers::route::Tier>, history: CreateHistory,
    ) -> Result<Outcome> {
        if source.is_some() && planned.is_none() {
            return Err(Anomaly::incorrect("rtdb.multi/create-source", "A create that binds a source plans its database's id"));
        }
        crate::deployment_name::validate_deployment_name(name)?;
        let db = planned.map_or_else(|| Db(uuid::Uuid::new_v4()), Planned::db);
        let claimed = matches!(planned, Some(Planned::Claimed(_)));
        // A decided create answers before anything reads where its head is: wherever a retry finds the head awake, the
        // name that binds the planned database is the decision.
        if planned.is_some() && let Some(done) = self.planned_done(name, db).await? {
            self.bind(name, db, tier).await?;
            return Ok(done);
        }
        if claimed { self.unclaimed(name, db).await?; }
        // Step 1: a creator that crashes after step 2 leaves one unbound head, which this timer ends.
        let timer = self.timer(DueKind::Unbound, db, self.options.timing.bind);
        self.arm(&timer, Some(name)).await?;
        // Step 2: the decision. A fresh `DbId` cannot meet another database; a planned one meets only its own attempt.
        let _created = match self.head(db).await? {
            Some(existing) if claimed => return Err(claim_refused(name, db, &existing.value)),
            Some(existing) => unended(name, existing)?,
            None => {
                let (history, census) = match history {
                    CreateHistory::Unrecorded => (None, CensusRegister::ungrouped()),
                    CreateHistory::SelfId => (Some(db.0), CensusRegister::ungrouped()),
                    CreateHistory::Explicit { history, census } => (Some(history.0), census),
                };
                let root = self.storage.birth.empty_root(db, window, history, census).await?;
                let log = self.db_log(db);
                match log.create(root).await {
                    Ok(created) => created,
                    // Another claim of the id created the head first.
                    Err(WriteError::Definite(Refusal::Exists)) if claimed => {
                        let existing = self.head(db).await?.ok_or_else(|| unknown(name))?;
                        return Err(claim_refused(name, db, &existing.value));
                    }
                    // Undecided: the retry that re-drives this attempt plans the id as its record's.
                    Err(WriteError::Unknown(_)) if claimed => {
                        return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/claim-unknown",
                            format!("{name}: whether the head of {db} is this claim's is unknown; retry")));
                    }
                    // Another attempt's head, or this one's whose answer was lost (`Unknown`): read it back.
                    Err(WriteError::Definite(Refusal::Exists) | WriteError::Unknown(_)) => {
                        unended(name, self.head(db).await?.ok_or_else(|| unknown(name))?)?
                    }
                    Err(error) => return Err(write_error(error)),
                }
            }
        };
        if let Some(source) = source { self.bind_born_source(db, source).await?; }
        // Step 3: a taken name refuses here, after nothing visible happened; the timer ends the head.
        self.bind(name, db, tier).await?;
        // Step 4: the timer may have ended the head between 2 and 3; never report success on an ended database. A head
        // that moved on without ending is live: once the name binds, any node may wake it.
        if decide::ended_by_bind(self.head(db).await?.as_ref()) {
            self.unbind(name, db).await?;
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/lifecycle-conflict", format!("{name}: the new database ended before its name bound; retry")));
        }
        self.clear(&timer).await;
        Ok(Outcome::Created { db })
    }

    pub(crate) async fn read_birth(&self, db: Db) -> Result<Option<Vec<u8>>> {
        let log = self.db_log(db);
        let Some(head) = self.head(db).await? else { return Ok(None); };
        log.birth_evidence(&head.value).await?.map(|birth| birth.encode()).transpose()
    }

    pub(crate) async fn confirm_birth(&self, db: Db) -> Result<Option<Vec<u8>>> {
        if let Some(birth) = self.read_birth(db).await? {
            return Ok(Some(birth));
        }
        self.wake(db, false).await?;
        self.read_birth(db).await
    }

    /// Refuses a claimed `db` that anything ever used, read fresh: a head (an ended one is [`decide::PLANNED_ENDED`]), a
    /// tombstone, or a birth root that a head never followed.
    pub(super) async fn unclaimed(&self, name: &str, db: Db) -> Result<()> {
        if let Some(existing) = self.head(db).await? { return Err(claim_refused(name, db, &existing.value)); }
        if self.storage.disposal.disposed(db).await? {
            return Err(Anomaly::new(AnomalyCategory::Conflict, decide::PLANNED_ENDED, format!("{name}: {db} is disposed")));
        }
        if self.storage.birth.born(db).await? {
            return Err(Anomaly::new(AnomalyCategory::Forbidden, CLAIMED_ID_TAKEN, format!("{name}: {db} has a birth root")));
        }
        Ok(())
    }

    /// Binds `source` on the new database `db`, which no name binds yet, through its writer here, waking it, then parks
    /// it whether or not the binding took, so the head is `Cold` for the `unbound` timer to end should the name never
    /// bind it.
    async fn bind_born_source(&self, db: Db, source: SourceDeclaration) -> Result<()> {
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        if self.writer(db).is_none() {
            match self.wake_locked(db, false).await? {
                Outcome::Writing { .. } => {}
                other => return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/create-source",
                    format!("{db} did not wake here to bind its source ({other:?}); retry"))),
            }
        }
        let writer = self.writer(db).ok_or_else(not_writing)?;
        let bound = writer.source.bind_source(db.0.as_bytes().to_vec(), source, None).await;
        let parked = self.park_locked(db).await;
        bound?;
        parked.map(drop)
    }

    /// An `unbound` or `fork` timer fired: if no name binds `db`, end its head. Never ends a bound database.
    pub async fn end_unbound(&self, db: Db, name: Option<&str>) -> Result<Outcome> {
        if let Some(record) = self.registers.shared().named_records().named(self.cell(), db).await?
            && record.value.fork_source.is_some()
        {
            let order = super::fork_discard_order(self.cell(), db, &record.value)?;
            return match self.discard_fork(db, order).await {
                Ok((outcome, _)) => Ok(outcome),
                Err(error) if error.code == super::fork_discard::ATTACH_SELECTED => Ok(Outcome::Done),
                Err(error) => Err(error),
            };
        }
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        let provisioned_name = if name.is_none() {
            self.registers.shared().named_records().binding(self.cell(), db).await?
                .filter(|named| named.provisioned.as_ref().is_some_and(|provisioned| {
                    matches!(provisioned.access, rtdb_store::directory::registers::named::TenantAccess::Granted { .. })
                }))
                .map(|named| named.name)
        } else {
            None
        };
        let name = name.or(provisioned_name.as_deref());
        if let Some(name) = name
            && let Some(observed) = self.registers.names().name(&self.options.pool, name).await?
            && observed.value.serving() == Some(db)
        {
            return Ok(Outcome::Done);
        }
        match decide::unbound(self.head(db).await?.as_ref()) {
            Unbound::End { version, through } => {
                self.record_drop(db).await?;
                match self.seal(db, version, decide::end(through)).await? {
                    Ok(_) => self.arm(&disposal_marker(&self.options.pool, db), None).await?,
                    Err(Refusal::Ended { .. } | Refusal::HeadMoved { .. }) => {}
                    Err(error) => return Err(log_error(error)),
                }
                Ok(Outcome::Gone)
            }
            Unbound::Disposal => {
                self.arm(&disposal_marker(&self.options.pool, db), None).await?;
                Ok(Outcome::Done)
            }
            Unbound::Nothing => Ok(Outcome::Done),
        }
    }

    /// Create with a history window: `window`, or the route's tier's default, checked against the tier before anything
    /// is written. The database is born keeping it from its first record ([`CellLifecycle::create`]): a create either
    /// exists with its window or does not exist.
    pub async fn create_windowed(&self, name: &str, window: Option<Duration>) -> Result<Outcome> {
        self.create_windowed_as(name, window, None, None).await
    }

    /// [`CellLifecycle::create_windowed`] of the database `planned`, bound to `source` ([`CellLifecycle::create_as`]).
    pub async fn create_windowed_as(&self, name: &str, window: Option<Duration>, planned: Option<Planned>, source: Option<SourceDeclaration>) -> Result<Outcome> {
        let window = create_window(self.tier(name).await?, window)?;
        self.create_as(name, window, planned, source).await
    }
}
