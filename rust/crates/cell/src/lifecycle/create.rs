use std::time::Duration;

use rtdb_directory::{Db, DueKind};
use rtdb_logkeeper::log::LogError;
use rtdb_types::{Anomaly, AnomalyCategory, Result};

use crate::db_id;
use crate::decide::{self, Outcome, Unbound, create_window, unended};
use crate::timers::disposal_marker;

use super::{CellLifecycle, log_error, unknown};

impl CellLifecycle {
    /// Create (born `Cold{empty}` keeping `window` from its first cut): `unbound` timer, then the head, then the name,
    /// then a re-read of the head. Storage refuses a window of zero or past 35 days before the head; the tier's cap is
    /// the caller's.
    pub async fn create(&self, name: &str, window: Duration) -> Result<Outcome> { self.create_as(name, window, None).await }

    /// [`CellLifecycle::create`] of the database `planned`, when the caller chose its id before acting (the adapter's
    /// lifecycle API records it under the request's retry key). A repeat with the same id finds the head and the name
    /// its earlier attempt made and finishes that attempt, rather than make another database. A planned head its
    /// `unbound` timer already ended refuses [`PLANNED_ENDED`]: that attempt made nothing, and a new id may be planned.
    pub async fn create_as(&self, name: &str, window: Duration, planned: Option<Db>) -> Result<Outcome> {
        rtdb_lineage::validate_deployment_name(name)?;
        let db = planned.unwrap_or_else(|| Db(uuid::Uuid::new_v4()));
        if planned.is_some() && let Some(done) = self.planned_done(name, db).await? { return Ok(done); }
        // Step 1: a creator that crashes after step 2 leaves one unbound head, which this timer ends.
        let timer = self.timer(DueKind::Unbound, db, self.options.timing.bind);
        self.arm(&timer, Some(name)).await?;
        // Step 2: the decision. A fresh `DbId` cannot meet another database; a planned one meets only its own attempt.
        let created = match self.head(db).await? {
            Some(existing) => unended(name, existing)?,
            None => {
                let root = self.storage.empty_root(db, window).await?;
                match self.own.create(db_id(db), root).await {
                    Ok(created) => created,
                    Err(LogError::Exists) => unended(name, self.head(db).await?.ok_or_else(|| unknown(name))?)?,
                    Err(error) => return Err(log_error(error)),
                }
            }
        };
        // Step 3: a taken name refuses here, after nothing visible happened; the timer ends the head.
        self.bind(name, db).await?;
        // Step 4: the timer may have ended the head between 2 and 3; never report success on an ended database.
        if decide::ended_before_bind(self.head(db).await?.as_ref(), created.version) {
            self.unbind(name, db).await?;
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/lifecycle-conflict", format!("{name}: the new database ended before its name bound; retry")));
        }
        self.clear(&timer).await;
        Ok(Outcome::Created { db })
    }

    /// An `unbound` or `fork` timer fired: if no name binds `db`, end its head. Never ends a bound database.
    pub async fn end_unbound(&self, db: Db, name: Option<&str>) -> Result<Outcome> {
        if let Some(name) = name
            && let Some(observed) = self.registers.name(&self.options.pool, name).await?
            && observed.value.serving() == Some(db)
        {
            return Ok(Outcome::Done);
        }
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        match decide::unbound(self.head(db).await?.as_ref()) {
            Unbound::End { version, root } => {
                match self.own.seal(db_id(db), version, decide::end(root, None)).await {
                    Ok(_) => self.arm(&disposal_marker(&self.options.pool, db), None).await?,
                    Err(LogError::Ended | LogError::Moved { .. }) => {}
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
        self.create_windowed_as(name, window, None).await
    }

    /// [`CellLifecycle::create_windowed`] of the database `planned` ([`CellLifecycle::create_as`]).
    pub async fn create_windowed_as(&self, name: &str, window: Option<Duration>, planned: Option<Db>) -> Result<Outcome> {
        let window = create_window(self.tier(name).await?, window)?;
        self.create_as(name, window, planned).await
    }
}
