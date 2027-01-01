use rtdb_storage_encoding::coord::Lsn;
use rtdb_fold_core::erasure::LedgerMark;
use rtdb_fold_persisted::head::HeadState;
use rtdb_tx::replay::Committed;
use rtdb_query::sections::read::ReadIndexScope;
use rtdb_storage_encoding::coord::{Cut, DatabaseId};
use rtdb_value::error::{Anomaly, Result};

use super::receipt_evidence::ReceiptsNow;
use super::seat::SeatLifecycle;
use super::AppendAuthority;
use confirm_step::Confirm;
pub(crate) use confirm_step::ReadThrough;
use fresh_w29_step::names_other_pool;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod confirm_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fresh_w29_step;

/// A database cut certified by the serving writer from a fresh round of the log or under the lease of its hold.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReadIndex(Cut);

impl ReadIndex {
    pub fn basis(self) -> Cut { self.0 }
}

impl SeatLifecycle<'_> {
    /// Makes this database's state cover every commit up to now, or refuses, and answers the end that the log had with the
    /// evidence a recorded receipt needs. It never guesses.
    pub(crate) async fn confirm_fresh_read(&mut self) -> Result<(Lsn, ReceiptsNow)> {
        let end = self.database.db_log.fresh_end().await?;
        let read = self.confirm_end(end).await?;
        self.database.require_prefix()?;
        let current = ReceiptsNow::of_read(&read, self.database.applied_prefix()?).ok_or_else(rtdb_log::errors::no_writer)?;
        Ok((Lsn(read.through()), current))
    }

    /// Certifies the exact position `end`, which the log answered, under the seat of this writer.
    pub(super) async fn certify_read_index(&mut self, end: Lsn, scope: Option<ReadIndexScope>) -> Result<ReadIndex> {
        let held = self.admit_read_index(scope)?;
        let read = self.confirm_end(end).await?;
        self.read_index_at(held, read)
    }

    /// Certifies this writer's applied head under the lease of its hold, or `None` once the lease has lapsed.
    pub(super) async fn certify_leased_read_index(&mut self, scope: Option<ReadIndexScope>) -> Result<Option<ReadIndex>> {
        let held = self.admit_read_index(scope)?;
        let Some(read) = self.confirm_leased().await? else { return Ok(None) };
        self.read_index_at(held, read).map(Some)
    }

    fn admit_read_index(&self, scope: Option<ReadIndexScope>) -> Result<AppendAuthority> {
        let held = self.database.authority()?;
        let db = &self.database.options.place;
        let admission = self.database.seat.admission.suspension;
        if let Some(scope) = scope {
            if names_other_pool(scope.pool.as_deref().map(|pool| pool == db.pool.name.as_str())) {
                return Err(Anomaly::from_code(crate::errors::WORKLOAD_GRANT, "The workload grant names a different writer pool"));
            }
            admission.require_scope(db, held.epoch.0, scope.epoch.0)?;
        } else {
            admission.require_unsuspended(db)?;
        }
        Ok(held)
    }

    fn read_index_at(&mut self, held: AppendAuthority, read: ReadThrough) -> Result<ReadIndex> {
        self.database.require_authority(held)?;
        let version = self.confirmed_prefix(&read)?.stream.version(Lsn(read.through()))?;
        Ok(ReadIndex(Cut { database: read.database(), version }))
    }

    /// The applied head that holds `read`, and the ledger mark that its masks hold.
    pub(super) fn confirmed_head(&self, read: ReadThrough) -> Result<(HeadState, LedgerMark)> {
        let head = self.confirmed_prefix(&read)?.capture_basis(self.database.applied_head()?)?;
        Ok((head, self.database.erasure_reader.require_reading()?.mark().clone()))
    }

    /// The applied prefix, which still holds `read`. Settling a confirmed read awaits, so the prefix is asked again.
    fn confirmed_prefix(&self, read: &ReadThrough) -> Result<&Committed> {
        let state = self.database.require_prefix()?;
        if !read.held_by(self.database_id(), state.head.0) { return Err(rtdb_log::errors::no_writer()); }
        Ok(state)
    }

    fn database_id(&self) -> DatabaseId { DatabaseId(self.database.database_id()) }

    /// Confirms a linearizable read at this serving writer's applied head under the lease of its hold, with no round of the
    /// log, or answers `None` when the lease no longer holds and the caller confirms through a fresh round.
    ///
    /// The actor reaches the read between append groups, so its applied head covers every batch sent before the read was
    /// invoked. While the lease holds, no successor can have written, so that applied head is the database's latest commit.
    pub(super) async fn confirm_leased(&mut self) -> Result<Option<ReadThrough>> {
        self.database.require_locally_clear()?;
        if self.database.authority().is_err() { return Ok(None) }
        let led = self.database.db_log.seat().and_then(|seat| seat.led());
        let applied = self.database.require_prefix()?.head.0;
        let Some(read) = confirm_step::leased(led, self.database_id(), applied) else { return Ok(None) };
        self.settle_confirmed_read().await?;
        Ok(Some(read))
    }

    /// Answers a fresh read at `end`, the end that the log answered after the read was invoked.
    ///
    /// - **A writer** answers only while the log is still its own and its applied state covers `end`. Where another writer has
    ///   the log, it withdraws.
    /// - **A reader** applies the log through `end`, also of a parked database.
    pub(super) async fn confirm_end(&mut self, end: Lsn) -> Result<ReadThrough> {
        self.database.require_locally_clear()?;
        let read = if self.database.seat.phase.writer().is_some() {
            self.confirm_as_writer(end).await?
        } else {
            self.confirm_as_reader(end).await?
        };
        self.settle_confirmed_read().await?;
        Ok(read)
    }

    async fn settle_confirmed_read(&mut self) -> Result<()> {
        if self.database.seat.phase.writer().is_some() {
            self.database.erasure_work().finish_owed_erasure().await?;
        }
        // A confirmed read applies the committed family mask it reads here directly, at every owner (SHARD-v2 R52): it
        // never waits on a resolution.
        self.database.erasure_work().refresh_ledgers_now().await
    }

    /// Whether this process has the log of its database now. A log that another process took answers so, and is no failure.
    async fn owns_log(&self) -> Result<bool> {
        match self.database.db_log.led_now().await {
            Ok(led) => Ok(led.is_of(self.database_id())),
            Err(refused) if refused.code == rtdb_log::errors::no_writer().code => Ok(false),
            Err(refused) => Err(refused),
        }
    }

    async fn confirm_as_writer(&mut self, end: Lsn) -> Result<ReadThrough> {
        let owns = self.owns_log().await?;
        let applied = self.database.require_prefix()?.head.0;
        match confirm_step::confirm(Some(owns), Some(applied), end.0, self.database_id()) {
            Confirm::Answer(read) => Ok(read),
            Confirm::Uncommitted | Confirm::CatchUp => Err(Anomaly::from_code(crate::errors::FRESH_UNCOMMITTED,
                "The writer's own log holds more than it applied")),
            Confirm::Superseded => {
                self.database.writes().withdraw_writer();
                Err(rtdb_log::errors::no_writer())
            }
        }
    }

    async fn confirm_as_reader(&mut self, end: Lsn) -> Result<ReadThrough> {
        // The log can answer before the actor applies more of it. A covered end needs no replay.
        if matches!(self.reader_confirmation(end), Confirm::CatchUp) { self.database.catch_up(end).await?; }
        match self.reader_confirmation(end) {
            Confirm::Answer(read) => Ok(read),
            Confirm::CatchUp | Confirm::Uncommitted | Confirm::Superseded => Err(Anomaly::from_code(crate::errors::FRESH_UNCOMMITTED,
                "The database has not applied the log through its confirmed end")),
        }
    }

    fn reader_confirmation(&self, end: Lsn) -> Confirm {
        let applied = self.database.seat.phase.ready().map(|state| state.head.0);
        confirm_step::confirm(None, applied, end.0, self.database_id())
    }
}
