use rtdb_storage_encoding::coord::Lsn;
use rtdb_fold_core::erasure::LedgerMark;
use rtdb_fold_persisted::head::HeadState;
use rtdb_log::{FreshCut, FreshProbe};
use rtdb_tx::replay::Committed;
use rtdb_query::sections::read::ReadIndexScope;
use rtdb_storage_encoding::coord::{Cut, DatabaseId};
use rtdb_value::error::{Anomaly, Result};

use super::receipt_evidence::ReceiptsNow;
use super::seat::{SeatLifecycle, SeatStatus};
use super::AppendAuthority;
use confirm_step::{Confirm, Round};
pub(crate) use confirm_step::ReadThrough;
use fresh_w29_step::{Unanswered, catch_up_target, names_other_pool, reader_answer};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod confirm_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fresh_w29_step;

fn round_of(cut: FreshCut) -> Round {
    match cut {
        FreshCut::Hot { target, .. } => Round::Hot { target: target.0 },
        FreshCut::Cold { through, .. } => Round::Cold { through: through.0 },
    }
}

/// A database cut certified by the serving writer from a fresh Logkeeper round or under its head lease.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReadIndex(Cut);

impl ReadIndex {
    pub fn basis(self) -> Cut { self.0 }
}

impl SeatLifecycle<'_> {
    /// Has this database's fresh reads, and its exact mirror's probe, share `probe`'s rounds. A writer that opens
    /// without one takes a probe of its own over its won log. The probe's register is the one the floor in force is
    /// read from.
    pub fn read_fresh(&mut self, probe: FreshProbe) {
        self.database.seat.register = Some(probe.log().clone());
        self.database.seat.fresh = Some(probe);
    }

    /// Makes this database's state cover every commit up to now, or refuses, and answers the position of the round with
    /// the evidence a recorded receipt needs. It never guesses; a database with no probe refuses.
    pub(crate) async fn confirm_fresh_read(&mut self) -> Result<(Lsn, ReceiptsNow)> {
        let Some(probe) = self.database.seat.fresh.clone() else { return Err(unprobed()) };
        let cut = probe.cut().await?;
        let read = self.confirm_cut(cut).await?;
        self.database.require_prefix()?;
        let current = ReceiptsNow::of_read(&read, self.database.applied_prefix()?).ok_or_else(rtdb_log::errors::no_writer)?;
        Ok((Lsn(read.through()), current))
    }

    /// Certifies the round's exact position under the seat that the round confirmed.
    pub(super) async fn certify_read_index(&mut self, cut: FreshCut, scope: Option<ReadIndexScope>) -> Result<ReadIndex> {
        let held = self.admit_read_index(scope)?;
        let read = self.confirm_cut(cut).await?;
        self.read_index_at(held, read)
    }

    /// Certifies this writer's applied head under its head lease, or `None` once the lease has lapsed.
    pub(super) async fn certify_leased_read_index(&mut self, scope: Option<ReadIndexScope>) -> Result<Option<ReadIndex>> {
        let held = self.admit_read_index(scope)?;
        let Some(read) = self.confirm_leased().await? else { return Ok(None) };
        self.read_index_at(held, read).map(Some)
    }

    fn admit_read_index(&self, scope: Option<ReadIndexScope>) -> Result<AppendAuthority> {
        let held = self.database.authority()?;
        let seat = self.database.db_log.seat().ok_or_else(rtdb_log::errors::no_writer)?;
        let db = &seat.log.db;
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

    /// Confirms a linearizable read at this serving writer's applied head under its clock-bounded head lease, with no
    /// Logkeeper round, or answers `None` when the lease no longer holds and the caller confirms through a fresh round.
    ///
    /// The actor reaches the read between append groups, so its applied head covers every batch sent before the read was
    /// invoked. A held lease ([`rtdb_log::segment_log::SeatedLog::leased_head`]) means no successor can have fenced
    /// this segment yet: the lease runs from the send of the latest quorum-acknowledged append and ends one quiet window
    /// later, shortened by the clock-rate drift margin, so that applied head is the database's latest commit.
    pub(super) async fn confirm_leased(&mut self) -> Result<Option<ReadThrough>> {
        self.database.require_locally_clear()?;
        if self.database.authority().is_err() { return Ok(None) }
        let head = self.database.db_log.seat().and_then(|seat| seat.leased_head());
        let applied = self.database.require_prefix()?.head.0;
        let Some(read) = confirm_step::leased(head, self.database_id(), applied) else { return Ok(None) };
        self.settle_confirmed_read().await?;
        Ok(Some(read))
    }

    /// Answers a fresh read at `cut`, which a round sent after the read was invoked returned.
    ///
    /// - **A writer** answers only on a cut of its own segment that its applied state covers. Any other cut means the
    ///   head moved past it: it withdraws.
    /// - **A reader** catches up to an open cut, and answers a parked one only at the root it opened.
    pub(super) async fn confirm_cut(&mut self, cut: FreshCut) -> Result<ReadThrough> {
        self.database.require_locally_clear()?;
        let read = if self.database.seat.phase.writer().is_some() {
            self.confirm_as_writer(cut).await?
        } else {
            self.confirm_as_reader(cut).await?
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

    async fn confirm_as_writer(&mut self, cut: FreshCut) -> Result<ReadThrough> {
        // A roll of this seat installs its fresh segment before it publishes it, so a cut of another segment waits for
        // the roll in flight before it reads as the head moving past this writer; a cut of a segment this seat itself
        // rolled off in place remains covered by this writer's applied state.
        let owns = match (self.database.db_log.seat(), &cut) {
            (Some(seat), FreshCut::Hot { segment, .. }) if seat.writer.owns_segment(*segment) => true,
            (Some(seat), FreshCut::Hot { segment, .. }) => seat.writer.settled().await.owns_segment(*segment),
            _ => false,
        };
        let applied = if owns { Some(self.database.require_prefix()?.head.0) } else { None };
        match confirm_step::confirm(Some(owns), applied, round_of(cut), self.database_id()) {
            Confirm::Answer(read) => Ok(read),
            Confirm::Uncommitted | Confirm::CatchUp => Err(Anomaly::from_code(crate::errors::FRESH_UNCOMMITTED,
                "The writer's own segment has not committed what it accepted")),
            Confirm::Superseded | Confirm::Parked => Err(self.withdraw_superseded()),
        }
    }

    /// Ends the writer role of a seat that the head moved past.
    fn withdraw_superseded(&mut self) -> Anomaly {
        if let Some(seat) = self.database.db_log.seat() { seat.stand().mark_fenced(); }
        self.database.writes().withdraw_writer();
        rtdb_log::errors::no_writer()
    }

    async fn confirm_as_reader(&mut self, cut: FreshCut) -> Result<ReadThrough> {
        // The fresh round can complete before the actor applies more of the same log. A covered cut needs no replay.
        let mut step = self.reader_confirmation(cut);
        if let Some(target) = catch_up_target(&step, round_of(cut)) {
            self.database.catch_up(Lsn(target)).await?;
            step = self.reader_confirmation(cut);
        }
        reader_answer(step, round_of(cut)).map_err(|why| match why {
            Unanswered::Unapplied => Anomaly::from_code(crate::errors::FRESH_UNCOMMITTED,
                "The database has not applied the log through the confirmed head"),
            Unanswered::Parked => Anomaly::from_code(crate::errors::PARKED,
                "The database is parked at a root this database has not opened"),
        })
    }

    fn reader_confirmation(&self, cut: FreshCut) -> Confirm {
        let phase = &self.database.seat.phase;
        confirm_step::confirm_reader(
            phase.ready().map(|state| state.head.0),
            phase.prefix().map(|state| state.head.0),
            round_of(cut),
            self.database_id(),
        )
    }
}

impl SeatStatus<'_> {
    /// The probe this database's fresh reads go through, once it has one.
    pub fn fresh_probe(&self) -> Option<FreshProbe> { self.database.seat.fresh.clone() }

    /// The head register the floor in force is read from, once this database was opened or seated at one.
    pub fn floor_register(&self) -> Option<rtdb_log::DatabaseLog> { self.database.seat.register.clone() }
}

pub(super) fn unprobed() -> Anomaly {
    Anomaly::from_code(crate::errors::FRESH_UNPROBED, "A database with no fresh probe cannot confirm a fresh read")
}
