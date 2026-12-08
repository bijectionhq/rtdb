//! Pins at a time in the history window.
//!
//! A pin is a folded, named hold on a time in this database's own history: it keeps the history floor and the
//! compaction horizon at or below its time until it is released or expires, at most [`MAX_HISTORY_WINDOW`](rtdb_fold_persisted::meta::MAX_HISTORY_WINDOW) after it.
//! What it keeps stays in the database's own files, so erasure reaches it as it reaches any other history.
//! A fork or restore at a pin's time is restorable for as long as the pin holds.

use rtdb_format::log_record::Record;
use rtdb_fold_persisted::history::HeldPin;
use rtdb_log::{log_error, no_writer, restorable_floor::RestorableFloor};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp, coord::Cut as Basis};

use rtdb_fold_persisted::persisted::history::basis_retired;

use super::fork::{ForkHistory, Forks};

impl Forks<'_> {
    /// Pins this database's history from `time` under `name` until `expires`. A repeat with the same name and time
    /// keeps the later expiry.
    /// Refuses `basis-retired` below [`ForkHistory::restorable_range`] or past the head, `PIN_OUT_OF_WINDOW` for an
    /// expiry not after `time` or beyond [`MAX_HISTORY_WINDOW`](rtdb_fold_persisted::meta::MAX_HISTORY_WINDOW) of it, `rtdb/pin-conflict` for a name held at another
    /// time, and `Overloaded{pins}` once the database's pin quota is full.
    pub async fn pin_time(&mut self, name: &str, time: Timestamp, expires: Timestamp) -> Result<HeldPin> {
        self.database.refresh().await?;
        self.pin_from(name, time, expires, None).await
    }

    async fn pin_from(&mut self, name: &str, time: Timestamp, expires: Timestamp, after: Option<u64>) -> Result<HeldPin> {
        Box::pin(async move {
            let writer_epoch = self.database.authority()?;
            let range = self.database.fork_history().restorable_range().await?;
            if time < range.from || time > range.through {
                return Err(basis_retired());
            }
            let head = self.database.state().transactions.head();
            let cut = match after {
                Some(position) => position,
                None => rtdb_fold_persisted::persisted::batch_at(head, &self.database.buffers, time).await?,
            };
            let log = &self.database.db_log.seat().ok_or_else(no_writer)?.log;
            let floor = RestorableFloor::from_head(&log.head().await.map_err(log_error)?).map_err(log_error)?;
            if cut < floor.position { return Err(basis_retired()); }
            // A repeat of a held pin keeps the version of the record that first set it, which the renewal names.
            let meta = &self.database.state().transactions.head().meta;
            let original_at = meta.pin(name).filter(|held| held.time == time && held.after == after).and_then(|held| held.at);
            let checked = rtdb_format::schema::Framed::encode(&rtdb_fold_persisted::sections::HistoryPin {
                name: name.to_owned(), time: time.0, expires: expires.0, after: after.map(rtdb_value::coord::Version), original_at: None,
            })?.into_untyped();
            let pinned = meta.fold_control(&checked, meta.head().basis.position())?;
            let held = pinned.pin(name).map(|held| HeldPin { at: original_at, ..held })
                .ok_or_else(|| Anomaly::incorrect("rtdb/pin-expiry", "The pin would expire before it is held"))?;
            let section = rtdb_format::schema::Framed::encode(&rtdb_fold_persisted::sections::HistoryPin {
                name: name.to_owned(), time: time.0, expires: held.expires.0, after: after.map(rtdb_value::coord::Version),
                original_at: held.at.map(rtdb_value::coord::Version),
            })?.into_untyped();
            self.database.writes().append_sections(writer_epoch, rtdb_history::Entry::new(vec![section])?).await?;
            Ok(held)
        }).await
    }

    /// Releases the pin `name`, letting the floor and the horizon rise past it; releasing a pin that is not held
    /// changes nothing.
    pub async fn release_pin(&mut self, name: &str) -> Result<()> {
        Box::pin(async move {
            self.database.refresh().await?;
            let writer_epoch = self.database.authority()?;
            if self.live_pin(&self.database.state().transactions.head().meta, name).is_some() {
                let section = rtdb_format::schema::Framed::encode(&rtdb_fold_persisted::sections::HistoryPinReleased {
                    name: name.to_owned(),
                })?.into_untyped();
                self.database.writes().append_sections(writer_epoch, rtdb_history::Entry::new(vec![section])?).await?;
            }
            self.database.flush_read().advance_history_floor(writer_epoch).await.map(drop)
        }).await
    }

    /// Holds this database's history from the batch at `after` until `until`, for a change-feed consumer: a pin named
    /// `name`, which expires as any pin does once the folded keeper-witnessed lower bound reaches `until`.
    /// Returns the cut of the first hold record, after `after`.
    /// A repeat of a live hold with the same name and cursor appends a renewal only when `until` extends the expiry.
    /// Refuses as [`Forks::pin_time`] does, and `rtdb/pin-conflict` for a name held from another `after`, matched
    /// exactly rather than by the cursor's batch time.
    pub async fn hold_feed(&mut self, name: &str, after: u64, until: Timestamp) -> Result<rtdb_value::coord::TimedCut> {
        self.database.refresh().await?;
        let held = match self.database.head().meta.pin(name) {
            Some(held) if held.after != Some(after) => {
                return Err(Anomaly::incorrect(rtdb_value::error::PIN_CONFLICT, "The hold id names a hold from another cursor")
                    .with_context("pin", name.into()));
            }
            Some(held) => {
                if until > held.expires {
                    self.pin_from(name, held.time, until, Some(after)).await?;
                }
                held
            }
            None => {
                let time = self.database.fork_history().basis_time(Basis::new(self.database.database_id(), after)).await?;
                self.pin_from(name, time, until, Some(after)).await?;
                self.database.head().meta.pin(name).ok_or_else(pin_unknown)?
            }
        };
        let at = held.at.ok_or_else(|| Anomaly::fault("rtdb/pin-position", "A logged pin carries its record's position"))?;
        let system_time = rtdb_fold_persisted::persisted::batch_time(&self.database.head(), &self.database.buffers, at).await?;
        Ok(rtdb_value::coord::TimedCut { basis: Basis::new(self.database.database_id(), at), system_time })
    }
}

impl ForkHistory<'_> {
    /// The system time of this database's batch at `basis`; refuses `basis-retired` for a basis of another
    /// database id or past the head.
    pub async fn basis_time(&self, basis: Basis) -> Result<Timestamp> {
        let head = self.database.state().transactions.head().clone();
        if basis.database_id() != self.database.database_id() || basis.position() > head.cut().basis.position() {
            return Err(basis_retired());
        }
        rtdb_fold_persisted::persisted::batch_time(&head, &self.database.buffers, basis.position()).await
    }
}

impl Forks<'_> {
    /// The pin `name` while it is live by this database's folded witness ([`rtdb_fold_persisted::history::DbHead::live_pins`]).
    fn live_pin(&self, meta: &rtdb_fold_persisted::history::DbHead, name: &str) -> Option<HeldPin> {
        meta.live_pins(None).find_map(|(held, pin)| (held == name).then_some(pin))
    }
}

fn pin_unknown() -> Anomaly {
    Anomaly::new(AnomalyCategory::NotFound, "rtdb/pin-unknown", "No pin of that name holds")
}
