//! Pins at a time in the history window.
//!
//! A pin is a folded, named hold on a time in this database's own history: it keeps the history floor and the
//! compaction horizon at or below its time until it is released or expires, at most [`MAX_HISTORY_WINDOW`](rtdb_history::history_pin::MAX_HISTORY_WINDOW) after it.
//! What it keeps stays in the database's own files, so erasure reaches it as it reaches any other history.
//! A fork or restore at a pin's time is restorable for as long as the pin holds.

use rtdb_format::log_record::ContinuingRecord as Record;
use rtdb_history::history_pin::{CursorPinCommand, CursorPinGrant, CursorPinWindow, HistoryPinState, PIN_EXPIRY, feed_renewal};
use rtdb_log::{log_error, no_writer, restorable_floor::RestorableFloor};
use rtdb_value::{
    coord::Cut as Basis,
    error::{Anomaly, IncorrectKind, Kind, Result},
    timestamp::Timestamp,
};

use rtdb_fold_persisted::persisted::history::basis_retired;

use super::fork::{ForkHistory, Forks};
use crate::runtime::{CursorCover, CursorPinOrder, HoldBound};

impl Forks<'_> {
    /// Admits or advances a cursor pin on the writer's ordered cut line.
    /// The local pin register holds single-log history. A running shard runtime also holds the pin on every owner.
    /// A consumer whose pin is near its lapse enrolls again at its current cursor ([`CursorPinCommand::Enroll`]): the new enrollment
    /// supersedes the old one, which it never extends (R62).
    pub async fn update_cursor_pin(&mut self, name: String, command: CursorPinCommand) -> Result<CursorPinGrant> {
        // Every owner the cut touches is secured first and stays held until the ordered pin is installed on all of them (R62), so a
        // trim, a floor raise or a handoff between the record and its hold cannot take the history it names.
        let (CursorPinCommand::Enroll { after } | CursorPinCommand::Acknowledge { after, .. }) = command;
        let cover = if self.database.is_sharded() {
            self.database.plane().cursor_cover(self.database, after).await?
        } else {
            CursorCover::local()
        };
        let grant = self.order_cursor_pin(&name, command, cover.certified, cover.time).await?;
        if self.database.is_sharded() {
            let ordered = match command {
                CursorPinCommand::Enroll { after } => CursorPinOrder::Enroll { enrollment: grant.enrollment, after, window: grant.window },
                CursorPinCommand::Acknowledge { enrollment, after } => CursorPinOrder::Acknowledge { enrollment, after },
            };
            self.database.plane().cursor_pin(self.database, &name, ordered).await?;
        }
        drop(cover);
        Ok(grant)
    }

    /// The writer's ordered record of a cursor pin, the part of [`Forks::update_cursor_pin`] every database shares.
    async fn order_cursor_pin(
        &mut self, name: &str, command: CursorPinCommand, certified: Option<rtdb_value::coord::Version>, covered_time: Option<Timestamp>,
    ) -> Result<CursorPinGrant> {
        let name = name.to_owned();
        self.database.refresh().await?;
        self.database.require_admitted(rtdb_tx::request::RequestKind::Write)?;
        let epoch = self.database.authority()?;
        let witnessed = self.database.keeper_time().await?;
        let (after, original_at, existing) = match command {
            CursorPinCommand::Enroll { after } => {
                if let Some(pin) = self.database.head().meta.pin(&name)
                    && let (Some(enrollment), Some(_)) = (pin.at, pin.cursor_started)
                    && pin.after == Some(after.0) && pin.holds(Some(witnessed.lower()))
                    // Inside its notice a repeat is a re-enrollment, a fresh hold that supersedes this one (R62).
                    && witnessed.lower() < CursorPinWindow::from_expiry(pin.expires).warn_at
                {
                    return Ok(CursorPinGrant {
                        enrollment: rtdb_value::coord::Version(enrollment), window: CursorPinWindow::from_expiry(pin.expires),
                        witnessed_upper: witnessed.upper(),
                    });
                }
                (after, None, None)
            }
            CursorPinCommand::Acknowledge { enrollment, after } => {
                let head = self.database.head();
                let pin = head.meta.pin(&name)
                    .filter(|pin| pin.at == Some(enrollment.0) && pin.cursor_started.is_some()
                        && pin.holds(Some(witnessed.lower())))
                    .ok_or_else(|| Anomaly::from_code(crate::errors::CUT_RETIRED, "The cursor pin has lapsed"))?;
                if pin.after == Some(after.0) {
                    return Ok(CursorPinGrant {
                        enrollment, window: CursorPinWindow::from_expiry(pin.expires), witnessed_upper: witnessed.upper(),
                    });
                }
                (after, Some(enrollment), Some(pin))
            }
        };
        let head = self.database.head();
        let log = &self.database.db_log.seat().ok_or_else(no_writer)?.log;
        let floor = RestorableFloor::from_head(&log.head().await.map_err(log_error)?).map_err(log_error)?;
        // A version only a remote owner holds is bounded by the retained certified cut the runtime vouched for, never by this head's own
        // position; its time is the version line's time there, resolved across the owners (R62).
        let newest = certified.map_or(head.cut().basis.position(), |certified| certified.0);
        if after.0 < floor.position || after.0 > newest {
            return Err(basis_retired());
        }
        let time = if after.0 == 0 { None } else {
            match covered_time {
                Some(time) => Some(time),
                None => Some(self.database.fork_history().basis_time(Basis::new(self.database.database_id(), after.0)).await?),
            }
        };
        if time.unwrap_or(Timestamp::MIN) < self.database.fork_history().restorable_range().await?.from {
            return Err(basis_retired());
        }
        let (started, window, append_before) = match existing {
            Some(pin) => (pin.cursor_started.expect("a cursor pin has a start"), CursorPinWindow::from_expiry(pin.expires), pin.expires),
            None => {
                let started = head.meta.witnessed_lo().map_or(witnessed.lower(), |lo| lo.max(witnessed.lower()));
                let window = CursorPinWindow::starting(started, time)?;
                if window.warn_at <= witnessed.upper() {
                    return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::OutOfWindow).code(),
                        "The witnessed enrollment leaves no time before its warning"));
                }
                (started, window, window.warn_at)
            }
        };
        let pin = rtdb_fold_persisted::sections::HistoryPin {
            name, time: time.unwrap_or(Timestamp::MIN).0, expires: window.expires.0, after: Some(after),
            original_at, cursor_started: Some(started.0),
        };
        let logged = self.database.writes().append_cursor_pin(epoch, pin, append_before).await?;
        Ok(CursorPinGrant {
            enrollment: original_at.unwrap_or(logged), window, witnessed_upper: witnessed.upper(),
        })
    }

    /// Pins this database's history from `time` under `name` until `expires`. A repeat with the same name and time
    /// keeps the later expiry.
    /// Refuses `basis-retired` below [`ForkHistory::restorable_range`] or past the head, `PIN_OUT_OF_WINDOW` for an
    /// expiry not after `time` or beyond [`MAX_HISTORY_WINDOW`](rtdb_history::history_pin::MAX_HISTORY_WINDOW) of it, `rtdb/pin-conflict` for a name held at another
    /// time, and `CapacityExceeded` once the database's pin quota is full.
    pub async fn pin_time(&mut self, name: &str, time: Timestamp, expires: Timestamp) -> Result<HistoryPinState> {
        self.database.refresh().await?;
        let held = self.pin_from(name, time, expires, None).await?;
        self.spread_named_floors().await?;
        Ok(held)
    }

    /// Has every owner of the database durably take its live named holds, the whole set as home's head now holds them, before the verb
    /// that changed them answers (R76, [`Plane::named_floors`](super::plane::Plane::named_floors)): a hold is admitted only once every
    /// owner covering the database keeps it, and a release is done only once every owner let it go. At one shard it answers at once.
    /// Refused Busy where an owner did not take it in time; the set stays posted and a repeat of the verb finishes it.
    async fn spread_named_floors(&mut self) -> Result<()> {
        if self.database.is_sharded() {
            self.database.plane().named_floors(self.database).await?;
        }
        Ok(())
    }

    async fn pin_from(&mut self, name: &str, time: Timestamp, expires: Timestamp, after: Option<u64>) -> Result<HistoryPinState> {
        Box::pin(async move {
            let writer_epoch = self.database.authority()?;
            let range = self.database.fork_history().restorable_range().await?;
            // A feed hold's upper bound is its cursor's, which the caller checked against the head or, across owners, the retained
            // certified cut (R76): a version only a remote owner holds lies above home's own range.
            if time < range.from || (after.is_none() && time > range.through) {
                return Err(basis_retired());
            }
            let head = self.database.state().transactions.head();
            let cut = match after {
                Some(position) => position,
                None => rtdb_fold_persisted::persisted::batch_at(head, &self.database.buffers, time).await?.0,
            };
            let log = &self.database.db_log.seat().ok_or_else(no_writer)?.log;
            let floor = RestorableFloor::from_head(&log.head().await.map_err(log_error)?).map_err(log_error)?;
            if cut < floor.position { return Err(basis_retired()); }
            // A repeat of a held pin keeps the version of the record that first set it, which the renewal names.
            let meta = &self.database.state().transactions.head().meta;
            let original_at = meta.pin(name).filter(|held| held.time == time && held.after == after).and_then(|held| held.at);
            let checked = rtdb_value::schema::Framed::encode(&rtdb_fold_persisted::sections::HistoryPin {
                name: name.to_owned(), time: time.0, expires: expires.0, after: after.map(rtdb_value::coord::Version), original_at: None, cursor_started: None,
            })?.into_untyped();
            let pinned = meta.fold_control(&checked, meta.head().basis.position())?;
            let held = pinned.pin(name).map(|held| HistoryPinState { at: original_at, ..held })
                .ok_or_else(|| Anomaly::from_code(PIN_EXPIRY, "The pin would expire before it is held"))?;
            let section = rtdb_value::schema::Framed::encode(&rtdb_fold_persisted::sections::HistoryPin {
                name: name.to_owned(), time: time.0, expires: held.expires.0, after: after.map(rtdb_value::coord::Version),
                original_at: held.at.map(rtdb_value::coord::Version),
                cursor_started: None,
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
                let section = rtdb_value::schema::Framed::encode(&rtdb_fold_persisted::sections::HistoryPinReleased {
                    name: name.to_owned(),
                })?.into_untyped();
                self.database.writes().append_sections(writer_epoch, rtdb_history::Entry::new(vec![section])?).await?;
            }
            // Every owner lets it go before the release answers (R76): a repeat after a Busy refusal finishes it.
            self.spread_named_floors().await?;
            self.database.flush_read().advance_history_floor(writer_epoch).await.map(drop)
        }).await
    }

    /// Holds this database's history from the batch at `after` until `until`, for a change-feed consumer: a pin named
    /// `name`, which expires as any pin does once the folded keeper-witnessed lower bound reaches `until`.
    /// Returns the cut of the first hold record, after `after`.
    /// A repeat of a live hold with the same name and cursor appends a renewal only when `until` extends the expiry.
    /// Refuses as [`Forks::pin_time`] does, and `rtdb/pin-conflict` for a name held from another `after`, matched
    /// exactly rather than by the cursor's batch time.
    ///
    /// Across owners the hold is admitted by every owner's durable floor, never by a reader (R76): `after` is bounded by the retained
    /// certified cut and its time is the version line's ([`Plane::hold_bound`](super::plane::Plane::hold_bound)), so a hold over an owner
    /// seated where no reader of it runs is ordered all the same. Every owner covering the database then takes the hold as its own floor
    /// ([`Forks::spread_named_floors`]), refusing `CUT_RETIRED` where it already retired the hold's history, and only then is the hold
    /// answered. A new hold an owner refuses that way is released again, so no record outlives a refused admission.
    pub async fn pin_feed(&mut self, name: &str, after: u64, until: Timestamp) -> Result<rtdb_value::coord::TimedCut> {
        let bound = if self.database.is_sharded() {
            self.database.plane().hold_bound(self.database, rtdb_value::coord::Version(after)).await?
        } else {
            HoldBound::local()
        };
        self.database.refresh().await?;
        let existing = self.database.head().meta.pin(name);
        let held = match existing {
            Some(held) => {
                if let Some(until) = feed_renewal(name, held, after, until)? {
                    self.pin_from(name, held.time, until, Some(after)).await?;
                }
                held
            }
            None => {
                if bound.certified.is_some_and(|certified| after > certified.0) {
                    return Err(basis_retired());
                }
                let time = match bound.time {
                    Some(time) => time,
                    None => self.database.fork_history().basis_time(Basis::new(self.database.database_id(), after)).await?,
                };
                self.pin_from(name, time, until, Some(after)).await?;
                self.database.head().meta.pin(name).ok_or_else(pin_unknown)?
            }
        };
        if let Err(refused) = self.spread_named_floors().await {
            if existing.is_none() && refused.code == crate::errors::CUT_RETIRED {
                // An owner already retired the history the new hold names: it is not admitted, and its record goes.
                let _ = self.release_pin(name).await;
            }
            return Err(refused);
        }
        let at = held.at.ok_or_else(|| Anomaly::from_code(crate::errors::PIN_POSITION, "A logged pin carries its record's position"))?;
        let system_time = rtdb_fold_persisted::persisted::batch_time(&self.database.head(), &self.database.buffers, rtdb_value::coord::Version(at)).await?;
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
        rtdb_fold_persisted::persisted::batch_time(&head, &self.database.buffers, basis.version()).await
    }
}

impl Forks<'_> {
    /// The pin `name` while it is live by this database's folded witness ([`rtdb_fold_persisted::history::DbHead::live_pins`]).
    fn live_pin(&self, meta: &rtdb_fold_persisted::history::DbHead, name: &str) -> Option<HistoryPinState> {
        meta.live_pins(None).find_map(|(held, pin)| (held == name).then_some(pin))
    }
}

fn pin_unknown() -> Anomaly {
    Anomaly::from_code(crate::errors::PIN_UNKNOWN, "No pin of that name holds")
}
