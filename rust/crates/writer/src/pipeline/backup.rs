//! Pins at a time in the history window.
//!
//! A pin is a folded, named hold on a time in this database's own history: it keeps the history floor and the
//! compaction horizon at or below its time until it is released or expires, at most [`MAX_HISTORY_WINDOW`](rtdb_history::history_pin::MAX_HISTORY_WINDOW) after it.
//! What it keeps stays in the database's own files, so erasure reaches it as it reaches any other history.
//! A fork or restore at a pin's time is restorable for as long as the pin holds.

use rtdb_format::log_record::ContinuingRecord as Record;
use rtdb_history::history_pin::{CursorPinCommand, CursorPinGrant, CursorPinWindow, HistoryPinState, PIN_EXPIRY, PinClass, feed_renewal};
use rtdb_log::{log_error, no_writer, restorable_floor::RestorableFloor};
use rtdb_value::{
    coord::Cut as Basis,
    error::{Anomaly, IncorrectKind, Kind, Result},
    timestamp::Timestamp,
};

use rtdb_fold_persisted::persisted::{history::basis_retired, retention_version_at};

use super::fork::{ForkHistory, Forks};

impl Forks<'_> {
    /// Admits or advances a cursor pin on the writer's ordered cut line.
    /// A consumer whose pin is near its lapse enrolls again at its current cursor.
    /// The new enrollment supersedes its earlier acknowledgment window.
    pub async fn update_cursor_pin(&mut self, name: String, command: CursorPinCommand) -> Result<CursorPinGrant> {
        self.database.refresh().await?;
        self.database.require_admitted(rtdb_tx::request::RequestKind::Write)?;
        let epoch = self.database.authority()?;
        let witnessed = self.database.keeper_time().await?;
        let (after, original_at, existing, account) = match command {
            CursorPinCommand::Enroll { after, account } => {
                if self.database.head().meta.pin_closed(&name, Some(witnessed.lower())) {
                    return Err(rtdb_history::history_pin::closed_refusal(&name));
                }
                let live = self.database.head().meta.pin(&name).filter(|pin| pin.holds(Some(witnessed.lower())));
                if let Some(pin) = live {
                    rtdb_history::history_pin::require_same_account(&name, pin, account)?;
                }
                if let Some(pin) = live
                    && let (Some(enrollment), Some(_)) = (pin.at, pin.cursor_started)
                    && pin.after == Some(after.0)
                    // Inside its notice (no keeper witness places it before `warn_at`, the exact boundary that warns
                    // the consumer) a repeat is a re-enrollment, a fresh hold that supersedes this one (R62).
                    && rtdb_value::lapse::before(CursorPinWindow::from_expiry(pin.expires).warn_at, witnessed.upper())
                {
                    return Ok(CursorPinGrant {
                        enrollment: rtdb_value::coord::Version(enrollment), window: CursorPinWindow::from_expiry(pin.expires),
                        witnessed_upper: witnessed.upper(),
                    });
                }
                (after, None, None, live.map_or(account, |pin| pin.account))
            }
            CursorPinCommand::Acknowledge { enrollment, after } => {
                let head = self.database.head();
                let pin = head.meta.pin(&name)
                    .filter(|pin| pin.at == Some(enrollment.0) && pin.cursor_started.is_some()
                        && pin.holds(Some(witnessed.lower())))
                    .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::CUT_RETIRED, "The cursor pin has lapsed"))?;
                (after, Some(enrollment), Some(pin), pin.account)
            }
        };
        let head = self.database.head();
        let newest = head.cut().basis.position();
        if original_at.is_some() && after.0 > newest {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                "The cursor acknowledgement exceeds the admitted head"));
        }
        if let (Some(enrollment), Some(pin)) = (original_at, existing)
            && pin.after.is_some_and(|pinned| after.0 <= pinned)
        {
            // This live pin already covers the acknowledgement, even if its old cut has retired.
            // `pending_lower_under()` is already a widened-once `SafeLowerBound` under the active
            // policy floor — never subtract `max_ahead_us` again.
            let pending = self.database.db_log.seat()
                .and_then(|seat| {
                    seat.witnessed.pending_lower_under(
                        seat.log.verifier.replication().clock_fault_tolerance(),
                        seat.log.policy_floor(),
                    )
                })
                .map(|lo| Timestamp(lo.as_micros()));
            if !pin.holds(pending) {
                return Err(Anomaly::from_code(rtdb_fold_persisted::errors::CUT_RETIRED, "The cursor pin has lapsed"));
            }
            return Ok(CursorPinGrant {
                enrollment, window: CursorPinWindow::from_expiry(pin.expires), witnessed_upper: witnessed.upper(),
            });
        }
        let log = &self.database.db_log.seat().ok_or_else(no_writer)?.log;
        let floor = RestorableFloor::from_head(&log.head().await.map_err(log_error)?).map_err(log_error)?;
        if after.0 < floor.position || after.0 > newest {
            return Err(basis_retired());
        }
        // A cursor inside an in-place restore's undone interval, kept or evicted, holds history that reads as never written:
        // it is refused `feed-restored` with the restore's cap, from which the consumer rebuilds and enrolls again (M30).
        head.meta.check_feed_resume(after.0)?;
        let time = if after.0 == 0 { None } else {
            Some(self.database.fork_history().basis_time(Basis::new(self.database.database_id(), after.0)).await?)
        };
        if time.unwrap_or(Timestamp::MIN) < self.database.fork_history().restorable_range().await?.from {
            return Err(basis_retired());
        }
        let (started, window, append_before) = match existing {
            Some(pin) => (pin.cursor_started.expect("a cursor pin has a start"), CursorPinWindow::from_expiry(pin.expires), pin.expires),
            None => {
                // `head.meta.witnessed_lo()` is already widened once before folding (zero double margin).
                let started = head.meta.witnessed_lo().map_or(witnessed.lower(), |lo| lo.max(witnessed.lower()));
                let window = CursorPinWindow::starting_for(started, witnessed.upper(), time, witnessed.clock_bounds())?;
                (started, window, window.warn_at)
            }
        };
        let pin = rtdb_fold_persisted::sections::HistoryPin {
            name, time: time.unwrap_or(Timestamp::MIN).0, expires: window.expires.0, after: Some(after),
            original_at, cursor_started: Some(started.0), class: PinClass::Read,
            settling: None, account,
        };
        let enrollment = self.database.writes().order_cursor_pin(epoch, pin, append_before).await?;
        Ok(CursorPinGrant {
            enrollment, window, witnessed_upper: witnessed.upper(),
        })
    }

    /// Pins this database's history from `time` under `name` until `expires`. A repeat with the same name and time
    /// keeps the later expiry.
    /// Refuses `basis-retired` below [`ForkHistory::restorable_range`] or past the head, `PIN_OUT_OF_WINDOW` for an
    /// expiry not after `time` or beyond [`MAX_HISTORY_WINDOW`](rtdb_history::history_pin::MAX_HISTORY_WINDOW) of it, `rtdb/pin-conflict` for a name held at another
    /// time, and `CapacityExceeded` naming the class once the durable class of the database's pin register is full.
    /// A named time pin outlives its caller until its expiry, so it is a durable hold (R45).
    pub async fn pin_time(&mut self, name: &str, time: Timestamp, expires: Timestamp) -> Result<HistoryPinState> {
        self.database.refresh().await?;
        self.pin_from(name, time, expires, None, PinClass::Durable, rtdb_history::history_pin::PinTerms::default()).await
    }

    async fn pin_from(
        &mut self, name: &str, time: Timestamp, expires: Timestamp, after: Option<u64>, class: PinClass, terms: rtdb_history::history_pin::PinTerms,
    ) -> Result<HistoryPinState> {
        Box::pin(async move {
            let writer_epoch = self.database.authority()?;
            let range = self.database.fork_history().restorable_range().await?;
            // A feed hold's cursor was checked against the current log cut by its caller.
            if time < range.from || (after.is_none() && time > range.through) {
                return Err(basis_retired());
            }
            let head = self.database.state().transactions.head();
            let cut = match after {
                Some(position) => position,
                None => retention_version_at(head, &self.database.buffers, time).await?.0,
            };
            let log = &self.database.db_log.seat().ok_or_else(no_writer)?.log;
            let floor = RestorableFloor::from_head(&log.head().await.map_err(log_error)?).map_err(log_error)?;
            if cut < floor.position { return Err(basis_retired()); }
            // A repeat of a held pin keeps the version of the record that first set it, which the renewal names.
            let meta = &self.database.state().transactions.head().meta;
            if meta.pin_closed(name, None) {
                return Err(rtdb_history::history_pin::closed_refusal(name));
            }
            if let Some(settling) = terms.settling
                && settling.on == rtdb_history::history_pin::SettlesOn::Refusal
                && meta.request_refused(&settling.request, None)
            {
                return Err(rtdb_history::history_pin::refused_request_refusal(name));
            }
            rtdb_history::history_pin::check_arm(terms.settling, meta.index().witnessed_lo())?;
            rtdb_history::history_pin::require_feed_owner(name, meta.pin(name), terms)?;
            let original_at = meta.pin(name).filter(|held| held.time == time && held.after == after && held.class == class).and_then(|held| held.at);
            let checked = rtdb_value::schema::Framed::encode(&rtdb_fold_persisted::sections::HistoryPin {
                name: name.to_owned(), time: time.0, expires: expires.0, after: after.map(rtdb_value::coord::Version), original_at: None, cursor_started: None,
                class,
                settling: terms.settling,
                account: terms.account,
            })?.into_untyped();
            let pinned = meta.fold_control(&checked, meta.head().basis.position())?;
            let held = pinned.pin(name).map(|held| HistoryPinState { at: original_at, ..held })
                .ok_or_else(|| Anomaly::from_code(PIN_EXPIRY, "The pin would expire before it is held"))?;
            let section = rtdb_value::schema::Framed::encode(&rtdb_fold_persisted::sections::HistoryPin {
                name: name.to_owned(), time: time.0, expires: held.expires.0, after: after.map(rtdb_value::coord::Version),
                original_at: held.at.map(rtdb_value::coord::Version),
                cursor_started: None,
                class,
                settling: terms.settling,
                account: terms.account,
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
            self.database.flush_read().advance_history_floor(writer_epoch).await.map(drop)
        }).await
    }

    /// Settles the pins armed on the transaction keyed `transaction_key` as its definite refusal does, for a refusal that
    /// folds no receipt: logs `HistoryPinRequestRefused`, which frees its placements, keeps the recorded pins it would
    /// have released, and fences the key until the freed placements would have expired.
    /// Returns whether the refusal is definite for the pins: `false` when a receipt of the key recorded its placements
    /// before the refusal folded, so the key applied after all and its answer is unknown to the caller.
    pub async fn refuse_pin_request(&mut self, transaction_key: &[u8]) -> Result<bool> {
        Box::pin(async move {
            let meta = self.database.state().transactions.head().meta.clone();
            if !meta.arms_pins(transaction_key) {
                return Ok(true);
            }
            let placed = meta.arms_placements(transaction_key);
            let writer_epoch = self.database.authority()?;
            let section = rtdb_value::schema::Framed::encode(&rtdb_fold_persisted::sections::HistoryPinRequestRefused {
                request: rtdb_history::history_pin::settling_key(transaction_key),
            })?.into_untyped();
            self.database.writes().append_sections(writer_epoch, rtdb_history::Entry::new(vec![section])?).await?;
            Ok(!placed || self.database.state().transactions.head().meta.pin_request_refused(transaction_key, None))
        }).await
    }

    /// Holds this database's history from the batch at `after` until `until`, for a change-feed consumer: a pin named
    /// `name`, which expires as any pin does once the folded keeper-witnessed lower bound reaches `until`.
    /// Returns the cut of the first hold record, after `after`.
    /// A repeat of a live hold with the same name and cursor appends a renewal only when `until` extends the expiry.
    /// Refuses as [`Forks::pin_time`] does, and `rtdb/pin-conflict` for a name held from another `after`, matched
    /// exactly rather than by the cursor's batch time, or for a name live in the other register class.
    /// The hold counts in `class`, the register class its holder declared (R45).
    /// `terms` arm the submission whose receipt settles the hold ([`rtdb_history::history_pin::settle_pin`]) and name the
    /// quota account it is charged to ([`rtdb_history::history_pin::PinAccount`]).
    /// A renewal keeps the account and the first outstanding arming.
    pub async fn pin_feed(
        &mut self, name: &str, after: u64, until: Timestamp, class: PinClass, terms: rtdb_history::history_pin::PinTerms,
    ) -> Result<rtdb_value::coord::TimedCut> {
        self.database.refresh().await?;
        // An arming whose fence the folded witnessed lower bound has reached would arm nothing (`PinFenceSettlement`).
        rtdb_history::history_pin::check_arm(terms.settling, self.database.head().meta.index().witnessed_lo())?;
        if self.database.head().meta.pin_closed(name, None) {
            return Err(rtdb_history::history_pin::closed_refusal(name));
        }
        if let Some(settling) = terms.settling
            && settling.on == rtdb_history::history_pin::SettlesOn::Refusal
            && self.database.head().meta.request_refused(&settling.request, None)
        {
            return Err(rtdb_history::history_pin::refused_request_refusal(name));
        }
        let existing = self.database.head().meta.pin(name);
        rtdb_history::history_pin::require_feed_owner(name, existing, terms)?;
        let held = match existing {
            Some(held) => {
                if let Some(expires) = feed_renewal(name, held, after, until, class, terms)? {
                    self.pin_from(name, held.time, expires, Some(after), class, terms).await?;
                }
                held
            }
            None => {
                let time = self.database.fork_history().basis_time(Basis::new(self.database.database_id(), after)).await?;
                self.pin_from(name, time, until, Some(after), class, terms).await?;
                self.database.head().meta.pin(name).ok_or_else(pin_unknown)?
            }
        };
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
