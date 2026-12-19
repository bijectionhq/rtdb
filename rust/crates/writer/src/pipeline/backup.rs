//! Pins at a time in the history window.
//!
//! A pin is a folded, named hold on a time in this database's own history: it keeps the history floor and the
//! compaction horizon at or below its time until it is released or expires, at most [`MAX_HISTORY_WINDOW`](rtdb_history::history_pin::MAX_HISTORY_WINDOW) after it.
//! What it keeps stays in the database's own files, so erasure reaches it as it reaches any other history.
//! A fork or restore at a pin's time is restorable for as long as the pin holds.

use rtdb_format::log_record::ContinuingRecord as Record;
use rtdb_history::history_pin::{CursorPinCommand, CursorPinGrant, CursorPinWindow, HistoryPinState, PinClass};
use rtdb_history::pin_leases::PinKey;
use rtdb_log::{log_error, no_writer, restorable_floor::RestorableFloor};
use rtdb_value::{
    coord::Cut as Basis,
    error::{Anomaly, IncorrectKind, Kind, Result},
    timestamp::Timestamp,
};

use rtdb_fold_persisted::{persisted::{history::basis_retired, retention_version_at}, sections::{HistoryPin, HistoryPinReleased}};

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
        let (after, original_at, existing) = match command {
            CursorPinCommand::Enroll { after } => {
                if let Some(pin) = self.database.head().meta.pin(&name)
                    && let (Some(enrollment), Some(_)) = (pin.at, pin.cursor_started)
                    && pin.after == Some(after.0) && pin.holds(Some(witnessed.lower()))
                    // Inside its notice (no keeper witness places it before `warn_at`, the exact boundary that warns
                    // the consumer) a repeat is a re-enrollment, a fresh hold that supersedes this one (R62).
                    && rtdb_value::lapse::before(CursorPinWindow::from_expiry(pin.expires).warn_at, witnessed.upper())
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
                    .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::CUT_RETIRED, "The cursor pin has lapsed"))?;
                (after, Some(enrollment), Some(pin))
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
        let pin = HistoryPin {
            name, time: time.unwrap_or(Timestamp::MIN).0, expires: window.expires.0, after: Some(after),
            original_at, cursor_started: Some(started.0), class: PinClass::Read, admit_before: started.0, settling: None, account: None,
        };
        let enrollment = self.database.writes().order_pin(epoch, pin, append_before).await?;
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
    /// The writer takes the pin's key itself, after every key of the name: the call is its own order.
    pub async fn pin_time(&mut self, name: &str, time: Timestamp, expires: Timestamp) -> Result<HistoryPinState> {
        self.database.refresh().await?;
        let witnessed = self.database.keeper_time().await?.lower();
        let meta = &self.database.head().meta;
        let window = meta.pin_leases().next_window(name, meta.witnessed_lo().max(Some(witnessed)));
        self.pin_from(HistoryPin {
            name: name.to_owned(), time: time.0, expires: expires.0, after: None, original_at: None, cursor_started: None,
            class: PinClass::Durable, admit_before: window.0, settling: None, account: None,
        }).await?;
        self.database.head().meta.pin(name).ok_or_else(pin_unknown)
    }

    async fn pin_from(&mut self, pin: HistoryPin) -> Result<rtdb_value::coord::Version> {
        Box::pin(async move {
            let writer_epoch = self.database.authority()?;
            let range = self.database.fork_history().restorable_range().await?;
            let time = Timestamp(pin.time);
            // A feed hold's cursor was checked against the current log cut by its caller.
            if time < range.from || (pin.after.is_none() && time > range.through) {
                return Err(basis_retired());
            }
            let cut = match pin.after {
                Some(position) => position.0,
                None => retention_version_at(self.database.state().transactions.head(), &self.database.buffers, time).await?.0,
            };
            let log = &self.database.db_log.seat().ok_or_else(no_writer)?.log;
            let floor = RestorableFloor::from_head(&log.head().await.map_err(log_error)?).map_err(log_error)?;
            if cut < floor.position { return Err(basis_retired()); }
            let before = Timestamp(pin.admit_before.min(pin.expires));
            self.database.writes().order_pin(writer_epoch, pin, before).await
        }).await
    }

    /// Releases the pin `name`, letting the floor and the horizon rise past it; releasing a pin that is not held
    /// changes nothing.
    pub async fn release_pin(&mut self, name: &str) -> Result<()> {
        self.database.refresh().await?;
        let held = self.database.head().meta.pin(name);
        self.end_pin(held.map(|held| PinKey { name: name.to_owned(), admit_before: held.admit_before })).await
    }

    /// Ends a feed pin's key and every earlier key of its name. The release is recorded for a key that no pin holds too,
    /// so a request under it that arrives later is refused. It is never refused for capacity.
    pub async fn release_feed(&mut self, key: PinKey) -> Result<()> {
        self.database.refresh().await?;
        self.end_pin(Some(key)).await
    }

    async fn end_pin(&mut self, key: Option<PinKey>) -> Result<()> {
        Box::pin(async move {
            let writer_epoch = self.database.authority()?;
            if let Some(key) = key {
                let meta = &self.database.head().meta;
                let limits = meta.pin_register(None).limits;
                if meta.pin_leases().clone().swap(std::slice::from_ref(&key), Vec::new(), limits, meta.witnessed_lo())? {
                    let section = rtdb_value::schema::Framed::encode(&HistoryPinReleased(key))?.into_untyped();
                    self.database.writes().append_sections(writer_epoch, rtdb_history::Entry::new(vec![section])?).await?;
                }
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
    /// A repeat under the same `admit_before` returns the same cut and records nothing, and a later one renews the hold.
    /// Refuses as [`Forks::pin_time`] does, `PIN_OUT_OF_WINDOW` for a key that was released, renewed past or is late, and
    /// `rtdb/pin-conflict` for a name held from another `after`, matched exactly rather than by the cursor's batch time,
    /// or for a name live in another register class.
    /// The hold counts in `class`, the register class its holder declared (R45).
    /// `terms` arm the submission whose receipt settles the hold ([`rtdb_history::history_pin::settle_pin`]) and name the
    /// quota account it is charged to ([`rtdb_history::history_pin::PinAccount`]). A renewal that names none keeps the
    /// ones the hold carries, and one that names another request than the hold's unsettled one, or another account, is
    /// refused `rtdb/pin-conflict`.
    pub async fn pin_feed(
        &mut self, name: &str, after: u64, until: Timestamp, class: PinClass, terms: rtdb_history::history_pin::PinTerms,
        admit_before: Timestamp,
    ) -> Result<rtdb_value::coord::TimedCut> {
        self.database.refresh().await?;
        // An arming whose fence the folded witnessed lower bound has reached would arm nothing (`PinFenceSettlement`).
        rtdb_history::history_pin::check_arm(terms.settling, self.database.head().meta.index().witnessed_lo())?;
        let time = match self.database.head().meta.pin(name) {
            Some(held) => held.time,
            None => self.database.fork_history().basis_time(Basis::new(self.database.database_id(), after)).await?,
        };
        let at = self.pin_from(HistoryPin {
            name: name.to_owned(), time: time.0, expires: until.0, after: Some(rtdb_value::coord::Version(after)),
            original_at: None, cursor_started: None, class, admit_before: admit_before.0,
            settling: terms.settling, account: terms.account,
        }).await?;
        let system_time = rtdb_fold_persisted::persisted::batch_time(&self.database.head(), &self.database.buffers, at).await?;
        Ok(rtdb_value::coord::TimedCut { basis: Basis::new(self.database.database_id(), at.0), system_time })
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

fn pin_unknown() -> Anomaly {
    Anomaly::from_code(crate::errors::PIN_UNKNOWN, "No pin of that name holds")
}
