//! Pins at a time in the history window.
//!
//! A pin is a folded, named hold on a time in this database's own history: it keeps the history floor and the
//! compaction horizon at or below its time until it is released or expires, at most [`MAX_HISTORY_WINDOW`](rtdb_history::history_pin::MAX_HISTORY_WINDOW) after it.
//! What it keeps stays in the database's own files, so erasure reaches it as it reaches any other history.
//! A fork or restore at a pin's time is restorable for as long as the pin holds.

use rtdb_format_keys::log_record::ContinuingRecord as Record;
use rtdb_fold_persisted::{head::HeadState, history::DbHead, sections::HistoryPin};
use rtdb_history::history_pin::{
    CursorPinCommand, CursorPinGrant, CursorPinWindow, HistoryPinState, PIN_EXPIRY, PinAccount, PinClass, PinTerms, expiry_refusal, feed_renewal,
};
use rtdb_domain::{lapse::{ClockBounds, WitnessedLower, WitnessedUpper}, time::TimeWindow};
use rtdb_fold_contract::restorable_floor::RestorableFloor;
use rtdb_reclaim::history::admits_hold;
use rtdb_storage_encoding::{coord::{Cut as Basis, Version}, schema::Framed};
use rtdb_value::{error::{Anomaly, IncorrectKind, Kind, Remedy, Result}, timestamp::Timestamp};

use rtdb_fold_persisted::persisted::history::basis_retired;

use super::{AppendAuthority, fork::{ForkHistory, Forks}};
use rtdb_writer_retention::retention::standing;

#[path = "backup_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod backup_step;
#[path = "backup_w33_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod backup_w33_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod backup_w41_step;

/// The lower end of a time round, whose clock margin the log already took off.
fn lower_of(window: TimeWindow) -> WitnessedLower { WitnessedLower::from_persisted_widened(window.lower().timestamp()) }

/// What a call for a cursor pin comes to: the grant of a pin that already answers it, or what is left to do.
enum CursorStep<T> {
    Granted(CursorPinGrant),
    Onward(T),
}

/// What a cursor pin is asked to hold, and the live pin that an acknowledgement moves.
struct CursorAsked {
    after: Version,
    original_at: Option<Version>,
    existing: Option<HistoryPinState>,
    account: Option<PinAccount>,
}

/// The state that admits a cursor: the captured head, its last position and the floor of the log.
struct CursorBounds {
    head: HeadState,
    newest: u64,
    floor: RestorableFloor,
}

/// A pin that a placement asks for, at the version and the time that it holds.
struct Placed<'a> {
    name: &'a str,
    time: Timestamp,
    expires: Timestamp,
    after: Option<u64>,
    class: PinClass,
    terms: PinTerms,
}

/// Refuses an acknowledgement past the head that admits it.
fn require_admitted_acknowledgement(original_at: Option<Version>, after: Version, newest: u64) -> Result<()> {
    if !backup_w33_step::acknowledgement_past_head_step(original_at.is_some(), after.0, newest) { return Ok(()); }
    Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
        "The cursor acknowledgement exceeds the admitted head").with_remedy(Remedy::CutPastHead { greatest: None }))
}

/// Why a hold is gone: a settlement ended it before its time, or its time came.
fn settled_or_expired(held: HistoryPinState, witnessed: Option<WitnessedLower>) -> Anomaly {
    if !held.holds(witnessed) { return expiry_refusal(held.expires, witnessed); }
    Anomaly::from_code(PIN_EXPIRY, "The hold is settled, so its repeat keeps nothing").with_remedy(Remedy::PinSettled)
}

impl Forks<'_> {
    /// Admits or advances a cursor pin on the writer's ordered cut line.
    /// A consumer whose pin is near its lapse enrolls again at its current cursor.
    /// The new enrollment supersedes its earlier acknowledgment window.
    pub async fn update_cursor_pin(&mut self, name: String, command: CursorPinCommand) -> Result<CursorPinGrant> {
        self.database.refresh().await?;
        self.database.require_admitted(rtdb_tx::request::RequestKind::Write)?;
        let epoch = self.database.authority()?;
        let witnessed = self.database.keeper_time().await?;
        let asked = match self.cursor_asked(&name, command, witnessed)? {
            CursorStep::Granted(grant) => return Ok(grant),
            CursorStep::Onward(asked) => asked,
        };
        let bounds = match self.cursor_bounds(&asked, witnessed).await? {
            CursorStep::Granted(grant) => return Ok(grant),
            CursorStep::Onward(bounds) => bounds,
        };
        let time = self.cursor_time(asked.after, &bounds).await?;
        self.order_cursor(epoch, name, asked, &bounds.head, time, witnessed).await
    }

    /// Reads what `command` asks of the pin `name`.
    fn cursor_asked(&self, name: &str, command: CursorPinCommand, witnessed: TimeWindow) -> Result<CursorStep<CursorAsked>> {
        match command {
            CursorPinCommand::Enroll { after, account } => self.enrollment_asked(name, after, account, witnessed),
            CursorPinCommand::Acknowledge { enrollment, after } =>
                self.acknowledgement_asked(name, enrollment, after, witnessed).map(CursorStep::Onward),
        }
    }

    /// The pin `name`, where it still holds. Refuses a name that was closed.
    fn live_pin(&self, name: &str, witnessed: TimeWindow) -> Result<Option<HistoryPinState>> {
        let head = self.database.applied_head()?;
        if head.meta.pin_closed(name, Some(lower_of(witnessed))) { return Err(rtdb_history::history_pin::closed_refusal(name)); }
        Ok(head.meta.pin(name).filter(|pin| pin.holds(Some(lower_of(witnessed)))))
    }

    /// An enrollment that the live pin already answers is granted again. Another one keeps the account of the live pin.
    fn enrollment_asked(
        &self, name: &str, after: Version, account: Option<PinAccount>, witnessed: TimeWindow,
    ) -> Result<CursorStep<CursorAsked>> {
        let live = self.live_pin(name, witnessed)?;
        if let Some(pin) = live {
            rtdb_history::history_pin::require_same_account(&name, pin, account)?;
            if let Some(grant) = CursorPinGrant::replay(&pin, after, WitnessedUpper::from_widened(witnessed.upper())) {
                return Ok(CursorStep::Granted(grant));
            }
        }
        let account = live.map_or(account, |pin| pin.account);
        Ok(CursorStep::Onward(CursorAsked { after, original_at: None, existing: None, account }))
    }

    /// An acknowledgement answers for the live pin of its enrollment, and for no other.
    fn acknowledgement_asked(&self, name: &str, enrollment: Version, after: Version, witnessed: TimeWindow) -> Result<CursorAsked> {
        let head = self.database.applied_head()?;
        let pin = head.meta.pin(name)
            .filter(|pin| backup_w33_step::is_enrolled(
                pin.at, enrollment.0, pin.cursor_started.is_some(), pin.holds(Some(lower_of(witnessed))),
            ))
            .ok_or_else(|| Anomaly::from_code(rtdb_fold_contract::errors::CUT_RETIRED, "The cursor pin has lapsed"))?;
        let (original_at, existing, account) = (Some(enrollment), Some(pin), pin.account);
        Ok(CursorAsked { after, original_at, existing, account })
    }

    /// The grant of a live pin that already covers the acknowledgement, even if its old cut has retired.
    fn covering_grant(&self, enrollment: Version, pin: HistoryPinState, witnessed: TimeWindow) -> Result<CursorPinGrant> {
        // The pending bound is already widened once, so it never loses `max_ahead_us` again.
        let pending = self.database.db_log.seat().and_then(|seat| seat.witnessed.pending_lower()).map(WitnessedLower::from_safe_lower);
        if !pin.holds(pending) {
            return Err(Anomaly::from_code(rtdb_fold_contract::errors::CUT_RETIRED, "The cursor pin has lapsed"));
        }
        Ok(CursorPinGrant { enrollment, window: CursorPinWindow::from_expiry(pin.expires), witnessed_upper: witnessed.upper() })
    }

    /// The bounds that the cursor has to keep. A live pin that covers an acknowledgement already grants it.
    async fn cursor_bounds(&mut self, asked: &CursorAsked, witnessed: TimeWindow) -> Result<CursorStep<CursorBounds>> {
        let CursorAsked { after, original_at, existing, .. } = *asked;
        let head = self.database.require_prefix()?.capture_basis(self.database.applied_head()?)?;
        let newest = backup_step::last_position(head.ordering_position(), head.cut().basis.position());
        require_admitted_acknowledgement(original_at, after, newest)?;
        if let (Some(enrollment), Some(pin)) = (original_at, existing)
            && pin.covers_acknowledgement(after)
        {
            return self.covering_grant(enrollment, pin, witnessed).map(CursorStep::Granted);
        }
        let floor = self.database.floor_in_force().await?;
        Ok(CursorStep::Onward(CursorBounds { head, newest, floor }))
    }

    /// The time of the commit that the cursor `after` names, once the history that it needs is found readable.
    async fn cursor_time(&mut self, after: Version, bounds: &CursorBounds) -> Result<Option<Timestamp>> {
        let CursorBounds { head, newest, floor } = bounds;
        if !backup_w33_step::retained_cursor_step(after.0, floor.position, *newest) {
            return Err(basis_retired());
        }
        // A cursor inside an in-place restore's undone interval, kept or evicted, holds history that reads as never written:
        // it is refused `feed-restored` with the restore's cap, from which the consumer rebuilds and enrolls again (M30).
        head.meta.check_feed_resume(after.0)?;
        let time = if backup_w33_step::names_commit(after.0) {
            Some(self.database.fork_history().basis_time(Basis::new(self.database.database_id(), after.0)).await?)
        } else { None };
        let read_floor = self.database.fork_history().restorable_range().await?.from;
        if !admits_hold(after.0, backup_w41_step::held_time(time.map(|time| time.0)), floor.position, read_floor.0) {
            return Err(basis_retired());
        }
        Ok(time)
    }

    /// Orders the pin. An acknowledgement keeps the window of its enrollment, and an enrollment starts one.
    async fn order_cursor(
        &mut self, epoch: AppendAuthority, name: String, asked: CursorAsked, head: &HeadState, time: Option<Timestamp>, witnessed: TimeWindow,
    ) -> Result<CursorPinGrant> {
        let CursorAsked { after, original_at, existing, account } = asked;
        let (started, window, append_before) = match existing {
            Some(pin) => {
                let started = pin.cursor_started.ok_or_else(|| {
                    Anomaly::from_code(rtdb_fold_contract::errors::CUT_RETIRED, "The cursor pin has lapsed")
                })?;
                (started, CursorPinWindow::from_expiry(pin.expires), pin.expires)
            }
            None => {
                // `head.meta.witnessed_lower()` is already widened once before folding (zero double margin).
                let fresh = lower_of(witnessed);
                let started = head.meta.witnessed_lower().map_or(fresh, |lo| lo.max(fresh));
                let window = CursorPinWindow::starting_for(started, WitnessedUpper::from_widened(witnessed.upper()), time, ClockBounds::DEFAULT)?;
                (started.as_timestamp(), window, window.warn_at)
            }
        };
        let pin = HistoryPin {
            name, time: backup_w41_step::held_time(time.map(|time| time.0)), expires: window.expires.0, after: Some(after),
            original_at, cursor_started: Some(started.0), class: PinClass::Read,
            settling: None, account,
        };
        let enrollment = self.database.writes().order_cursor_pin(epoch, pin, append_before).await?;
        Ok(CursorPinGrant {
            enrollment, window, witnessed_upper: witnessed.upper(),
        })
    }

    /// Pins the version that stands at `time` under `name` until `expires`. The pin records that version's own time, because a
    /// read judges a version by it: a floor at a later time would keep the version and refuse every read of it.
    /// A repeat at any time at which the same version stands keeps the later expiry.
    /// Refuses `basis-retired` below [`ForkHistory::restorable_range`], past the head or before the first commit, `PIN_OUT_OF_WINDOW` for an
    /// expiry not after the recorded time or beyond [`MAX_HISTORY_WINDOW`](rtdb_history::history_pin::MAX_HISTORY_WINDOW) of it, `rtdb/pin-conflict` for a name that holds another
    /// version, `rtdb/pin-expiry` once the newest keeper witness has reached `expires`, and `CapacityExceeded` naming the class once the durable class of the database's pin register is full.
    /// A named time pin outlives its caller until its expiry, so it is a durable hold (R45).
    pub async fn pin_time(&mut self, name: &str, time: Timestamp, expires: Timestamp) -> Result<HistoryPinState> {
        self.database.refresh().await?;
        self.pin_from(name, time, expires, None, PinClass::Durable, rtdb_history::history_pin::PinTerms::default()).await
    }

    /// Admits the family of a rejected pin where `meta` does not have it yet, and tells whether that took a record.
    async fn admit_rejections(&mut self, meta: &rtdb_fold_persisted::history::DbHead, epoch: AppendAuthority) -> Result<bool> {
        use rtdb_storage_encoding::schema::Schema;

        let inventory = rtdb_fold_persisted::catalog::roots::base_inventory();
        let family = rtdb_fold_persisted::sections::HistoryPinRejected::NAME;
        let Some(admission) = meta.admitted_schemas().lazy_admissions_for(&inventory, |used| used == family)? else { return Ok(false) };
        self.database.writes().append_sections(epoch, rtdb_history::Entry::single(&admission)?).await?;
        Ok(true)
    }

    /// Logs the end that a rejected pin is owed, before the bound that its rejection names.
    async fn record_rejection(
        &mut self, epoch: AppendAuthority, record: rtdb_history::history_pin::PinExpiry, before: Option<Timestamp>,
    ) -> Result<()> {
        let entry = rtdb_history::Entry::single(&rtdb_fold_persisted::sections::HistoryPinRejected(record))?;
        match before {
            Some(before) => self.database.writes().append_sections_before(epoch, entry, before).await,
            None => self.database.writes().append_sections(epoch, entry).await,
        }
    }

    /// Judge at the witness carried by the next record. Even a conflict
    /// can owe a durable end for a closed name or a refused request.
    async fn placement_head(
        &mut self, name: &str, requested: Timestamp, settling: Option<rtdb_history::history_pin::PinSettling>,
    ) -> Result<rtdb_fold_persisted::history::DbHead> {
        let epoch = self.database.authority()?;
        self.database.writes().sample_under(epoch).await?;
        loop {
            let meta = self.database.head_under_next_witness()?;
            let Some(rejection) = meta.pin_rejection(name, requested, settling)? else { return Ok(meta) };
            self.reject_placement(&meta, rejection).await?;
        }
    }

    /// Records `rejection` and refuses with its answer. Returns where the placement has to be judged again under a newer witness.
    async fn reject_placement(&mut self, meta: &DbHead, rejection: rtdb_history::history_pin::PinRejection) -> Result<()> {
        let Some(record) = rejection.record else { return Err(rejection.answer) };
        let epoch = self.database.authority()?;
        // This append can advance the witness and expire the old fence.
        if self.admit_rejections(meta, epoch).await? { return Ok(()); }
        match self.record_rejection(epoch, record, rejection.before).await {
            Err(error) => self.require_newer_witness(meta, error),
            Ok(()) => Err(rejection.answer),
        }
    }

    /// Only a missed append bound under a changed witness permits another judgement.
    fn require_newer_witness(&self, meta: &DbHead, error: Anomaly) -> Result<()> {
        if error.code != crate::errors::SHARD_LATE { return Err(error); }
        let newest = self.database.head_under_next_witness()?.index().witnessed_lower();
        let judged = meta.index().witnessed_lower();
        if backup_step::is_judged_again_in_vain(newest.map(|t| t.as_micros()), judged.map(|t| t.as_micros())) {
            return Err(error);
        }
        Ok(())
    }

    async fn pin_from(
        &mut self, name: &str, time: Timestamp, expires: Timestamp, feed: Option<(u64, Timestamp)>, class: PinClass, terms: rtdb_history::history_pin::PinTerms,
    ) -> Result<HistoryPinState> {
        Box::pin(async move {
            // A shorter renewal may have to record a new release. Preserve
            // the held expiry in the record but bound admission by the request.
            let (after, requested) = backup_w33_step::bounds_asked(feed.map(|(cursor, until)| (cursor, until.0)), expires.0);
            let requested = Timestamp(requested);
            let writer_epoch = self.database.authority()?;
            let time = self.standing_time(time, after).await?;
            let placed = Placed { name, time, expires, after, class, terms };
            loop {
                if let Some(pin) = self.place_pin(writer_epoch, &placed, requested).await? { return Ok(pin); }
            }
        }).await
    }

    /// The time of the version that a pin at `time` holds, or `time` itself for a feed hold at the cursor `after`. Refuses a
    /// version that no read can open.
    async fn standing_time(&mut self, time: Timestamp, after: Option<u64>) -> Result<Timestamp> {
        let range = self.database.fork_history().restorable_range().await?;
        // A feed hold's cursor was checked against the current log cut by its caller.
        if backup_step::is_outside(time.0, range.from.0, range.through.0, after.is_some()) {
            return Err(basis_retired());
        }
        let head = self.database.require_prefix()?.transactions.head();
        let (cut, time) = match after {
            Some(position) => (position, time),
            None => {
                let (at, recorded) = standing(head, &self.database.buffers, time).await?;
                (at.0, recorded.ok_or_else(basis_retired)?)
            }
        };
        let floor = self.database.floor_in_force().await?;
        if !admits_hold(cut, time.0, floor.position, range.from.0) { return Err(basis_retired()); }
        Ok(time)
    }

    /// Judges and appends the pin once. `None` where a newer witness came first, under which it is judged again.
    async fn place_pin(&mut self, writer_epoch: AppendAuthority, placed: &Placed<'_>, requested: Timestamp) -> Result<Option<HistoryPinState>> {
        let Placed { name, terms, .. } = *placed;
        // Judged when the control runs, however long it waited, under the witness that its record will carry.
        let meta = self.placement_head(name, requested, terms.settling).await?;
        rtdb_history::history_pin::require_feed_owner(name, meta.pin(name), terms)?;
        let (section, expires) = self.judged_section(&meta, placed, requested)?;
        if !self.append_pin(writer_epoch, &meta, placed, requested, section).await? { return Ok(None); }
        self.placed_pin(name, expires).map(Some)
    }

    /// The record of the pin and the expiry that it gives, or the refusal of a pin that has expired under the witness of `meta`.
    fn judged_section(&self, meta: &DbHead, placed: &Placed<'_>, requested: Timestamp) -> Result<(Framed, Timestamp)> {
        let Placed { name, time, expires, after, class, .. } = *placed;
        // A repeat of a held pin keeps the version of the record that first set it, which the renewal names.
        let original_at = self.database.applied_head()?.meta.pin(name)
            .filter(|held| backup_step::renews((held.time.0, held.after), (time.0, after), held.class == class)).and_then(|held| held.at);
        let checked = placed.section(expires, None)?;
        let pinned = meta.fold_control(&checked, meta.head().basis.position())?;
        let expires = pinned.pin(name).ok_or_else(|| expiry_refusal(expires, meta.index().witnessed_lower()))?.expires;
        let lower = meta.index().witnessed_lower();
        if rtdb_domain::lapse::lapsed(requested, lower) { return Err(expiry_refusal(requested, lower)); }
        Ok((placed.section(expires, original_at)?, expires))
    }

    /// Appends the pin before the bound that its judgement stands until. `false` where it came too late and a newer witness can
    /// judge it otherwise.
    async fn append_pin(
        &mut self, writer_epoch: AppendAuthority, meta: &DbHead, placed: &Placed<'_>, requested: Timestamp, section: Framed,
    ) -> Result<bool> {
        let Placed { name, terms, .. } = *placed;
        let before = meta.placement_stands_until(name, requested, terms.settling);
        match self.database.writes().append_sections_before(writer_epoch, rtdb_history::Entry::new(vec![section])?, before).await {
            // Nothing was sent. If a newer witness reached the bound first, the pin is judged again under it.
            Err(late) if late.code == crate::errors::SHARD_LATE => {
                self.require_judged_anew(meta, before, requested, late)?;
                Ok(false)
            }
            appended => appended.map(|()| true),
        }
    }

    /// Refuses a pin that came too late for `before`, where no newer witness than the one of `meta` can judge it again.
    fn require_judged_anew(&self, meta: &DbHead, before: Timestamp, requested: Timestamp, late: Anomaly) -> Result<()> {
        let newest = self.database.head_under_next_witness()?.index().witnessed_lower();
        let judged = meta.index().witnessed_lower();
        if !backup_step::is_judged_again_in_vain(newest.map(|lower| lower.as_micros()), judged.map(|lower| lower.as_micros())) { return Ok(()); }
        Err(if backup_step::is_expiry(before.0, requested.0) { expiry_refusal(requested, newest) } else { late })
    }

    /// The pin that an append placed. Its record stands, so a head without it leaves the answer unknown.
    fn placed_pin(&self, name: &str, expires: Timestamp) -> Result<HistoryPinState> {
        let head = self.database.applied_head().map_err(Anomaly::with_prior_use_unknown)?;
        head.meta.pin(name).ok_or_else(|| expiry_refusal(expires, head.meta.index().witnessed_lower()).with_prior_use_unknown())
    }

    /// A close can overtake its placement when the requesting task is cancelled.
    /// Fold that close even on absence. Only an already retained tombstone
    /// makes the append redundant. Authority and floor advancement still apply.
    pub async fn release_pin(&mut self, name: &str) -> Result<()> {
        Box::pin(async move {
            self.database.refresh().await?;
            let writer_epoch = self.database.authority()?;
            if !self.database.applied_head()?.meta.pin_closed(name, None) {
                let section = rtdb_storage_encoding::schema::Framed::encode(&rtdb_fold_persisted::sections::HistoryPinReleased {
                    name: name.to_owned(),
                })?;
                self.database.writes().append_sections(writer_epoch, rtdb_history::Entry::new(vec![section])?).await?;
            }
            // The pin is released. Every collection advances the floor again, so what stops this advance refuses nothing.
            if let Err(error) = self.database.flush_read().advance_history_floor(writer_epoch).await {
                tracing::warn!(database = %self.database.options.database, code = error.code.name, "Could not advance the floor past a released pin");
            }
            Ok(())
        }).await
    }

    /// Settles the pins armed on the transaction keyed `transaction_key` as its definite refusal does, for a refusal that
    /// folds no receipt: logs `HistoryPinRequestRefused`, which frees its placements, keeps the recorded pins it would
    /// have released, and fences the key until the freed placements would have expired.
    /// Returns whether the refusal is definite for the pins: `false` when a receipt of the key recorded its placements
    /// before the refusal folded, so the key applied after all and its answer is unknown to the caller.
    pub async fn refuse_pin_request(&mut self, transaction_key: &[u8]) -> Result<bool> {
        Box::pin(async move {
            let meta = self.database.require_prefix()?.transactions.head().meta.clone();
            if !meta.arms_pins(transaction_key) {
                return Ok(true);
            }
            let placed = meta.arms_placements(transaction_key);
            let writer_epoch = self.database.authority()?;
            let section = rtdb_storage_encoding::schema::Framed::encode(&rtdb_fold_persisted::sections::HistoryPinRequestRefused {
                request: rtdb_history::history_pin::settling_key(transaction_key),
            })?;
            self.database.writes().append_sections(writer_epoch, rtdb_history::Entry::new(vec![section])?).await?;
            let refused = if placed {
                Some(self.database.require_prefix()?.transactions.head().meta.pin_request_refused(transaction_key, None))
            } else {
                None
            };
            Ok(backup_step::is_definite(refused))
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
    /// A held pin that needs no renewal appends nothing, so the authority left by the refresh is its only evidence that no
    /// successor released the pin or restored past it.
    pub async fn pin_feed(
        &mut self, name: &str, after: u64, until: Timestamp, class: PinClass, terms: rtdb_history::history_pin::PinTerms,
    ) -> Result<rtdb_storage_encoding::coord::TimedCut> {
        self.database.refresh().await?;
        self.database.authority()?;
        // A late placement contributes its own end even if its cursor has already retired.
        self.placement_head(name, until, terms.settling).await?;
        let witnessed = self.database.applied_head()?.meta.index().witnessed_lower();
        let existing = self.database.applied_head()?.meta.pin(name);
        rtdb_history::history_pin::require_feed_owner(name, existing, terms)?;
        let held = match existing {
            Some(held) => match feed_renewal(name, held, after, until, class, terms, witnessed)? {
                Some(expires) => self.pin_from(name, held.time, expires, Some((after, until)), class, terms).await?,
                None => self.repeated_hold(name, held, terms)?,
            },
            None => {
                let time = self.database.fork_history().basis_time(Basis::new(self.database.database_id(), after)).await?;
                self.pin_from(name, time, until, Some((after, until)), class, terms).await?
            }
        };
        // The pin is held, by this call or an earlier one, whatever stops its answer.
        self.held_cut(&held).await.map_err(Anomaly::with_prior_use_unknown)
    }

    /// The hold that an earlier call set, where it still keeps its cut for this one.
    fn repeated_hold(&self, name: &str, held: HistoryPinState, terms: PinTerms) -> Result<HistoryPinState> {
        // An earlier call set the hold, so a head that cannot be read does not say that nothing holds.
        let next = self.database.head_under_next_witness().map_err(Anomaly::with_prior_use_unknown)?;
        let lower = next.index().witnessed_lower();
        if next.pin(name).is_none() { return Err(settled_or_expired(held, lower)); }
        rtdb_history::history_pin::check_arm(terms.settling, lower)?;
        if rtdb_domain::lapse::lapsed(held.expires, lower) { return Err(expiry_refusal(held.expires, lower)); }
        Ok(held)
    }

    /// The cut of the record that first set `held`.
    async fn held_cut(&self, held: &HistoryPinState) -> Result<rtdb_storage_encoding::coord::TimedCut> {
        let at = held.at.ok_or_else(|| Anomaly::from_code(crate::errors::PIN_POSITION, "A logged pin carries its record's position"))?;
        let system_time = rtdb_fold_persisted::persisted::batch_time(&self.database.applied_head()?, &self.database.buffers, rtdb_storage_encoding::coord::Version(at)).await?;
        Ok(rtdb_storage_encoding::coord::TimedCut { basis: Basis::new(self.database.database_id(), at), system_time })
    }
}

impl Placed<'_> {
    /// The record of the pin until `expires`. A renewal names the record that first set it.
    fn section(&self, expires: Timestamp, original_at: Option<u64>) -> Result<Framed> {
        Framed::encode(&HistoryPin {
            name: self.name.to_owned(), time: self.time.0, expires: expires.0, after: self.after.map(rtdb_storage_encoding::coord::Version),
            original_at: original_at.map(rtdb_storage_encoding::coord::Version),
            cursor_started: None,
            class: self.class,
            settling: self.terms.settling,
            account: self.terms.account,
        })
    }
}

impl ForkHistory<'_> {
    /// The system time of this database's batch at `basis`; refuses `basis-retired` for a basis of another
    /// database id or past the head.
    pub async fn basis_time(&self, basis: Basis) -> Result<Timestamp> {
        let state = self.database.require_prefix()?;
        let head = state.capture_basis(state.transactions.head().clone())?;
        let newest = backup_step::last_position(head.ordering_position(), head.cut().basis.position());
        if !backup_step::names_batch(basis.database_id() == self.database.database_id(), basis.position(), newest) {
            return Err(basis_retired());
        }
        rtdb_fold_persisted::persisted::batch_time(&head, &self.database.buffers, basis.version()).await
    }
}
