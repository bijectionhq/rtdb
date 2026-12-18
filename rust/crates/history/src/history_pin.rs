//! Passive history pin policy shared by the durable fold and the embedded data plane.

use std::time::Duration;

use serde::{Deserialize, Serialize};

use rtdb_value::{coord::{DatabaseId, Version}, error::{Anomaly, Code, IncorrectKind, Kind, Result, PIN_CONFLICT, PIN_OUT_OF_WINDOW}, timestamp::Timestamp};

/// The greatest supported history window and distance from a pin's cut to its expiry.
///
/// With the Cold Parquet archive tier, databases may retain century-scale bitemporal history
/// (up to 100 years / 36,525 days) while hot/warm Arrow tries stay bounded.
pub const MAX_HISTORY_WINDOW: Duration = Duration::from_secs(36_525 * 24 * 60 * 60);
pub const DEFAULT_PIN_LIMIT: usize = 64;
pub const CURSOR_PIN_MAX_LIFETIME: Duration = Duration::from_secs(10 * 60);
pub const CURSOR_PIN_NOTICE: Duration = Duration::from_secs(60);

const CONFLICT: Code = Code::new(PIN_CONFLICT, Kind::Incorrect(IncorrectKind::PinConflict));
const OUT_OF_WINDOW: Code = Code::new(PIN_OUT_OF_WINDOW, Kind::Incorrect(IncorrectKind::OutOfWindow));
pub const PIN_EXPIRY: Code = Code::new("rtdb/pin-expiry", Kind::Incorrect(IncorrectKind::Invalid));

/// A folded pin: it holds history from `time` while the folded keeper-witnessed lower bound is below `expires`.
/// `at` is the position of the record that first set it, which a repeat of the same pin answers with, and `after` the
/// feed cursor a feed hold was taken from, which a repeat must name exactly.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoryPinState {
    pub time: Timestamp,
    pub expires: Timestamp,
    #[serde(default)]
    pub at: Option<u64>,
    #[serde(default)]
    pub after: Option<u64>,
    #[serde(default)]
    pub cursor_started: Option<Timestamp>,
}

impl HistoryPinState {
    /// Whether the pin still holds: it lapses only by [`rtdb_value::lapse::lapsed`] at its expiry.
    pub fn holds(&self, witnessed_lo: Option<Timestamp>) -> bool {
        !rtdb_value::lapse::lapsed(self.expires, witnessed_lo)
    }
}

/// One enrollment's keeper-time deadline. Advancing its cursor does not renew this window.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CursorPinWindow {
    pub warn_at: Timestamp,
    pub expires: Timestamp,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CursorPinCommand {
    Enroll { after: Version },
    Acknowledge { enrollment: Version, after: Version },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CursorPinGrant {
    pub enrollment: Version,
    pub window: CursorPinWindow,
    /// Upper bound of the keeper sample taken during the call, for pacing the notice.
    pub witnessed_upper: Timestamp,
}

impl CursorPinWindow {
    pub fn starting(now: Timestamp, cut_time: Option<Timestamp>) -> Result<Self> {
        let micros = |duration: Duration| i64::try_from(duration.as_micros()).expect("pin durations fit");
        let maximum = now.0.saturating_add(micros(CURSOR_PIN_MAX_LIFETIME));
        let expires = cut_time.map_or(maximum, |time| maximum.min(time.0.saturating_add(micros(MAX_HISTORY_WINDOW))));
        let window = Self::from_expiry(Timestamp(expires));
        if window.warn_at <= now {
            return Err(Anomaly::from_code(OUT_OF_WINDOW, "The retained cut cannot be held long enough to warn before expiry"));
        }
        Ok(window)
    }

    /// Computes a fresh enrollment window from the safe lower bound `started_lower` and verifies that the pre-expiry
    /// warning leaves positive progress time above `witnessed_upper` under the cell's actual X-7 `ClockBounds`.
    pub fn starting_for(
        started_lower: Timestamp,
        witnessed_upper: Timestamp,
        cut_time: Option<Timestamp>,
        bounds: logkeeper_contract::ClockBounds,
    ) -> Result<Self> {
        let window = Self::starting(started_lower, cut_time)?;
        if !bounds.is_valid()
            || !rtdb_value::lapse::renewal_notice_sufficient(
                CURSOR_PIN_NOTICE,
                bounds.max_behind_us,
                bounds.max_ahead_us,
                Duration::ZERO,
            )
            || window.warn_at <= witnessed_upper
        {
            return Err(Anomaly::from_code(
                OUT_OF_WINDOW,
                "The witnessed enrollment leaves no time before its warning",
            ));
        }
        Ok(window)
    }

    pub fn from_expiry(expires: Timestamp) -> Self {
        let notice = i64::try_from(CURSOR_PIN_NOTICE.as_micros()).expect("pin notice fits");
        Self { warn_at: Timestamp(expires.0.saturating_sub(notice)), expires }
    }
}

/// A live feed hold keeps its original cut and appends only an extension of its expiry.
pub fn feed_renewal(name: &str, held: HistoryPinState, after: u64, until: Timestamp) -> Result<Option<Timestamp>> {
    if held.cursor_started.is_some() || held.after != Some(after) {
        return Err(Anomaly::from_code(CONFLICT, "The hold id names a hold from another cursor")
            .with_context("pin", name.into()));
    }
    Ok((until > held.expires).then_some(until))
}

pub fn check_window(pin: HistoryPinState) -> Result<()> {
    let most = i64::try_from(MAX_HISTORY_WINDOW.as_micros()).unwrap_or(i64::MAX);
    if pin.expires <= pin.time || pin.expires.0.saturating_sub(pin.time.0) > most {
        return Err(Anomaly::from_code(OUT_OF_WINDOW, "A pin expires after its time and within the maximum history window of it")
            .with_context("latest-until", pin.time.0.saturating_add(most).into()));
    }
    Ok(())
}

/// Judge the replacement against the live membership of the ordered pin register.
pub fn fold_pin<'a>(
    name: &str, pin: HistoryPinState, pins: impl IntoIterator<Item = (&'a String, &'a HistoryPinState)>,
    limit: usize, witnessed: Option<Timestamp>,
) -> Result<HistoryPinState> {
    let (held, count) = live_membership(name, pins, witnessed);
    match held {
        Some(held) if held.time == pin.time && held.after == pin.after
            && held.cursor_started.is_none() && pin.cursor_started.is_none() =>
        {
            Ok(HistoryPinState { expires: held.expires.max(pin.expires), at: held.at.or(pin.at), ..pin })
        }
        Some(_) => Err(Anomaly::from_code(CONFLICT, "A pin of that name holds another time")
            .with_context("pin", name.into())),
        None => admit_new_pin(pin, count, limit, witnessed),
    }
}

/// Replays a cursor enrollment or a move of that same generation in the shared pin register.
pub fn fold_cursor_pin<'a>(
    name: &str, pin: HistoryPinState, pins: impl IntoIterator<Item = (&'a String, &'a HistoryPinState)>, limit: usize,
    position: u64, witnessed: Option<Timestamp>,
) -> Result<HistoryPinState> {
    let conflict = || Anomaly::from_code(CONFLICT, "The cursor pin does not advance its live enrollment")
        .with_context("pin", name.into());
    let (Some(started), Some(after), Some(enrolled)) = (pin.cursor_started, pin.after, pin.at) else {
        return Err(conflict());
    };
    if after >= position || enrolled > position || !pin.holds(witnessed) {
        return Err(conflict());
    }
    let (held, count) = live_membership(name, pins, witnessed);
    match (enrolled == position, held) {
        (true, held) => {
            let window = CursorPinWindow::starting(started, (after != 0).then_some(pin.time))?;
            if window.expires != pin.expires {
                return Err(conflict());
            }
            match held {
                None => admit_new_pin(pin, count, limit, witnessed),
                // SHARD-v2 R62: a consumer near its pin's lapse enrolls a fresh hold at its current cursor, which supersedes the old one
                // in the same slot. The new hold starts above the old one's cut, so the floor never moves down and no gap opens, and it
                // is a new enrollment with its own fixed window: the old hold's deadline is dropped with it, never extended.
                Some(held) if supersedes(held, pin) => Ok(pin),
                Some(_) => Err(conflict()),
            }
        }
        (false, Some(held)) if held.at == pin.at && held.cursor_started == pin.cursor_started
            && held.expires == pin.expires && held.after.is_some_and(|previous| after > previous)
            && pin.time >= held.time => Ok(pin),
        _ => Err(conflict()),
    }
}

fn live_membership<'a>(
    name: &str, pins: impl IntoIterator<Item = (&'a String, &'a HistoryPinState)>, witnessed: Option<Timestamp>,
) -> (Option<HistoryPinState>, usize) {
    let mut held = None;
    let mut count = 0;
    for (key, pin) in pins {
        if pin.holds(witnessed) {
            count += 1;
            if key.as_str() == name { held = Some(*pin); }
        }
    }
    (held, count)
}

fn admit_new_pin(pin: HistoryPinState, count: usize, limit: usize, witnessed: Option<Timestamp>) -> Result<HistoryPinState> {
    if !pin.holds(witnessed) {
        return Err(Anomaly::from_code(PIN_EXPIRY, "The pin would expire before it is held"));
    }
    if count >= limit { return Err(Anomaly::capacity_exceeded()); }
    Ok(pin)
}

/// Whether the enrollment `pin` may take the place of the live enrollment `held` under one name: a later enrollment, from a cursor
/// that did not move down, ending no sooner (R62).
fn supersedes(held: HistoryPinState, pin: HistoryPinState) -> bool {
    held.cursor_started.is_some() && held.at < pin.at
        && held.after.is_some_and(|previous| pin.after.is_some_and(|after| after >= previous))
        && pin.time >= held.time && pin.expires >= held.expires
}

/// The typed data-plane hold request, before binding it to an authenticated principal.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FeedPinRequest {
    pub database: DatabaseId,
    pub client_id: u64,
    pub after: Version,
    pub until: Timestamp,
}

/// The history register name of a client's hold under its authenticated principal.
pub fn feed_pin_name(principal: &[u8], pin_id: u64) -> String {
    use sha2::{Digest, Sha256};

    let mut name = Sha256::new();
    name.update(b"rtdb.adapter.v1.hold\0");
    name.update(principal);
    name.update(b"\0");
    name.update(pin_id.to_be_bytes());
    name.finalize().iter().map(|byte| format!("{byte:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn the_pin_membership_total_counts_live_keys_once_at_the_ordered_witness() {
        let held = HistoryPinState { time: Timestamp(10), expires: Timestamp(20), at: Some(3), after: None, cursor_started: None };
        let pins = BTreeMap::from([(String::from("first"), held)]);
        let new = HistoryPinState { expires: Timestamp(30), at: Some(4), ..held };
        let full = fold_pin("second", new, &pins, 1, Some(Timestamp(19))).unwrap_err();
        assert_eq!(full.kind, Kind::Conflict(rtdb_value::error::ConflictKind::CapacityExceeded));
        assert!(full.context.is_empty());
        assert_eq!(fold_pin("first", new, &pins, 1, Some(Timestamp(19))).unwrap().at, held.at);
        assert_eq!(fold_pin("first", new, &pins, 1, Some(Timestamp(20))).unwrap(), new);
        assert_eq!(fold_pin("second", new, &pins, 1, Some(Timestamp(20))).unwrap(), new);
        assert_eq!(fold_pin("second", held, &pins, 1, Some(Timestamp(20))).unwrap_err().code, PIN_EXPIRY);

        let started = Timestamp(19);
        let window = CursorPinWindow::starting(started, Some(held.time)).unwrap();
        let enrollment = HistoryPinState {
            expires: window.expires, at: Some(4), after: Some(2), cursor_started: Some(started), ..held
        };
        assert_eq!(fold_cursor_pin("cursor", enrollment, &pins, 1, 4, Some(started)).unwrap_err().kind, full.kind);
        assert_eq!(fold_cursor_pin("cursor", enrollment, &pins, 1, 4, Some(Timestamp(20))).unwrap(), enrollment);
    }

    #[test]
    fn feed_pin_renewal_preserves_its_cursor_and_never_shortens_expiry() {
        let pin = HistoryPinState { time: Timestamp(10), expires: Timestamp(20), at: Some(3), after: Some(2), cursor_started: None };
        assert_eq!(feed_renewal("feed", pin, 2, Timestamp(19)).unwrap(), None);
        assert_eq!(feed_renewal("feed", pin, 2, Timestamp(21)).unwrap(), Some(Timestamp(21)));
        assert_eq!(feed_renewal("feed", pin, 3, Timestamp(21)).unwrap_err().code, CONFLICT);
        assert!(pin.holds(Some(Timestamp(19))));
        assert!(!pin.holds(Some(Timestamp(20))));
    }

    #[test]
    fn cursor_pin_starting_for_rejects_enrollment_whose_warning_is_already_passed_by_upper_bound() {
        let started = Timestamp(10_000_000);
        let bounds = logkeeper_contract::ClockBounds::DEFAULT;
        let ok = CursorPinWindow::starting_for(started, Timestamp(started.0 + 2_000_000), None, bounds).unwrap();
        assert!(ok.warn_at > Timestamp(started.0 + 2_000_000));
        // If witnessed_upper already reaches warn_at (e.g. wide skew or cut near MAX_HISTORY_WINDOW), refuse.
        let refused = CursorPinWindow::starting_for(started, ok.warn_at, None, bounds).unwrap_err();
        assert_eq!(refused.code, OUT_OF_WINDOW);
        // Invalid or excessive clock bounds whose uncertainty band covers the notice window are rejected.
        let invalid = logkeeper_contract::ClockBounds {
            max_behind_us: 2_000_000,
            max_ahead_us: 1_000_000,
            max_rate_ppm: 500,
        };
        assert_eq!(
            CursorPinWindow::starting_for(started, Timestamp(started.0 + 2_000_000), None, invalid).unwrap_err().code,
            OUT_OF_WINDOW
        );
    }
}
