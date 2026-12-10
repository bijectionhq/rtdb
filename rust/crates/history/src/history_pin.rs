//! Passive history pin policy shared by the durable fold and the embedded data plane.

use std::time::Duration;

use serde::{Deserialize, Serialize};

use rtdb_value::{coord::{DatabaseId, Version}, error::{Anomaly, Code, IncorrectKind, Kind, Overload, Result, PIN_CONFLICT, PIN_OUT_OF_WINDOW}, timestamp::Timestamp};

/// The greatest supported history window and distance from a pin's cut to its expiry.
pub const MAX_HISTORY_WINDOW: Duration = Duration::from_secs(35 * 24 * 60 * 60);
pub const DEFAULT_PIN_LIMIT: usize = 64;
pub const CURSOR_PIN_MAX_LIFETIME: Duration = Duration::from_secs(10 * 60);
pub const CURSOR_PIN_NOTICE: Duration = Duration::from_secs(60);

const CONFLICT: Code = Code::new(PIN_CONFLICT, Kind::Incorrect(IncorrectKind::HoldConflict));
const OUT_OF_WINDOW: Code = Code::new(PIN_OUT_OF_WINDOW, Kind::Incorrect(IncorrectKind::OutOfWindow));
pub const PIN_EXPIRY: Code = Code::new("rtdb/pin-expiry", Kind::Incorrect(IncorrectKind::Invalid));

/// A folded pin: it holds history from `time` while the folded keeper-witnessed lower bound is below `expires`.
/// `at` is the position of the record that first set it, which a repeat of the same pin answers with, and `after` the
/// feed cursor a feed hold was taken from, which a repeat must name exactly.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeldPin {
    pub time: Timestamp,
    pub expires: Timestamp,
    #[serde(default)]
    pub at: Option<u64>,
    #[serde(default)]
    pub after: Option<u64>,
}

impl HeldPin {
    pub fn holds(&self, witnessed_lo: Option<Timestamp>) -> bool {
        witnessed_lo.is_none_or(|lo| lo < self.expires)
    }
}

/// One enrollment's keeper-time deadline. Advancing its cursor does not renew this window.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CursorPinWindow {
    pub warn_at: Timestamp,
    pub expires: Timestamp,
}

impl CursorPinWindow {
    pub fn starting(now: Timestamp, cut_time: Option<Timestamp>) -> Result<Self> {
        let micros = |duration: Duration| i64::try_from(duration.as_micros()).expect("pin durations fit");
        let maximum = now.0.saturating_add(micros(CURSOR_PIN_MAX_LIFETIME));
        let expires = cut_time.map_or(maximum, |time| maximum.min(time.0.saturating_add(micros(MAX_HISTORY_WINDOW))));
        let warn_at = expires.saturating_sub(micros(CURSOR_PIN_NOTICE));
        if warn_at <= now.0 {
            return Err(Anomaly::from_code(OUT_OF_WINDOW, "The retained cut cannot be held long enough to warn before expiry"));
        }
        Ok(Self { warn_at: Timestamp(warn_at), expires: Timestamp(expires) })
    }
}

/// A live feed hold keeps its original cut and appends only an extension of its expiry.
pub fn feed_renewal(name: &str, held: HeldPin, after: u64, until: Timestamp) -> Result<Option<Timestamp>> {
    if held.after != Some(after) {
        return Err(Anomaly::from_code(CONFLICT, "The hold id names a hold from another cursor")
            .with_context("pin", name.into()));
    }
    Ok((until > held.expires).then_some(until))
}

pub fn check_window(pin: HeldPin) -> Result<()> {
    let most = i64::try_from(MAX_HISTORY_WINDOW.as_micros()).unwrap_or(i64::MAX);
    if pin.expires <= pin.time || pin.expires.0.saturating_sub(pin.time.0) > most {
        return Err(Anomaly::from_code(OUT_OF_WINDOW, "A pin expires after its time and within the maximum history window of it")
            .with_context("latest-until", pin.time.0.saturating_add(most).into()));
    }
    Ok(())
}

/// Fold a pin after the owner has removed elapsed entries from its pin register.
pub fn fold_pin(name: &str, pin: HeldPin, held: Option<HeldPin>, count: usize, limit: usize) -> Result<HeldPin> {
    match held {
        Some(held) if held.time == pin.time && held.after == pin.after => {
            Ok(HeldPin { expires: held.expires.max(pin.expires), at: held.at.or(pin.at), ..pin })
        }
        Some(_) => Err(Anomaly::from_code(CONFLICT, "A pin of that name holds another time")
            .with_context("pin", name.into())),
        None if count >= limit => Err(Anomaly::overloaded(Overload::Pins,
            "the database's pin quota is full; retry once a pin is released or expires")),
        None => Ok(pin),
    }
}

/// The typed data-plane hold request, before binding it to an authenticated principal.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FeedHoldRequest {
    pub database: DatabaseId,
    pub client_id: u64,
    pub after: Version,
    pub until: Timestamp,
}

/// The history register name of a client's hold under its authenticated principal.
pub fn feed_pin_name(principal: &[u8], hold_id: u64) -> String {
    use sha2::{Digest, Sha256};

    let mut name = Sha256::new();
    name.update(b"rtdb.adapter.v1.hold\0");
    name.update(principal);
    name.update(b"\0");
    name.update(hold_id.to_be_bytes());
    name.finalize().iter().map(|byte| format!("{byte:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn feed_pin_renewal_preserves_its_cursor_and_never_shortens_expiry() {
        let pin = HeldPin { time: Timestamp(10), expires: Timestamp(20), at: Some(3), after: Some(2) };
        assert_eq!(feed_renewal("feed", pin, 2, Timestamp(19)).unwrap(), None);
        assert_eq!(feed_renewal("feed", pin, 2, Timestamp(21)).unwrap(), Some(Timestamp(21)));
        assert_eq!(feed_renewal("feed", pin, 3, Timestamp(21)).unwrap_err().code, CONFLICT);
        assert!(pin.holds(Some(Timestamp(19))));
        assert!(!pin.holds(Some(Timestamp(20))));
    }
}
