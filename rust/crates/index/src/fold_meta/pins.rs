//! Named holds on a database's own history.
//!
//! A pin keeps the history floor, and with it the compaction horizon, at or below its time until it is released or
//! expires. It holds the database's own files, so erasure reaches what it keeps as it reaches any other history.
//! Expiry goes by the folded head's system time, never a clock, so holder, followers and roots drop a pin alike.

use rtdb_types::{Anomaly, AnomalyCategory, Result, Timestamp};
use serde::{Deserialize, Serialize};

use super::{FoldMeta, MAX_HISTORY_WINDOW};

/// A folded pin: it holds history from `time` while the head's system time is below `expires`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeldPin {
    pub time: Timestamp,
    pub expires: Timestamp,
}

impl FoldMeta {
    /// The pin `name`, while it holds.
    pub fn pin(&self, name: &str) -> Option<HeldPin> {
        self.pins.get(name).copied().filter(|pin| self.head.system_time < pin.expires)
    }

    /// The lowest time any pin still holds, which the history floor and the compaction horizon stay at or below.
    pub fn oldest_pin(&self) -> Option<Timestamp> {
        self.pins.values().filter(|pin| self.head.system_time < pin.expires).map(|pin| pin.time).min()
    }

    /// The pins that still hold, by name.
    pub fn pins(&self) -> impl Iterator<Item = (&String, HeldPin)> + '_ {
        self.pins.iter().filter(|(_, pin)| self.head.system_time < pin.expires).map(|(name, pin)| (name, *pin))
    }

    pub(super) fn apply_pin(&mut self, name: String, pin: HeldPin) -> Result<()> {
        let most = i64::try_from(MAX_HISTORY_WINDOW.as_micros()).unwrap_or(i64::MAX);
        if pin.expires <= pin.time || pin.expires.0.saturating_sub(pin.time.0) > most {
            return Err(Anomaly::incorrect("rtdb/pin-expiry", "A pin expires after its time and within the maximum history window of it"));
        }
        self.expire_pins();
        match self.pins.get(&name) {
            Some(held) if held.time == pin.time => {
                self.pins.insert(name, HeldPin { expires: held.expires.max(pin.expires), ..pin });
            }
            Some(_) => return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb/pin-conflict", "A pin of that name holds another time")
                .with_context("pin", name.into())),
            None => { self.pins.insert(name, pin); }
        }
        Ok(())
    }

    pub(super) fn release_pin(&mut self, name: &str) {
        self.pins.remove(name);
        self.expire_pins();
    }

    fn expire_pins(&mut self) {
        let now = self.head.system_time;
        let expired: Vec<_> = self.pins.iter().filter(|(_, held)| held.expires <= now)
            .map(|(name, _)| name.clone()).collect();
        for name in expired {
            self.pins.remove(&name);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fold_meta::{FoldMetaEffect, FoldMetaLimits};

    fn pin(name: &str, time: i64, expires: i64) -> FoldMetaEffect {
        FoldMetaEffect::Pin { name: name.into(), time: Timestamp(time), expires: Timestamp(expires) }
    }

    #[test]
    fn a_pin_holds_its_time_until_it_is_released_and_a_repeat_changes_nothing() -> Result<()> {
        let meta = FoldMeta::new([1; 16]).apply(pin("nightly", 5, 100))?.apply(pin("weekly", 3, 100))?;
        assert_eq!(meta.oldest_pin(), Some(Timestamp(3)));
        assert_eq!(meta.apply(pin("nightly", 5, 100))?.pin("nightly").map(|held| held.time), Some(Timestamp(5)));
        assert_eq!(meta.apply(pin("nightly", 6, 100)).unwrap_err().code, "rtdb/pin-conflict");
        let released = meta.apply(FoldMetaEffect::ReleasePin { name: "weekly".into() })?;
        assert_eq!(released.oldest_pin(), Some(Timestamp(5)), "a release lets the floor rise to the next pin");
        assert_eq!(released.apply(FoldMetaEffect::ReleasePin { name: "weekly".into() })?.oldest_pin(), Some(Timestamp(5)));
        Ok(())
    }

    #[test]
    fn a_pin_is_bounded_by_the_maximum_window_and_expires_by_folded_time() -> Result<()> {
        let most = i64::try_from(MAX_HISTORY_WINDOW.as_micros()).unwrap();
        let meta = FoldMeta::new([1; 16]);
        assert_eq!(meta.apply(pin("long", 0, most + 1)).unwrap_err().code, "rtdb/pin-expiry");
        assert_eq!(meta.apply(pin("backwards", 5, 5)).unwrap_err().code, "rtdb/pin-expiry");
        let held = meta.apply(pin("nightly", 0, 10))?;
        let later = held.advance(crate::head::Cut { basis: rtdb_types::rtdb_v1::Basis::new([1; 16], 1), system_time: Timestamp(10) })?;
        assert_eq!(later.oldest_pin(), None, "an expired pin stops holding once the folded head reaches its expiry");
        assert!(later.pin("nightly").is_none());
        Ok(())
    }

    #[test]
    fn a_pin_name_is_reusable_at_expiry_and_release_removes_elapsed_pins() -> Result<()> {
        let held = FoldMeta::new([1; 16]).apply(pin("snapshot", 0, 10))?;
        let expired = held.advance(crate::head::Cut {
            basis: rtdb_types::rtdb_v1::Basis::new([1; 16], 1), system_time: Timestamp(10),
        })?;
        let reused = expired.apply(pin("snapshot", 5, 15))?;
        assert_eq!(reused.pin("snapshot"), Some(HeldPin { time: Timestamp(5), expires: Timestamp(15) }));

        let cleaned = expired.apply(FoldMetaEffect::ReleasePin { name: "other".into() })?;
        assert!(cleaned.pins.is_empty());
        Ok(())
    }

    #[test]
    fn the_pin_quota_refuses_busy() -> Result<()> {
        let limits = FoldMetaLimits { pins: 1, ..FoldMetaLimits::default() };
        let meta = FoldMeta::new([1; 16]).with_limits(limits).apply(pin("first", 1, 100))?;
        let error = meta.apply(pin("second", 2, 100)).unwrap_err();
        assert_eq!((error.code.as_str(), error.category), ("rtdb/fold-meta-full", AnomalyCategory::Busy));
        Ok(())
    }
}
