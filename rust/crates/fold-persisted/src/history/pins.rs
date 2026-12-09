//! Named holds on a database's own history.
//!
//! A pin keeps the history floor, and with it the compaction horizon, at or below its time until it is released or
//! expires. It holds the database's own files, so erasure reaches what it keeps as it reaches any other history.
//! A pin expires once the folded keeper-witnessed lower bound on now reaches its expiry: never by a node's clock, nor
//! by a batch's system time, which a writer's clock stamps. Writer, followers and roots fold the same witnesses, so
//! they drop a pin alike. A database holds at most its quota of pins; one more refuses `Overloaded{pins}`.
//! A pin past its expiry is also inert with nothing folded: what decides retention or schedules work from pins reads
//! [`DbHead::live_pins`], which also takes a keeper-witnessed lower bound its caller fetched itself, so a collector
//! that asks the keepers for a witness lets a parked database's expired pin go without a write. Only an early release
//! is logged (`HistoryPinReleased`).

use rtdb_value::{error::{Anomaly, PIN_CONFLICT, PIN_OUT_OF_WINDOW, Result}, timestamp::Timestamp};

use serde::{Deserialize, Serialize};

use crate::{history::DbHead, meta::MAX_HISTORY_WINDOW};

use super::Retention;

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
    fn holds(&self, witnessed_lo: Option<Timestamp>) -> bool {
        witnessed_lo.is_none_or(|lo| lo < self.expires)
    }
}

impl DbHead {
    /// The pin `name`, while it holds.
    pub fn pin(&self, name: &str) -> Option<HeldPin> {
        self.index.retention.pins.get(name).copied().filter(|pin| pin.holds(self.index.witness.0))
    }

    /// The lowest time any pin still holds, which the history floor and the compaction horizon stay at or below.
    pub fn oldest_pin(&self) -> Option<Timestamp> {
        self.index.retention.pins.values().filter(|pin| pin.holds(self.index.witness.0)).map(|pin| pin.time).min()
    }

    /// The pins that still hold, by name.
    pub fn pins(&self) -> impl Iterator<Item = (&String, HeldPin)> + '_ {
        self.index.retention.pins.iter().filter(|(_, pin)| pin.holds(self.index.witness.0)).map(|(name, pin)| (name, *pin))
    }

    /// The pins that still hold by name, judged against the greater of the folded witnessed lower bound and `witnessed`,
    /// a keeper-witnessed lower bound on now the caller fetched itself (never a node's clock), though nothing folded it.
    /// Every decision on retention reads these.
    pub fn live_pins(&self, witnessed: Option<Timestamp>) -> impl Iterator<Item = (&String, HeldPin)> + '_ {
        let lo = self.index.witness.0.max(witnessed);
        self.index.retention.pins.iter().filter(move |(_, pin)| pin.holds(lo)).map(|(name, pin)| (name, *pin))
    }
}

impl Retention {
    pub(crate) fn apply_pin(&mut self, name: String, pin: HeldPin, witnessed_lo: Option<Timestamp>, limit: usize) -> Result<()> {
        let most = i64::try_from(MAX_HISTORY_WINDOW.as_micros()).unwrap_or(i64::MAX);
        if pin.expires <= pin.time || pin.expires.0.saturating_sub(pin.time.0) > most {
            return Err(Anomaly::from_code(crate::errors::PIN_OUT_OF_WINDOW, "A pin expires after its time and within the maximum history window of it")
                .with_context("latest-until", pin.time.0.saturating_add(most).into()));
        }
        self.expire_pins(witnessed_lo);
        if !self.pins.contains_key(&name) && self.pins.len() >= limit {
            return Err(Anomaly::overloaded(rtdb_value::error::Overload::Pins,
                "the database's pin quota is full; retry once a pin is released or expires"));
        }
        match self.pins.get(&name) {
            Some(held) if held.time == pin.time && held.after == pin.after => {
                self.pins.insert(name, HeldPin { expires: held.expires.max(pin.expires), at: held.at.or(pin.at), ..pin });
            }
            Some(_) => return Err(Anomaly::from_code(crate::errors::PIN_CONFLICT, "A pin of that name holds another time")
                .with_context("pin", name.into())),
            None => { self.pins.insert(name, pin); }
        }
        Ok(())
    }

    pub(crate) fn release_pin(&mut self, name: &str, witnessed_lo: Option<Timestamp>) {
        self.pins.remove(name);
        self.expire_pins(witnessed_lo);
    }

    pub(crate) fn expire_pins(&mut self, witnessed_lo: Option<Timestamp>) {
        let expired: Vec<_> = self.pins.iter().filter(|(_, held)| !held.holds(witnessed_lo))
            .map(|(name, _)| name.clone()).collect();
        for name in expired {
            self.pins.remove(&name);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{history::control_section, meta::HeadLimits, sections::{HistoryPin, HistoryPinReleased}};

    /// The head after folding the history pin `name` logged at `version`.
    fn pin_at(meta: &DbHead, version: u64, name: &str, time: i64, expires: i64, after: Option<u64>) -> Result<DbHead> {
        let pin = HistoryPin { name: name.into(), time, expires, after: after.map(rtdb_value::coord::Version), original_at: None };
        meta.fold_control(&control_section(&pin), version)
    }

    fn pin(meta: &DbHead, name: &str, time: i64, expires: i64) -> Result<DbHead> { pin_at(meta, 1, name, time, expires, None) }

    fn release(meta: &DbHead, name: &str) -> Result<DbHead> {
        meta.fold_control(&control_section(&HistoryPinReleased { name: name.into() }), 1)
    }

    #[test]
    fn a_pin_holds_its_time_until_it_is_released_and_a_repeat_changes_nothing() -> Result<()> {
        let meta = pin(&pin(&DbHead::genesis([1; 16]), "nightly", 5, 100)?, "weekly", 3, 100)?;
        assert_eq!(meta.oldest_pin(), Some(Timestamp(3)));
        assert_eq!(pin(&meta, "nightly", 5, 100)?.pin("nightly").map(|held| held.time), Some(Timestamp(5)));
        assert_eq!(pin(&meta, "nightly", 6, 100).unwrap_err().code.name, "rtdb/pin-conflict");
        let released = release(&meta, "weekly")?;
        assert_eq!(released.oldest_pin(), Some(Timestamp(5)), "a release lets the floor rise to the next pin");
        assert_eq!(release(&released, "weekly")?.oldest_pin(), Some(Timestamp(5)));
        Ok(())
    }

    #[test]
    fn a_pin_beyond_the_window_is_refused_out_of_window() -> Result<()> {
        let most = i64::try_from(MAX_HISTORY_WINDOW.as_micros()).unwrap();
        let meta = DbHead::genesis([1; 16]);
        let beyond = pin(&meta, "long", 0, most + 1).unwrap_err();
        assert_eq!(beyond.code.name, PIN_OUT_OF_WINDOW);
        assert_eq!(beyond.context.get("latest-until").and_then(|until| until.as_i64()), Some(most));
        assert_eq!(pin(&meta, "backwards", 5, 5).unwrap_err().code.name, PIN_OUT_OF_WINDOW);
        Ok(())
    }

    #[test]
    fn a_pin_expires_by_the_witnessed_lower_bound_and_never_by_the_folded_batch_time() -> Result<()> {
        let held = pin(&DbHead::genesis([1; 16]), "nightly", 0, 10)?;
        let stamped = held.advance(rtdb_value::coord::TimedCut { basis: rtdb_value::coord::Cut::new([1; 16], 1), system_time: Timestamp(50) })?;
        assert!(stamped.pin("nightly").is_some(), "a writer's batch time past the expiry does not expire the pin");
        assert!(stamped.witnessed(Timestamp(9)).pin("nightly").is_some());
        let later = stamped.witnessed(Timestamp(10));
        assert_eq!(later.oldest_pin(), None, "the pin stops holding once the witnessed lower bound reaches its expiry");
        assert_eq!(later.witnessed(Timestamp(3)).witnessed_lo(), Some(Timestamp(10)), "the witnessed bound never falls");
        Ok(())
    }

    #[test]
    fn a_pin_name_is_reusable_at_expiry_and_release_removes_elapsed_pins() -> Result<()> {
        let held = pin(&DbHead::genesis([1; 16]), "snapshot", 0, 10)?;
        let expired = held.witnessed(Timestamp(10));
        let reused = pin_at(&expired, 2, "snapshot", 5, 15, None)?;
        assert_eq!(reused.pin("snapshot"), Some(HeldPin { time: Timestamp(5), expires: Timestamp(15), at: Some(2), after: None }));

        let cleaned = release(&expired, "other")?;
        assert!(cleaned.retention().pins.is_empty());
        Ok(())
    }

    #[test]
    fn a_pin_is_inert_once_a_fetched_witness_passes_its_expiry_with_nothing_folded() -> Result<()> {
        let meta = pin(&DbHead::genesis([1; 16]), "nightly", 0, 10)?;
        assert_eq!(meta.live_pins(None).count(), 1);
        assert_eq!(meta.live_pins(Some(Timestamp(9))).count(), 1);
        assert_eq!(meta.live_pins(Some(Timestamp(10))).count(), 0);
        assert!(meta.pin("nightly").is_some(), "the folded pin is unchanged: nothing was written");
        Ok(())
    }

    #[test]
    fn a_repeat_of_a_pin_keeps_the_version_of_the_record_that_first_set_it() -> Result<()> {
        let feed = |meta: &DbHead, version, after| pin_at(meta, version, "feed", 5, 100, Some(after));
        let meta = feed(&feed(&DbHead::genesis([1; 16]), 7, 3)?, 9, 3)?;
        assert_eq!(meta.pin("feed").and_then(|held| held.at), Some(7));
        assert_eq!(meta.head().basis.position(), 0, "a control record folds at the head's cut");
        assert_eq!(feed(&meta, 9, 4).unwrap_err().code.name, PIN_CONFLICT, "a hold from another cursor at the same time conflicts");
        assert_eq!(pin_at(&meta, 10, "feed", 6, 100, None).unwrap_err().category(), rtdb_value::error::AnomalyCategory::Incorrect);
        Ok(())
    }

    #[test]
    fn the_pin_quota_refuses_overloaded_pins() -> Result<()> {
        assert_eq!(HeadLimits::default().pins, 64);
        let limits = HeadLimits { pins: 1, ..HeadLimits::default() };
        let meta = pin(&DbHead::genesis([1; 16]).with_limits(limits), "first", 1, 100)?;
        let error = pin(&meta, "second", 2, 100).unwrap_err();
        assert_eq!(error.overload(), Some(rtdb_value::error::Overload::Pins));
        assert!(pin(&meta, "first", 1, 100).is_ok(), "a repeat of a held pin is not a new one");
        Ok(())
    }
}
