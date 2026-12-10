//! Database-local retained-cut holds and collection.

use std::{collections::BTreeMap, sync::{Arc, Mutex, Weak}};

use rtdb_history::history_pin::{DEFAULT_PIN_LIMIT, FeedHoldRequest, HeldPin, PIN_EXPIRY, check_window, feed_pin_name, feed_renewal, fold_pin};
use rtdb_value::{
    coord::{DatabaseId, TimedCut, Version},
    error::{Anomaly, IncorrectKind, Kind, NotFoundKind},
    timestamp::Timestamp,
};

use super::{MemoryDatabase, Result};

#[derive(Default)]
pub(super) struct Retention {
    pub(super) floor: u64,
    holds: BTreeMap<String, HeldPin>,
    witnessed_lo: Option<Timestamp>,
    forks: Mutex<Vec<(u64, Weak<()>)>>,
    parent_link: Option<Arc<()>>,
}

impl Retention {
    pub(super) fn at(floor: u64) -> Self {
        Self { floor, ..Self::default() }
    }

    pub(super) fn fork(&self, at: u64, child: &mut Self) {
        let linked = Arc::new(());
        self.forks.lock().expect("memory fork pins").push((at, Arc::downgrade(&linked)));
        child.parent_link = Some(linked);
    }

    fn expire(&mut self) {
        self.holds.retain(|_, pin| pin.holds(self.witnessed_lo));
    }

    pub(super) fn witnessed_time(&self) -> Timestamp {
        self.witnessed_lo.unwrap_or(Timestamp::MIN)
    }

    pub(super) fn pins_before(&self, at: Timestamp) -> u64 {
        self.holds.values().filter(|pin| pin.time < at).count() as u64
    }

    fn oldest(&mut self) -> Option<u64> {
        let forks = self.forks.get_mut().expect("memory fork pins");
        forks.retain(|(_, child)| child.strong_count() > 0);
        self.holds.values().filter_map(|hold| hold.after).chain(forks.iter().map(|(at, _)| *at)).min()
    }
}

impl MemoryDatabase {
    /// Folds the caller's keeper-time lower bound. Commit timestamps cannot expire holds.
    pub fn witness_time(&mut self, witnessed_lo: Timestamp) {
        self.retention.witnessed_lo = self.retention.witnessed_lo.max(Some(witnessed_lo));
        self.retention.expire();
    }

    /// Records a named hold under the caller's stable principal identity.
    /// A repeat returns the original hold's cut, including when it extends the expiry.
    pub fn hold_feed(&mut self, request: FeedHoldRequest, principal: &[u8], time: Timestamp) -> Result<TimedCut> {
        self.require_live()?;
        if request.database != DatabaseId(self.id) {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                "The hold names another database"));
        }
        let name = feed_pin_name(principal, request.client_id);
        let after = request.after.0;
        let held = self.retention.holds.get(&name).copied();
        let basis_time = match held {
            Some(held) => {
                if feed_renewal(&name, held, after, request.until)?.is_none() {
                    let at = held.at.expect("a logged hold has a position");
                    return Ok(self.timed_cut(at, &self.history[&at].state));
                }
                held.time
            }
            None => {
                let state = self.retained(after).map_err(|error| {
                    if after > self.head {
                        Anomaly::from_code(Kind::NotFound(NotFoundKind::CutRetired).code(), "The hold cursor is past the applied head")
                    } else {
                        error
                    }
                })?;
                self.timed_cut(after, state).system_time
            }
        };
        let at = self.next_cut(time)?;
        let pin = HeldPin { time: basis_time, expires: request.until, at: Some(at), after: Some(after) };
        check_window(pin)?;
        if !pin.holds(self.retention.witnessed_lo) {
            return Err(Anomaly::from_code(PIN_EXPIRY, "The pin would expire before it is held"));
        }
        let pin = fold_pin(&name, pin, held, self.retention.holds.len(), DEFAULT_PIN_LIMIT)?;
        self.retention.holds.insert(name, pin);
        self.publish_control(at, time);
        let original = pin.at.expect("a logged hold has a position");
        Ok(self.timed_cut(original, &self.history[&original].state))
    }

    /// Releases the named hold. An absent hold succeeds without recording anything.
    pub fn unhold_feed(&mut self, client_id: u64, principal: &[u8], time: Timestamp) -> Result<()> {
        self.require_live()?;
        let name = feed_pin_name(principal, client_id);
        if self.retention.holds.contains_key(&name) {
            let at = self.next_cut(time)?;
            self.retention.holds.remove(&name);
            self.publish_control(at, time);
        }
        Ok(())
    }

    /// Raise the retained floor and synchronously discard snapshots and change groups below it.
    /// A live feed hold or linked child clamps the floor to its own cut.
    pub fn reclaim(&mut self, requested: Version) -> Result<TimedCut> {
        self.require_live()?;
        if requested.0 > self.head {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                "A history floor is raised to a batch at or below the head"));
        }
        let raised_to = self.retention.oldest().map_or(requested.0, |held| held.min(requested.0));
        self.retention.floor = self.retention.floor.max(raised_to);
        self.history = self.history.split_off(&self.retention.floor);
        let floor = self.retention.floor;
        Ok(self.timed_cut(floor, &self.history[&floor].state))
    }
}
