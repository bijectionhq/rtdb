use std::collections::BTreeMap;

use rtdb_value::{error::{Anomaly, Result}, time::Interval, timestamp::Timestamp};
use serde::{Deserialize, Serialize};

use super::RowSize;

/// One key's contribution as valid time advances with the database's system time.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RowTimeline {
    at: Timestamp,
    current: Option<RowSize>,
    changes: BTreeMap<Timestamp, Option<RowSize>>,
}

impl RowTimeline {
    pub fn empty(at: Timestamp) -> Self {
        Self { at, current: None, changes: BTreeMap::new() }
    }

    pub fn current(&self) -> Option<RowSize> { self.current }

    pub fn next_change(&self) -> Option<Timestamp> { self.changes.first_key_value().map(|(time, _)| *time) }

    fn value_at(&self, time: Timestamp) -> Option<RowSize> {
        self.changes.range(..=time).next_back().map_or(self.current, |(_, size)| *size)
    }

    pub fn advance(&mut self, time: Timestamp) -> Result<()> {
        if time < self.at || time == Timestamp::MAX {
            return Err(Anomaly::fault("rtdb.census/timeline-order", "A census timeline must advance in committed time order"));
        }
        if self.next_change().is_some_and(|change| change <= time) {
            self.current = self.value_at(time);
            self.changes = self.changes.split_off(&time);
            self.changes.remove(&time);
        }
        self.at = time;
        Ok(())
    }

    /// Applies a put or delete in event order at the transaction's system time.
    pub fn write(&mut self, time: Timestamp, valid: Interval, size: Option<RowSize>) -> Result<()> {
        self.advance(time)?;
        let lower = valid.lower().max(time);
        let upper = valid.upper();
        if lower >= upper { return Ok(()); }

        let after = self.value_at(upper);
        let before = self.changes.range(..lower).next_back().map_or(self.current, |(_, size)| *size);
        while let Some((&at, _)) = self.changes.range(lower..=upper).next() {
            self.changes.remove(&at);
        }
        if lower == time {
            self.current = size;
        } else if before != size {
            self.changes.insert(lower, size);
        }
        if upper != Timestamp::MAX && after != size {
            self.changes.insert(upper, after);
        }
        Ok(())
    }

    pub fn erase(&mut self, time: Timestamp) -> Result<()> {
        self.advance(time)?;
        self.current = None;
        self.changes.clear();
        Ok(())
    }
}
