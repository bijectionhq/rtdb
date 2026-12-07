use imbl::{OrdMap, OrdSet};
use rtdb_format::{census::CensusRegister, data::{StoredEvent, StoredOperation}};
use rtdb_value::{error::Result, id::{Iid, TableRef}, time::Interval, timestamp::Timestamp};
use serde::{Deserialize, Serialize};

use super::{Aggregate, RowSize, RowTimeline, register_mismatch};

type RowId = (Iid, Iid);

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Row {
    bucket: usize,
    timeline: RowTimeline,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CensusFold {
    time: Timestamp,
    aggregate: Aggregate,
    rows: OrdMap<RowId, Row>,
    due: OrdSet<(Timestamp, RowId)>,
}

impl CensusFold {
    pub fn empty(register: CensusRegister) -> Self {
        Self { time: Timestamp::MIN, aggregate: Aggregate::empty(register), rows: OrdMap::new(), due: OrdSet::new() }
    }

    pub fn aggregate(&self) -> &Aggregate { &self.aggregate }
    pub fn time(&self) -> Timestamp { self.time }

    pub fn apply_event(&mut self, table: &TableRef, table_id: Iid, at: Timestamp, event: StoredEvent) -> Result<()> {
        let id = (table_id, event.iid);
        match event.operation {
            StoredOperation::Put(cells) => {
                let (key, size) = super::measure(table, cells)?;
                self.put(id, &key, at, event.valid_time, size)
            }
            StoredOperation::Delete => self.delete(id, at, event.valid_time),
            StoredOperation::Erase => self.erase(id),
            StoredOperation::Redacted => self.delete(id, at, event.valid_time),
        }
    }

    pub fn advance(&mut self, at: Timestamp) -> Result<()> {
        if at < self.time {
            return Err(rtdb_value::error::Anomaly::fault("rtdb.census/cut-regressed", "The census fold lies above the requested cut"));
        }
        loop {
            let first = self.due.iter().next().copied();
            let Some((_, id)) = first.filter(|&(time, _)| time <= at) else { break; };
            let row = self.rows.get(&id).cloned().ok_or_else(register_mismatch)?;
            let mut next = row.clone();
            next.timeline.advance(at)?;
            self.replace(id, Some(&row), next)?;
        }
        self.time = at;
        Ok(())
    }

    pub fn put(&mut self, id: RowId, key: &[u8], at: Timestamp, valid: Interval, size: RowSize) -> Result<()> {
        let old = self.rows.get(&id).cloned();
        let bucket = self.aggregate.bucket(key);
        let mut next = old.clone().unwrap_or_else(|| Row { bucket, timeline: RowTimeline::empty(at) });
        if next.bucket != bucket { return Err(register_mismatch()); }
        next.timeline.write(at, valid, Some(size))?;
        self.replace(id, old.as_ref(), next)
    }

    pub fn delete(&mut self, id: RowId, at: Timestamp, valid: Interval) -> Result<()> {
        let Some(old) = self.rows.get(&id).cloned() else { return Ok(()); };
        let mut next = old.clone();
        next.timeline.write(at, valid, None)?;
        self.replace(id, Some(&old), next)
    }

    pub fn erase(&mut self, id: RowId) -> Result<()> {
        let Some(row) = self.rows.get(&id) else { return Ok(()); };
        self.aggregate.replace_in(row.bucket, row.timeline.current(), None)?;
        if let Some(time) = row.timeline.next_change() { self.due.remove(&(time, id)); }
        self.rows.remove(&id);
        Ok(())
    }

    pub fn drop_table(&mut self, table: Iid) -> Result<()> {
        loop {
            let first = self.rows.range((table, Iid::MIN)..=(table, Iid::MAX)).next().map(|(&id, _)| id);
            let Some(id) = first else { break; };
            self.erase(id)?;
        }
        Ok(())
    }

    pub(crate) fn retain(&mut self, keep: impl Fn(RowId) -> bool) -> Result<()> {
        let removed = self.rows.keys().copied().filter(|&id| !keep(id)).collect::<Vec<_>>();
        for id in removed { self.erase(id)?; }
        Ok(())
    }

    pub(crate) fn readmit(&mut self, giver: &Self, at: Timestamp) -> Result<()> {
        if self.aggregate.register() != giver.aggregate.register() {
            return Err(register_mismatch());
        }
        for (&id, row) in &giver.rows {
            let before = self.rows.get(&id).cloned();
            let mut row = row.clone();
            if row.timeline.next_change().is_some_and(|change| change <= at) {
                row.timeline.advance(at)?;
            }
            self.replace(id, before.as_ref(), row)?;
        }
        Ok(())
    }

    fn replace(&mut self, id: RowId, before: Option<&Row>, after: Row) -> Result<()> {
        let current = after.timeline.current();
        self.aggregate.replace_in(after.bucket, before.and_then(|row| row.timeline.current()), current)?;
        if let Some(time) = before.and_then(|row| row.timeline.next_change()) { self.due.remove(&(time, id)); }
        if let Some(time) = after.timeline.next_change() {
            self.due.insert((time, id));
        } else if current.is_none() {
            self.rows.remove(&id);
            return Ok(());
        }
        self.rows.insert(id, after);
        Ok(())
    }
}
