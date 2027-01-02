//! One database-level intent and its confirmed frontier. Backend inventory never enters the row.
//! A failed or ambiguous operation leaves the intent outstanding for the next collection pass.
use bytes::Bytes;
use rtdb_log::{MutationError, RtdbLog, StorageRefusal};
use rtdb_storage_encoding::coord::{DatabaseId, Lsn};
use rtdb_value::error::Result;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{deadline::{Deadline, Observation}, seal_archive::AccountedHistory};
use super::{COLLECTION_FORMAT, CollectionKey, CollectionRecords, Completion, ObjectKey, Tag,
    TrimBasis, ending::HistoryRelease, log_retirement_step as step, malformed_retirement};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Ending {
    end: u64,
    confirmed_at: Option<Deadline>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogRetirement {
    format: u8,
    requested: u64,
    confirmed: u64,
    ending: Option<Ending>,
}

impl Default for LogRetirement {
    fn default() -> Self {
        Self { format: COLLECTION_FORMAT, requested: 0, confirmed: 0, ending: None }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Held { Kept, Retiring }

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetainedFrame {
    pub position: u64,
    pub held: Held,
}

impl LogRetirement {
    pub fn through(&self) -> Lsn { Lsn(self.requested) }
    pub fn is_owed(&self) -> bool {
        step::retirement_owed_step(self.confirmed, self.requested, self.ending.map(|end| end.confirmed_at.is_some()))
    }

    pub fn is_gone(&self) -> bool { self.whole().is_some() }

    pub fn first_retained(&self, now: Observation) -> RetainedFrame {
        let whole = self.whole().map(|end| (end.end, end.until));
        let (position, retiring) =
            step::first_retained(self.confirmed, self.requested, self.ending.is_some(), whole, now.lower().0);
        RetainedFrame { position, held: if retiring { Held::Retiring } else { Held::Kept } }
    }

    pub(super) fn whole(&self) -> Option<Completion> {
        let end = self.ending?;
        Some(Completion { end: end.end, until: end.confirmed_at?.as_micros() })
    }

    pub fn ended_at(&self) -> Option<Lsn> { self.ending.map(|end| Lsn(end.end)) }

    pub fn unreadable_from(&self, end: Lsn) -> Option<Deadline> {
        self.whole()?.at(end.0).map(Deadline::from_micros)
    }

    fn request(&mut self, through: u64) {
        self.requested = step::trim_intent(self.ending.is_some(), self.requested, through);
    }

    fn end_at(&mut self, end: u64) -> Result<()> {
        if end < self.requested || self.ending.is_some_and(|prior| prior.end != end) {
            return Err(malformed_retirement());
        }
        self.ending.get_or_insert(Ending { end, confirmed_at: None });
        Ok(())
    }

    fn encode(&self) -> Result<Bytes> { serde_json::to_vec(self).map(Bytes::from).map_err(|_| malformed_retirement()) }

    fn decode(bytes: &[u8]) -> Result<Self> {
        let row: Self = serde_json::from_slice(bytes).map_err(|_| malformed_retirement())?;
        if row.format != COLLECTION_FORMAT || row.confirmed > row.requested ||
            row.ending.is_some_and(|end| end.end < row.requested) {
            return Err(malformed_retirement());
        }
        Ok(row)
    }
}

impl CollectionRecords<'_> {
    /// The row of `database`. A log that was never given up in part or as a whole has the default one.
    pub async fn log_retirement(&self, database: Uuid) -> Result<LogRetirement> {
        let key = CollectionKey::LogRetirement { database }.encode()?;
        Ok(self.tagged_log_retirement(&key).await?.0)
    }

    async fn tagged_log_retirement(&self, key: &ObjectKey) -> Result<(LogRetirement, Option<Tag>)> {
        let observed = self.store.get_tagged(key).await?
            .map(|(bytes, tag)| LogRetirement::decode(&bytes).map(|row| (row, tag))).transpose()?;
        Ok(step::observation_step(observed, LogRetirement::default()))
    }

    /// Makes `edit` on the row as it is read, and again on every winner of a race.
    async fn edit_log_retirement(&self, database: Uuid, edit: impl Fn(&mut LogRetirement) -> Result<()> + Send + Sync) -> Result<LogRetirement> {
        let key = CollectionKey::LogRetirement { database }.encode()?;
        let mut backoff = self.store.cas_backoff();
        loop {
            backoff.wait().await;
            if let Some(row) = self.log_attempt(&key, &edit).await? { return Ok(row); }
        }
    }

    async fn log_attempt(&self, key: &ObjectKey, edit: &impl Fn(&mut LogRetirement) -> Result<()>) -> Result<Option<LogRetirement>> {
        if rtdb_buggify::buggify!("reclaim_ledger::delay_log_retirement") { rtdb_effects::yield_now().await; }
        let (current, tag) = self.tagged_log_retirement(key).await?;
        let mut next = current.clone();
        edit(&mut next)?;
        let outcome = if current == next {
            step::Edit::Unchanged
        } else {
            step::Edit::CompareAndSet(self.write_tagged_bytes(key, tag.as_ref(), next.encode()?).await?)
        };
        Ok(step::finish_edit(outcome, next))
    }

    /// Keep a durable intent before asking the backend to trim.
    pub async fn request_trim(&self, basis: &TrimBasis, accounted: &AccountedHistory) -> Result<LogRetirement> {
        let database = basis.cursor().database().uuid();
        let through = basis.cursor().through();
        if !accounted.covers(database, through) { return Err(malformed_retirement()); }
        self.edit_log_retirement(database, |row| { row.request(through.0); Ok(()) }).await
    }

    pub async fn retire_through(
        &self, log: &dyn RtdbLog, basis: &TrimBasis, accounted: &AccountedHistory,
    ) -> Result<LogRetirement> {
        let cursor = basis.cursor();
        let row = self.request_trim(basis, accounted).await?;
        if !step::trim_due_step(row.is_owed(), row.ending.is_some(), row.requested, cursor.through().0) { return Ok(row); }
        let installed = match log.admin().advance_trim(cursor, basis.digest()).await {
            Ok(Some(root)) => root,
            Ok(None) => {
                tracing::debug!(target: "rtdb::writer::flow", through = cursor.through().0, "Log retirement remains owed");
                return Ok(row);
            }
            Err(MutationError::Refused(StorageRefusal::StillNeeded { .. } | StorageRefusal::EndMismatch { .. })) => return Ok(row),
            Err(error) => return Err(error.anomaly()),
        };
        let through = step::trim_receipt_step(installed.cursor() == cursor, installed.digest(), basis.digest(), cursor.through().0)
            .ok_or_else(malformed_retirement)?;
        let updated = self.edit_log_retirement(cursor.database().uuid(), |row| {
            row.confirmed = row.confirmed.max(through);
            Ok(())
        }).await?;
        tracing::debug!(target: "rtdb::writer::flow", through, "Log retirement confirmed");
        Ok(updated)
    }

    /// The release is issued only from durable disposal evidence.
    pub async fn retire_ended_log(&self, log: &dyn RtdbLog, release: &HistoryRelease) -> Result<LogRetirement> {
        let (database, end) = (release.database, release.end);
        if let Some(child) = release.successor {
            self.require_independent_child(child).await?;
        }
        let row = self.edit_log_retirement(database, |row| row.end_at(end)).await?;
        if row.is_gone() { return Ok(row); }
        log.admin().retire_log(DatabaseId::from(database)).await.map_err(MutationError::anomaly)?;
        let confirmed = Deadline::from_micros(log.time_window().await?.upper().0);
        self.edit_log_retirement(database, |row| {
            let ending = row.ending.as_mut().filter(|e| e.end == end).ok_or_else(malformed_retirement)?;
            ending.confirmed_at.get_or_insert(confirmed);
            Ok(())
        }).await
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn end_log_for_test(&self, database: Uuid, end: u64, confirmed_at: Option<Deadline>) {
        self.edit_log_retirement(database, |row| {
            row.end_at(end)?;
            if let Some(time) = confirmed_at {
                row.ending.as_mut().ok_or_else(malformed_retirement)?.confirmed_at.get_or_insert(time);
            }
            Ok(())
        }).await.unwrap();
    }

    /// Whether nothing of the log of `database` is left. One that never had a log has no row, and it is not asked for one.
    pub(super) async fn log_is_gone(&self, database: Uuid) -> Result<bool> {
        let row = self.log_retirement(database).await?;
        Ok(row == LogRetirement::default() || row.is_gone())
    }
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn restart_preserves_pending_work_and_an_older_confirmation_cannot_settle_it() {
        let mut row = LogRetirement::default();
        row.request(12);
        row.request(9);
        row.confirmed = 9;
        let mut row = LogRetirement::decode(&row.encode().unwrap()).unwrap();
        assert!(row.is_owed());
        assert_eq!(row.first_retained(Observation::exact(0)), RetainedFrame { position: 10, held: Held::Retiring });
        assert!(row.end_at(11).is_err());
        row.end_at(14).unwrap();
        assert!(row.end_at(15).is_err());
        assert!(!row.is_gone());
        row.ending.as_mut().unwrap().confirmed_at = Some(Deadline::from_micros(20));
        row.end_at(14).unwrap();
        assert!(row.is_gone());
        assert_eq!(row.unreadable_from(Lsn(13)), None);
        assert_eq!(row.first_retained(Observation::exact(19)).position, 10);
        assert_eq!(row.first_retained(Observation::exact(20)).position, 15);
    }
}
