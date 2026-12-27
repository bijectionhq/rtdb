//! Ordered due reports and their execution state records.

use rtdb_history::attachment::due::{DueKey, DueSet, ReportApplied, ReportPosition};

use super::*;

#[path = "due_reports_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod due_reports_step;
use due_reports_step as step;

/// Authoritative per-database due report record (`ControlFamily::DueReport`, T11a-I).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DueReportRecord {
    pub position: ReportPosition,
    pub set: DueSet,
}

/// Per-item execution state owned by the node's `DueRunner` (T34).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum DueItemState {
    Pending {
        due_at_micros: i64,
    },
    Backing {
        attempts: u32,
        next_at_micros: i64,
        last_error: String,
    },
    Escalated {
        since_micros: i64,
        last_error: String,
        attempts: u32,
    },
    Done,
    Superseded,
}

/// Outcome of [`ControlRecords::apply_due_report`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ApplyReportOutcome {
    Applied {
        record: DueReportRecord,
        superseded: Vec<DueKey>,
    },
    Ignored,
    Contended,
}

/// The record that a report puts in the place of the stored one, and the keys that it supersedes.
fn replacement(applied: ReportApplied) -> Option<(DueReportRecord, Vec<DueKey>)> {
    match applied {
        ReportApplied::Ignored => None,
        ReportApplied::Updated { position, set, superseded } => Some((DueReportRecord { position, set }, superseded)),
    }
}

fn landed(outcome: UpdateOutcome<DueReportRecord>) -> step::Landed<DueReportRecord> {
    match outcome {
        UpdateOutcome::Applied(tagged) => step::Landed::Written(tagged.value),
        UpdateOutcome::Unchanged(_) => step::Landed::Kept,
        UpdateOutcome::Contended => step::Landed::Contended,
    }
}

impl ControlRecords {
    pub fn due_reports(&self) -> RemovableRegister<DueReportRecord> { self.store.removable(removable_family!(ControlFamily::DueReport.declaration())) }
    pub fn due_items(&self) -> RemovableRegister<DueItemState> { self.store.removable(removable_family!(ControlFamily::DueItemState.declaration())) }

    pub fn due_report_key(&self, pool: &Pool, db: Db) -> Result<RegisterKey> {
        let id = db.to_string();
        ControlFamily::DueReport.key(pool.as_str(), &[&id])
    }

    /// Bounded CAS application of a per-database due report record (T11a-P, T11a-I).
    /// Returns the winning applied transition (or `Ignored`), or `Contended` if the CAS budget
    /// exhausted.
    ///
    /// The disposal of `db` records its end and then deletes the row. So every report asks for that end before its
    /// write, and again after it, and takes the row back if there is one.
    ///
    /// A creation that was sent before the end can still land after the deletion. Where its caller is gone, or does not
    /// repeat, the row stays. Only the disposal and later reports use it.
    pub async fn apply_due_report(
        &self,
        cell: &Cell,
        pool: &Pool,
        db: Db,
        position: ReportPosition,
        set: DueSet,
    ) -> Result<ApplyReportOutcome> {
        if self.withdrawn(cell, pool, db).await? { return Ok(ApplyReportOutcome::Ignored); }
        let key = self.due_report_key(pool, db)?;
        let (outcome, superseded) = self.exchange_report(&key, position, set).await;
        // Asked whatever the answer says: the end may be recorded since, and a write without an answer may have landed.
        let ended = self.withdrawn(cell, pool, db).await?;
        Ok(match step::told(ended, landed(outcome?), superseded) {
            step::Told::Applied(record, superseded) => ApplyReportOutcome::Applied { record, superseded },
            step::Told::Ignored => ApplyReportOutcome::Ignored,
            step::Told::Contended => ApplyReportOutcome::Contended,
        })
    }

    /// Whether `db` has ended. Then its row is gone too.
    async fn withdrawn(&self, cell: &Cell, pool: &Pool, db: Db) -> Result<bool> {
        let ended = self.ended(cell, db).await?.is_some();
        if ended { self.forget_due_report(pool, db).await?; }
        Ok(ended)
    }

    /// Writes the report over the stored one, and answers the keys that the last write superseded.
    async fn exchange_report(
        &self, key: &RegisterKey, position: ReportPosition, set: DueSet,
    ) -> (Result<UpdateOutcome<DueReportRecord>>, Vec<DueKey>) {
        let mut superseded = Vec::new();
        let outcome = self.due_reports()
            .exchange(key, Attempts::UpTo(DEFAULT_CAS_BUDGET), |current| {
                let stored = current.map(|rec| (rec.position, &rec.set));
                let applied = replacement(DueSet::apply_report(stored, position, set.clone()));
                let (record, keys) = step::attempted(applied, std::mem::take(&mut superseded));
                superseded = keys;
                record.map_or(Ruling::Keep, Ruling::Write)
            })
            .await
            .and_then(|ended| ended.into_update(key));
        (outcome, superseded)
    }

    /// The end of `db` is recorded first, so that a later report creates no row.
    pub async fn forget_due_report(&self, pool: &Pool, db: Db) -> Result<()> {
        self.due_reports().delete(&self.due_report_key(pool, db)?).await
    }
}
