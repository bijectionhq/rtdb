//! Ordered due reports and their execution state records.

use rtdb_writer::due::{DueKey, DueSet, ReportApplied, ReportPosition};

use super::*;

/// Authoritative per-database due report record (`ControlFamily::DueReport`, T11a-I).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DueReportRecord {
    pub position: ReportPosition,
    pub set: DueSet,
}

/// Per-item execution state owned by the node's `DueRunner` (T34).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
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

impl ControlRecords {
    pub fn due_reports(&self) -> Register<DueReportRecord> { self.store.family(ControlFamily::DueReport.declaration()) }
    pub fn due_items(&self) -> Register<DueItemState> { self.store.family(ControlFamily::DueItemState.declaration()) }

    pub fn due_report_key(&self, pool: &Pool, db: Db) -> Result<RegisterKey> {
        let id = db.to_string();
        ControlFamily::DueReport.key(pool.as_str(), &[&id])
    }

    /// Bounded CAS application of a per-database due report record (T11a-P, T11a-I).
    /// Returns the winning applied transition (or `Ignored`), or `Contended` if the CAS budget
    /// exhausted.
    pub async fn apply_due_report(
        &self,
        pool: &Pool,
        db: Db,
        position: ReportPosition,
        set: DueSet,
    ) -> Result<ApplyReportOutcome> {
        let key = self.due_report_key(pool, db)?;
        let reg = self.due_reports();
        let mut last_superseded = Vec::new();
        let outcome = reg
            .update(&key, DEFAULT_CAS_BUDGET, |current| {
                let stored = current.map(|rec| (rec.position, &rec.set));
                match DueSet::apply_report(stored, position, set.clone()) {
                    ReportApplied::Ignored => Ok(UpdateAction::Noop),
                    ReportApplied::Updated { position, set, superseded } => {
                        last_superseded = superseded;
                        Ok(UpdateAction::Write(DueReportRecord { position, set }))
                    }
                }
            })
            .await?;
        match outcome {
            UpdateOutcome::Applied(tagged) => Ok(ApplyReportOutcome::Applied {
                record: tagged.value,
                superseded: last_superseded,
            }),
            UpdateOutcome::Unchanged(_) => Ok(ApplyReportOutcome::Ignored),
            UpdateOutcome::Contended => Ok(ApplyReportOutcome::Contended),
        }
    }
}
