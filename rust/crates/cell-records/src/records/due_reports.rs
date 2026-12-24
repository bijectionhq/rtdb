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
    /// The disposal of `db` records its end and then deletes the row. So every report asks for that end after its
    /// write, and takes the row back if there is one.
    pub async fn apply_due_report(
        &self,
        cell: &Cell,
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
            .await;
        // Asked whatever the answer says. The row that an earlier call created may have landed without an answer, and a
        // disposal that forgot the row before that would leave it for good.
        if self.ended(cell, db).await?.is_some() {
            self.forget_due_report(pool, db).await?;
            return outcome.map(|_| ApplyReportOutcome::Ignored);
        }
        match outcome? {
            UpdateOutcome::Applied(tagged) => Ok(ApplyReportOutcome::Applied {
                record: tagged.value,
                superseded: last_superseded,
            }),
            UpdateOutcome::Unchanged(_) => Ok(ApplyReportOutcome::Ignored),
            UpdateOutcome::Contended => Ok(ApplyReportOutcome::Contended),
        }
    }

    /// The end of `db` is recorded first, so that a later report takes back the row it creates.
    pub async fn forget_due_report(&self, pool: &Pool, db: Db) -> Result<()> {
        self.due_reports().delete(&self.due_report_key(pool, db)?).await
    }
}
