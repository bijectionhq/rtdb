//! Cell-scoped suspension record (`ControlFamily::Suspension`) and its CAS state machine.

use rtdb_store::{register::{Cell, Db}, directory::registers::terminal::TerminalCut};
use rtdb_store::register::{Register, RegisterKey, Tagged};
use rtdb_store::{PutOutcome, Tag};
use rtdb_value::error::Result;
use serde::{Deserialize, Serialize};

pub use rtdb_writer::{ScopeRef, WriterAdmission};

use super::{ControlFamily, ControlRecords};

/// The identity of a held suspension, shared by logical census `HeadChanged` and CAS `HeadMoved`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeldSuspension {
    pub scope: ScopeRef,
    pub retry_key: Vec<u8>,
}

/// A decided suspension: what every answer to it carries.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Suspension {
    pub scope: ScopeRef,
    pub retry_key: Vec<u8>,
    /// The head the suspension's park fixed.
    pub fence: TerminalCut,
    pub fence_head_version: u64,
    /// The digest of the frame at the fence, `None` at position zero.
    pub frame_digest: Option<[u8; 32]>,
    /// The exact seal of the batch holding the fence, with its segment genesis
    /// (`rtdb_log::writer_seal::WriterSeal::bytes`); `None` at position zero.
    pub sealed: Option<Vec<u8>>,
}

/// A resume as decided, before and after its successor epoch holds the database.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Resume {
    pub suspension: Suspension,
    pub retry_key: Vec<u8>,
    /// The head the resume's park fixed: the fence, or the head the erases admitted meanwhile moved it to.
    pub resumed: TerminalCut,
    /// The exact seal of the batch holding `resumed`, as `Suspension::sealed`.
    pub sealed: Option<Vec<u8>>,
}

/// The value of `ControlFamily::Suspension`. Each variant carries `retired_through`: every writer
/// epoch at or below it was retired by a resume, and a call naming one is `Gone`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SuspensionRecord {
    Suspending { scope: ScopeRef, retry_key: Vec<u8>, retired_through: u64 },
    /// `non_erase_at` is the first record past the fence a reading found not to be erasure, which no resume clears.
    Suspended {
        suspension: Suspension,
        verified_through: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        non_erase_at: Option<u64>,
        retired_through: u64,
    },
    Resuming { resume: Resume, retired_through: u64 },
    Resumed { resume: Resume, successor_epoch: u64, retired_through: u64 },
}

/// What a suspend may do against the register as it stands.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SuspendStep {
    /// Write `Suspending` over what was observed, keeping `retired_through`, then park.
    Decide { retired_through: u64 },
    /// This suspend is being decided: park and decide it.
    Carry,
    /// This suspend is decided: answer its receipt.
    Answer(Suspension),
    /// Another suspension stands or is being decided.
    Suspended { scope: ScopeRef, fence: Option<TerminalCut> },
    /// A resume is being decided: retry.
    Busy,
    /// A resume retired the scope's epoch.
    Retired,
}

/// What a resume may do against the register as it stands.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ResumeStep {
    /// Park the database, check every record since `verified_through` was read, and clear the suspension.
    Clear { suspension: Suspension, verified_through: u64 },
    /// A reading found the record at `position` past the fence not to be erasure: the suspension stands.
    NonErase { position: u64 },
    /// This resume cleared the suspension: install the successor epoch and record it.
    Install(Resume),
    /// This resume is decided: answer it.
    Answer { resume: Resume, successor_epoch: u64 },
    /// Nothing suspends the scope.
    Nothing,
    /// Another scope is suspended.
    Suspended { scope: ScopeRef, fence: Option<TerminalCut> },
    /// A suspend is being decided: retry.
    Busy,
    /// A resume under another retry key retired the scope's epoch.
    Retired,
    /// This retry key decided a resume for a different expected head.
    KeyConflict,
}

impl SuspensionRecord {
    pub fn retired_through(&self) -> u64 {
        match self {
            Self::Suspending { retired_through, .. }
            | Self::Suspended { retired_through, .. }
            | Self::Resuming { retired_through, .. }
            | Self::Resumed { retired_through, .. } => *retired_through,
        }
    }

    /// What a writer opened now admits: nothing but erases from `Suspending` until `Resuming`.
    pub fn admission(current: Option<&SuspensionRecord>) -> WriterAdmission {
        let retired_through = current.map_or(0, SuspensionRecord::retired_through);
        match current {
            Some(Self::Suspending { scope, .. }) => WriterAdmission::Suspended { scope: *scope, fence: None, retired_through },
            Some(Self::Suspended { suspension, .. }) => {
                WriterAdmission::Suspended { scope: suspension.scope, fence: Some(suspension.fence), retired_through }
            }
            None | Some(Self::Resuming { .. } | Self::Resumed { .. }) => WriterAdmission::Serving { retired_through },
        }
    }

    pub fn suspend_step(current: Option<&SuspensionRecord>, scope: ScopeRef, retry_key: &[u8]) -> SuspendStep {
        let retired_through = current.map_or(0, SuspensionRecord::retired_through);
        match current {
            Some(Self::Suspended { suspension, .. }) if suspension.scope == scope && suspension.retry_key == retry_key => {
                SuspendStep::Answer(suspension.clone())
            }
            _ if scope.writer_epoch <= retired_through => SuspendStep::Retired,
            None | Some(Self::Resumed { .. }) => SuspendStep::Decide { retired_through },
            Some(Self::Suspending { scope: suspending, retry_key: key, .. }) if *suspending == scope && key == retry_key => SuspendStep::Carry,
            Some(Self::Suspending { scope: suspending, .. }) => SuspendStep::Suspended { scope: *suspending, fence: None },
            Some(Self::Suspended { suspension, .. }) => SuspendStep::Suspended { scope: suspension.scope, fence: Some(suspension.fence) },
            Some(Self::Resuming { .. }) => SuspendStep::Busy,
        }
    }

    /// The suspension identity covering a recorded head at `(version, cut_position)`, matching census `HeadChanged`.
    pub fn held_identity(&self, db: Db, version: u64, cut_position: u64) -> Option<HeldSuspension> {
        match self {
            Self::Suspended { suspension, verified_through, non_erase_at: None, .. }
                if suspension.scope.database_id == db
                    && version >= suspension.fence_head_version
                    && cut_position >= suspension.fence.position
                    && cut_position <= *verified_through =>
            {
                Some(HeldSuspension { scope: suspension.scope, retry_key: suspension.retry_key.clone() })
            }
            _ => None,
        }
    }

    /// The suspension identity held on an active erase-only writer running under this suspension.
    pub fn active_suspension_identity(&self, db: Db) -> Option<HeldSuspension> {
        match self {
            Self::Suspended { suspension, non_erase_at: None, .. } if suspension.scope.database_id == db => {
                Some(HeldSuspension { scope: suspension.scope, retry_key: suspension.retry_key.clone() })
            }
            _ => None,
        }
    }

    pub fn resume_step(
        current: Option<&SuspensionRecord>, scope: ScopeRef, retry_key: &[u8], expected_head: TerminalCut,
    ) -> ResumeStep {
        let retired_through = current.map_or(0, SuspensionRecord::retired_through);
        match current {
            Some(Self::Suspended { suspension, non_erase_at: Some(position), .. }) if suspension.scope == scope => {
                ResumeStep::NonErase { position: *position }
            }
            Some(Self::Suspended { suspension, verified_through, non_erase_at: None, .. }) if suspension.scope == scope => {
                ResumeStep::Clear { suspension: suspension.clone(), verified_through: *verified_through }
            }
            Some(Self::Suspended { suspension, .. }) => ResumeStep::Suspended { scope: suspension.scope, fence: Some(suspension.fence) },
            Some(Self::Suspending { scope: suspending, .. }) if *suspending == scope => ResumeStep::Busy,
            Some(Self::Suspending { scope: suspending, .. }) => ResumeStep::Suspended { scope: *suspending, fence: None },
            Some(Self::Resuming { resume, .. }) if resume.suspension.scope == scope && resume.retry_key == retry_key => {
                if resume.resumed == expected_head { ResumeStep::Install(resume.clone()) } else { ResumeStep::KeyConflict }
            }
            Some(Self::Resumed { resume, successor_epoch, .. }) if resume.suspension.scope == scope && resume.retry_key == retry_key => {
                if resume.resumed == expected_head {
                    ResumeStep::Answer { resume: resume.clone(), successor_epoch: *successor_epoch }
                } else {
                    ResumeStep::KeyConflict
                }
            }
            _ if scope.writer_epoch <= retired_through => ResumeStep::Retired,
            Some(Self::Resuming { .. }) => ResumeStep::Busy,
            None | Some(Self::Resumed { .. }) => ResumeStep::Nothing,
        }
    }

    /// `Suspending → Suspended` with the suspension its park decided; `None` from any other state or another scope.
    pub fn suspended(&self, suspension: Suspension) -> Option<SuspensionRecord> {
        match self {
            Self::Suspending { scope, retry_key, retired_through } if *scope == suspension.scope && *retry_key == suspension.retry_key => {
                let verified_through = suspension.fence.position;
                Some(Self::Suspended { suspension, verified_through, non_erase_at: None, retired_through: *retired_through })
            }
            _ => None,
        }
    }

    /// `Suspended → Suspended` with every record through `through` read and found to commit nothing but erases.
    pub fn verified(&self, from: u64, through: u64) -> Option<SuspensionRecord> {
        match self {
            Self::Suspended { suspension, verified_through, non_erase_at: None, retired_through }
                if from <= *verified_through && through >= *verified_through =>
            {
                Some(Self::Suspended { suspension: suspension.clone(), verified_through: through, non_erase_at: None, retired_through: *retired_through })
            }
            _ => None,
        }
    }

    /// `Suspended → Suspended` recording the earliest record past the fence found not to be erasure.
    pub fn non_erase(&self, position: u64) -> Option<SuspensionRecord> {
        match self {
            Self::Suspended { suspension, verified_through, non_erase_at, retired_through } if position > suspension.fence.position => {
                Some(Self::Suspended {
                    suspension: suspension.clone(), verified_through: *verified_through,
                    non_erase_at: Some(non_erase_at.map_or(position, |at| at.min(position))), retired_through: *retired_through,
                })
            }
            _ => None,
        }
    }

    /// `Suspended → Resuming`, at a parked head `resume.resumed` every record up to which was verified,
    /// retiring every epoch through `retired_through`.
    pub fn resuming(&self, resume: Resume, retired_through: u64) -> Option<SuspensionRecord> {
        match self {
            Self::Suspended { suspension, verified_through, non_erase_at: None, retired_through: before }
                if *suspension == resume.suspension && *verified_through == resume.resumed.position
                    && retired_through >= suspension.scope.writer_epoch && retired_through >= *before =>
            {
                Some(Self::Resuming { resume, retired_through })
            }
            _ => None,
        }
    }

    /// `Resuming → Resumed` under `successor_epoch`, which lies above every retired epoch.
    pub fn resumed(&self, successor_epoch: u64) -> Option<SuspensionRecord> {
        match self {
            Self::Resuming { resume, retired_through } if successor_epoch > *retired_through => {
                Some(Self::Resumed { resume: resume.clone(), successor_epoch, retired_through: *retired_through })
            }
            _ => None,
        }
    }
}

impl ControlRecords {
    pub fn suspensions(&self) -> Register<SuspensionRecord> {
        self.store.family(ControlFamily::Suspension.declaration())
    }

    pub fn suspension_key(&self, cell: &Cell, db: Db) -> Result<RegisterKey> {
        ControlFamily::Suspension.key(cell.as_str(), &[&db.to_string()])
    }

    pub async fn suspension(&self, cell: &Cell, db: Db) -> Result<Option<Tagged<SuspensionRecord>>> {
        self.suspensions().read(&self.suspension_key(cell, db)?).await
    }

    /// What a writer of `db` opened now admits.
    pub async fn suspension_admission(&self, cell: &Cell, db: Db) -> Result<WriterAdmission> {
        Ok(SuspensionRecord::admission(self.suspension(cell, db).await?.as_ref().map(|record| &record.value)))
    }

    /// Conditional CAS on `ControlFamily::Suspension` (absent `observed`: create-only).
    pub async fn put_suspension(
        &self, cell: &Cell, db: Db, observed: Option<&Tag>, record: &SuspensionRecord,
    ) -> Result<PutOutcome> {
        let key = self.suspension_key(cell, db)?;
        match observed {
            None => self.suspensions().create(&key, record).await,
            Some(tag) => self.suspensions().cas(&key, Some(tag), record).await,
        }
    }

    pub async fn forget_suspension(&self, cell: &Cell, db: Db) -> Result<()> {
        self.store.delete(self.suspension_key(cell, db)?.as_str()).await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use rtdb_store::memory::MemoryStore;
    use super::*;

    fn scope(writer_epoch: u64) -> ScopeRef { ScopeRef { database_id: Db(uuid::Uuid::from_u128(1)), writer_epoch } }

    fn suspension(writer_epoch: u64, key: u8, fence: u64) -> Suspension {
        Suspension {
            scope: scope(writer_epoch), retry_key: vec![key; 16], fence: TerminalCut { position: fence, time_micros: Some(fence as i64) },
            fence_head_version: writer_epoch + 1, frame_digest: Some([3; 32]), sealed: Some(vec![4; 8]),
        }
    }

    fn resume(of: Suspension, at: u64) -> Resume {
        Resume { suspension: of, retry_key: vec![8; 16], resumed: TerminalCut { position: at, time_micros: Some(at as i64) }, sealed: Some(vec![5; 8]) }
    }

    #[tokio::test]
    async fn suspension_register_refuses_format_1_and_round_trips_format_2() {
        let records = ControlRecords::new(Arc::new(MemoryStore::default()));
        let cell = Cell::new("c");
        let db = Db(uuid::Uuid::from_u128(1));
        let key = records.suspension_key(&cell, db).unwrap();
        let prior = br#"{"format":1,"value":{"Suspending":{"scope":{"database_id":"00000000-0000-0000-0000-000000000001","writer_epoch":4},"retry_key":[],"retired_through":0}}}"#;
        records.store().put_if(key.as_str(), prior.as_slice(), rtdb_store::Condition::Absent).await.unwrap();
        assert_eq!(records.suspension(&cell, db).await.unwrap_err().code, "rtdb.directory/format-unsupported");

        let db2 = Db(uuid::Uuid::from_u128(2));
        let suspended = SuspensionRecord::Suspended {
            suspension: suspension(4, 9, 7), verified_through: 7, non_erase_at: Some(9), retired_through: 2,
        };
        let tag = records.put_suspension(&cell, db2, None, &suspended).await.unwrap().applied().unwrap();
        assert_eq!(records.suspension(&cell, db2).await.unwrap().unwrap().value, suspended);
        let resumed = SuspensionRecord::Resumed {
            resume: resume(suspension(4, 9, 7), 7), successor_epoch: 7, retired_through: 6,
        };
        records.put_suspension(&cell, db2, Some(&tag), &resumed).await.unwrap().applied().unwrap();
        assert_eq!(records.suspension(&cell, db2).await.unwrap().unwrap().value, resumed);
        records.forget_suspension(&cell, db2).await.unwrap();
        assert!(records.suspension(&cell, db2).await.unwrap().is_none());
    }

    #[test]
    fn a_suspension_scope_from_the_previous_format_is_refused() {
        let old_scope = r#"{"db":"00000000-0000-0000-0000-000000000001","writer_epoch":4}"#;
        assert!(serde_json::from_str::<ScopeRef>(old_scope).is_err());
    }

    #[test]
    fn a_suspension_admits_no_commit_from_its_first_write_until_the_resume_clears_it() {
        assert_eq!(SuspensionRecord::admission(None), WriterAdmission::Serving { retired_through: 0 });
        let suspending = SuspensionRecord::Suspending { scope: scope(4), retry_key: vec![9; 16], retired_through: 0 };
        assert_eq!(SuspensionRecord::admission(Some(&suspending)),
            WriterAdmission::Suspended { scope: scope(4), fence: None, retired_through: 0 });
        let suspended = suspending.suspended(suspension(4, 9, 7)).unwrap();
        assert!(matches!(SuspensionRecord::admission(Some(&suspended)), WriterAdmission::Suspended { fence: Some(_), .. }));
        let verified = suspended.verified(7, 9).unwrap();
        assert_eq!(suspended.verified(8, 9), None);
        assert!(matches!(suspended.verified(5, 9), Some(SuspensionRecord::Suspended { verified_through: 9, .. })));
        assert_eq!(suspended.verified(5, 6), None);
        assert_eq!(verified.resuming(resume(suspension(4, 9, 7), 7), 6), None);
        let resuming = verified.resuming(resume(suspension(4, 9, 7), 9), 6).unwrap();
        assert_eq!(SuspensionRecord::admission(Some(&resuming)), WriterAdmission::Serving { retired_through: 6 });
        assert_eq!(resuming.resumed(6), None);
        let resumed = resuming.resumed(7).unwrap();
        assert_eq!(SuspensionRecord::admission(Some(&resumed)), WriterAdmission::Serving { retired_through: 6 });
        assert_eq!(verified.resuming(resume(suspension(4, 9, 7), 9), 3), None);
    }

    #[test]
    fn a_record_past_the_fence_found_not_to_be_erasure_holds_the_verified_head_and_refuses_every_resume() {
        let suspending = SuspensionRecord::Suspending { scope: scope(4), retry_key: vec![9; 16], retired_through: 0 };
        let suspended = suspending.suspended(suspension(4, 9, 7)).unwrap().verified(7, 12).unwrap();
        assert_eq!(suspended.non_erase(7), None);
        let found = suspended.non_erase(15).unwrap();
        let found = found.non_erase(20).unwrap();
        assert!(matches!(found, SuspensionRecord::Suspended { verified_through: 12, non_erase_at: Some(15), .. }));
        assert_eq!(found.verified(12, 30), None);
        assert_eq!(SuspensionRecord::resume_step(Some(&found), scope(4), &[8; 16], TerminalCut { position: 12, time_micros: Some(12) }), ResumeStep::NonErase { position: 15 });
        assert_eq!(found.resuming(resume(suspension(4, 9, 7), 12), 6), None);
    }

    #[test]
    fn a_retried_suspend_or_resume_answers_its_own_decision_and_any_other_is_refused() {
        let cut = |position| TerminalCut { position, time_micros: Some(position as i64) };
        let suspending = SuspensionRecord::Suspending { scope: scope(4), retry_key: vec![9; 16], retired_through: 0 };
        assert_eq!(SuspensionRecord::suspend_step(None, scope(4), &[9; 16]), SuspendStep::Decide { retired_through: 0 });
        assert_eq!(SuspensionRecord::suspend_step(Some(&suspending), scope(4), &[9; 16]), SuspendStep::Carry);
        assert_eq!(SuspensionRecord::suspend_step(Some(&suspending), scope(4), &[1; 16]),
            SuspendStep::Suspended { scope: scope(4), fence: None });
        let suspended = suspending.suspended(suspension(4, 9, 7)).unwrap();
        assert_eq!(SuspensionRecord::suspend_step(Some(&suspended), scope(4), &[9; 16]), SuspendStep::Answer(suspension(4, 9, 7)));
        assert!(matches!(SuspensionRecord::suspend_step(Some(&suspended), scope(4), &[1; 16]), SuspendStep::Suspended { fence: Some(_), .. }));
        assert_eq!(SuspensionRecord::resume_step(Some(&suspending), scope(4), &[8; 16], cut(7)), ResumeStep::Busy);
        assert_eq!(SuspensionRecord::resume_step(None, scope(4), &[8; 16], cut(7)), ResumeStep::Nothing);
        assert!(matches!(SuspensionRecord::resume_step(Some(&suspended), scope(4), &[8; 16], cut(7)), ResumeStep::Clear { verified_through: 7, .. }));
        let resuming = suspended.resuming(resume(suspension(4, 9, 7), 7), 6).unwrap();
        assert!(matches!(SuspensionRecord::resume_step(Some(&resuming), scope(4), &[8; 16], cut(7)), ResumeStep::Install(_)));
        assert_eq!(SuspensionRecord::resume_step(Some(&resuming), scope(4), &[8; 16], cut(8)), ResumeStep::KeyConflict);
        assert_eq!(SuspensionRecord::resume_step(Some(&resuming), scope(4), &[1; 16], cut(7)), ResumeStep::Retired);
        assert_eq!(SuspensionRecord::suspend_step(Some(&resuming), scope(7), &[1; 16]), SuspendStep::Busy);
        let resumed = resuming.resumed(7).unwrap();
        assert_eq!(SuspensionRecord::resume_step(Some(&resumed), scope(4), &[8; 16], cut(7)),
            ResumeStep::Answer { resume: resume(suspension(4, 9, 7), 7), successor_epoch: 7 });
        assert_eq!(SuspensionRecord::resume_step(Some(&resumed), scope(4), &[8; 16], cut(8)), ResumeStep::KeyConflict);
        assert_eq!(SuspensionRecord::resume_step(Some(&resumed), scope(4), &[1; 16], cut(7)), ResumeStep::Retired);
        assert_eq!(SuspensionRecord::suspend_step(Some(&resumed), scope(4), &[9; 16]), SuspendStep::Retired);
        assert_eq!(SuspensionRecord::suspend_step(Some(&resumed), scope(7), &[2; 16]), SuspendStep::Decide { retired_through: 6 });
        assert_eq!(SuspensionRecord::resume_step(Some(&resumed), scope(7), &[2; 16], cut(7)), ResumeStep::Nothing);
    }
}
