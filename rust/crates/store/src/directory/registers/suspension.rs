//! `suspension/<cell>/<db>`: the hard suspension of one database's serving scope, and its resume.
//!
//! A CAS register every node of the database's pool reads before it seals the database `Hot`, written by the node that
//! suspends or resumes it:
//! - `Suspending` is written before the suspend parks the database, so a writer opened from then on admits no commit;
//! - `Suspending → Suspended` once the park fixed the fence cut and its exact seal;
//! - `Suspended → Suspended` as each park of a writer opened under the suspension reads its records and finds nothing
//!   committed but erases, moving `verified_through` to the parked head;
//! - `Suspended → Resuming` once the resume parked the database at a head every record below which was so read,
//!   retiring every writer epoch the database ran under;
//! - `Resuming → Resumed` once a writer epoch above the retired ones holds the database;
//! - `Resumed → Suspending` for the next suspension, which keeps the retired epochs.

use logkeeper_contract::DbRef;
use serde::{Deserialize, Serialize};

use super::{Db, Tagged, cas_at, component, read_at};
use super::terminal::TerminalCut;
use crate::directory::Cell;
use crate::directory::RegisterObjects;
use crate::{PutOutcome, Tag};

use rtdb_value::error::{Anomaly, AnomalyCategory, Result, WRITER_EPOCH_STALE};

const SUSPENSION_FORMAT: u32 = 2;

/// One database served under one writer epoch: the head version the writer's seal installed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScopeRef {
    pub database_id: Db,
    pub writer_epoch: u64,
}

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
    /// The exact seal of the batch holding the fence, with its segment genesis (`rtdb_log::writer_seal::WriterSeal::bytes`); `None` at
    /// position zero.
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

/// The value of `suspension/<cell>/<db>`. Each variant carries `retired_through`: every writer epoch at or below it was
/// retired by a resume, and a call naming one is `Gone`.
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

/// What a writer opened under the register as it stands admits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriterAdmission {
    /// Writes and calls naming the current, unretired writer epoch.
    Serving { retired_through: u64 },
    /// No commit but an erase, and no call naming a writer epoch. `fence` is absent while the suspension is decided.
    Suspended { scope: ScopeRef, fence: Option<TerminalCut>, retired_through: u64 },
}

impl WriterAdmission {
    pub fn require_scope(self, db: &DbRef, current_epoch: u64, writer_epoch: u64) -> Result<()> {
        self.require_epoch(db, current_epoch, writer_epoch)?;
        self.require_unsuspended(db)
    }

    pub fn require_drop_scope(self, db: &DbRef, current_epoch: u64, writer_epoch: u64) -> Result<()> {
        let drop_epoch = match self {
            Self::Suspended { scope, .. } => scope.writer_epoch,
            Self::Serving { .. } => current_epoch,
        };
        self.require_epoch(db, drop_epoch, writer_epoch)
    }

    fn require_epoch(self, db: &DbRef, current_epoch: u64, writer_epoch: u64) -> Result<()> {
        let error = if self.retired_through() != 0 && writer_epoch <= self.retired_through() {
            Anomaly::gone(format!("A resume retired the writer epoch {writer_epoch}"))
        } else if writer_epoch != current_epoch || current_epoch == 0 {
            Anomaly::new(AnomalyCategory::Conflict, WRITER_EPOCH_STALE,
                format!("Writer epoch {writer_epoch} is outside the current serving scope"))
        } else {
            return Ok(());
        };
        Err(error
            .with_context("database", rtdb_log::log_address::database(db).simple().to_string().into())
            .with_context("writer-epoch", current_epoch.into())
            .with_context("pool", db.pool.as_str().into())
            .with_context("cell", db.cell.as_str().into()))
    }

    /// Refuses writer actions and commits that require an unsuspended database.
    pub fn require_unsuspended(self, db: &DbRef) -> Result<()> {
        match self {
            Self::Suspended { scope, fence, .. } => Err(Anomaly::suspended(
                *scope.database_id.0.as_bytes(), scope.writer_epoch, fence.map(|fence| (fence.position, fence.time_micros)),
            ).with_context("pool", db.pool.as_str().into()).with_context("cell", db.cell.as_str().into())),
            Self::Serving { .. } => Ok(()),
        }
    }

    pub fn retired_through(&self) -> u64 {
        match self {
            Self::Serving { retired_through } | Self::Suspended { retired_through, .. } => *retired_through,
        }
    }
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
            Self::Suspending { retired_through, .. } | Self::Suspended { retired_through, .. } | Self::Resuming { retired_through, .. }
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

    /// `Suspended → Suspended` with every record through `through` read and found to commit nothing but erases, by a
    /// reading from `from`, at or below the head the last one verified, so the two leave no gap: a writer that holds a
    /// parked segment as its tail reads it from that segment's start. `None` from any other state, a reading from above
    /// the verified head, or past a record found not to be erasure.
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

    /// `Suspended → Suspended` recording the record at `position`, past the fence, which a reading found not to be
    /// erasure: the earliest such stands, and `verified_through` never moves past it.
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

    /// `Suspended → Resuming`, at a parked head `resume.resumed` every record up to which was verified, retiring every
    /// epoch through `retired_through`; `None` from any other state, at another head, or retiring fewer epochs than the
    /// suspended one.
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

    /// `Resuming → Resumed` under `successor_epoch`, which lies above every retired epoch; `None` otherwise.
    pub fn resumed(&self, successor_epoch: u64) -> Option<SuspensionRecord> {
        match self {
            Self::Resuming { resume, retired_through } if successor_epoch > *retired_through => {
                Some(Self::Resumed { resume: resume.clone(), successor_epoch, retired_through: *retired_through })
            }
            _ => None,
        }
    }
}

pub struct SuspensionRegisters<'a> {
    pub(super) store: &'a RegisterObjects,
}

impl SuspensionRegisters<'_> {
    pub fn suspension_key(cell: &Cell, db: Db) -> Result<String> {
        component("cell", cell.as_str())?;
        Ok(format!("suspension/{cell}/{db}"))
    }

    pub async fn suspension(&self, cell: &Cell, db: Db) -> Result<Option<Tagged<SuspensionRecord>>> {
        read_at(self.store, &Self::suspension_key(cell, db)?, SUSPENSION_FORMAT).await
    }

    /// What a writer of `db` opened now admits.
    pub async fn admission(&self, cell: &Cell, db: Db) -> Result<WriterAdmission> {
        Ok(SuspensionRecord::admission(self.suspension(cell, db).await?.as_ref().map(|record| &record.value)))
    }

    pub fn encode_feed_change(record: &SuspensionRecord) -> Result<Vec<u8>> {
        super::encode_at(SUSPENSION_FORMAT, record)
    }

    pub fn decode_feed_change(bytes: &[u8]) -> Result<SuspensionRecord> {
        super::decode_at(SUSPENSION_FORMAT, bytes)
    }

    /// The CAS on `suspension/<cell>/<db>` (absent `observed`: create-only).
    pub async fn put_suspension(&self, cell: &Cell, db: Db, observed: Option<&Tag>, record: &SuspensionRecord) -> Result<PutOutcome> {
        cas_at(self.store, &Self::suspension_key(cell, db)?, observed, record, SUSPENSION_FORMAT).await
    }

    pub async fn forget(&self, cell: &Cell, db: Db) -> Result<()> {
        self.store.delete(&Self::suspension_key(cell, db)?).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn suspension_register_refuses_the_format_without_a_fence_head_version() {
        let prior = br#"{"format":1,"value":{"Suspending":{"scope":{"database_id":"00000000-0000-0000-0000-000000000001","writer_epoch":4},"retry_key":[],"retired_through":0}}}"#;
        assert_eq!(SuspensionRegisters::decode_feed_change(prior).unwrap_err().code, "rtdb.directory/format-unsupported");
    }

    #[test]
    fn a_suspension_scope_from_the_previous_format_is_refused() {
        let old_scope = r#"{"db":"00000000-0000-0000-0000-000000000001","writer_epoch":4}"#;
        assert!(serde_json::from_str::<ScopeRef>(old_scope).is_err());
    }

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

    #[test]
    fn a_suspension_admits_no_commit_from_its_first_write_until_the_resume_clears_it() {
        assert_eq!(SuspensionRecord::admission(None), WriterAdmission::Serving { retired_through: 0 });
        let suspending = SuspensionRecord::Suspending { scope: scope(4), retry_key: vec![9; 16], retired_through: 0 };
        assert_eq!(SuspensionRecord::admission(Some(&suspending)),
            WriterAdmission::Suspended { scope: scope(4), fence: None, retired_through: 0 }, "a writer opened mid-suspend admits no commit");
        let suspended = suspending.suspended(suspension(4, 9, 7)).unwrap();
        assert!(matches!(SuspensionRecord::admission(Some(&suspended)), WriterAdmission::Suspended { fence: Some(_), .. }));
        let verified = suspended.verified(7, 9).unwrap();
        assert_eq!(suspended.verified(8, 9), None, "a park that opened above the verified head leaves a gap");
        assert!(matches!(suspended.verified(5, 9), Some(SuspensionRecord::Suspended { verified_through: 9, .. })),
            "a reading of a parked segment from its start overlaps the verified head and leaves no gap");
        assert_eq!(suspended.verified(5, 6), None, "a reading that ends below the verified head moves nothing");
        assert_eq!(verified.resuming(resume(suspension(4, 9, 7), 7), 6), None, "the resume parks at the verified head");
        let resuming = verified.resuming(resume(suspension(4, 9, 7), 9), 6).unwrap();
        assert_eq!(SuspensionRecord::admission(Some(&resuming)), WriterAdmission::Serving { retired_through: 6 });
        assert_eq!(resuming.resumed(6), None, "the successor epoch is above every retired one");
        let resumed = resuming.resumed(7).unwrap();
        assert_eq!(SuspensionRecord::admission(Some(&resumed)), WriterAdmission::Serving { retired_through: 6 });
        assert_eq!(verified.resuming(resume(suspension(4, 9, 7), 9), 3), None, "the suspended epoch itself is retired");
    }

    #[test]
    fn a_record_past_the_fence_found_not_to_be_erasure_holds_the_verified_head_and_refuses_every_resume() {
        let suspending = SuspensionRecord::Suspending { scope: scope(4), retry_key: vec![9; 16], retired_through: 0 };
        let suspended = suspending.suspended(suspension(4, 9, 7)).unwrap().verified(7, 12).unwrap();
        assert_eq!(suspended.non_erase(7), None, "the fence itself precedes the suspension");
        let found = suspended.non_erase(15).unwrap();
        let found = found.non_erase(20).unwrap();
        assert!(matches!(found, SuspensionRecord::Suspended { verified_through: 12, non_erase_at: Some(15), .. }), "the earliest stands");
        assert_eq!(found.verified(12, 30), None, "no reading moves the verified head past it");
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
        assert_eq!(SuspensionRecord::suspend_step(Some(&resumed), scope(4), &[9; 16]), SuspendStep::Retired, "the old epoch is retired");
        assert_eq!(SuspensionRecord::suspend_step(Some(&resumed), scope(7), &[2; 16]), SuspendStep::Decide { retired_through: 6 });
        assert_eq!(SuspensionRecord::resume_step(Some(&resumed), scope(7), &[2; 16], cut(7)), ResumeStep::Nothing);
    }

    #[test]
    fn a_suspension_record_round_trips_and_another_register_format_is_refused() {
        let suspended = SuspensionRecord::Suspended { suspension: suspension(4, 9, 7), verified_through: 7, non_erase_at: Some(9), retired_through: 2 };
        for record in [
            SuspensionRecord::Suspending { scope: scope(4), retry_key: vec![9; 16], retired_through: 2 },
            suspended.clone(),
            SuspensionRecord::Resuming { resume: resume(suspension(4, 9, 7), 7), retired_through: 6 },
            SuspensionRecord::Resumed { resume: resume(suspension(4, 9, 7), 7), successor_epoch: 7, retired_through: 6 },
        ] {
            assert_eq!(super::super::decode::<SuspensionRecord>(&super::super::encode(&record).unwrap()).unwrap(), record);
        }
        let mut envelope: serde_json::Value = serde_json::from_slice(&super::super::encode(&suspended).unwrap()).unwrap();
        envelope["format"] = (super::super::FORMAT + 1).into();
        let refused = super::super::decode::<SuspensionRecord>(&serde_json::to_vec(&envelope).unwrap()).unwrap_err();
        assert_eq!(refused.code, "rtdb.directory/format-unsupported");
    }
}
