//! The two one-time permissions on the way to a disposal: to record an unread range, and to close a masking mark.
//!
//! Each is made here by the decision it stands for, names its database, and is neither `Clone` nor `Copy`.

#[path = "admission_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admission_step;

use uuid::Uuid;

use admission_step::Pending;
use crate::kernel_step::{Disposal, OwedFacts};

/// Authority to record that one dropped database is destroyed with an uncovered range. Only [`crate::disposal_verdict`]
/// gives one out.
///
/// ```compile_fail,E0451
/// let admission = rtdb_reclaim::UnreadAdmission { database: uuid::Uuid::nil() };
/// ```
///
/// ```compile_fail,E0382
/// fn twice(admission: rtdb_reclaim::UnreadAdmission) -> (rtdb_reclaim::UnreadAdmission, rtdb_reclaim::UnreadAdmission) {
///     (admission, admission)
/// }
/// ```
#[must_use]
#[derive(Debug, Eq, PartialEq)]
pub struct UnreadAdmission { database: Uuid }

impl UnreadAdmission {
    /// The one constructor. It admits exactly the step that asks for the record, and otherwise answers that step.
    pub(crate) fn decide<H, S>(database: Uuid, step: Disposal<H, S>) -> Result<Self, Disposal<H, S>> {
        admission_step::admit_unread(database, step).map(|database| Self { database })
    }

    pub fn database(&self) -> Uuid { self.database }
}

/// Authority to close the masking mark of one ended database, after which no erase of it can be published. Only
/// [`owed_verdict`] makes one.
///
/// ```compile_fail,E0451
/// let admission = rtdb_reclaim::MarkCloseAdmission { database: uuid::Uuid::nil() };
/// ```
///
/// ```compile_fail,E0382
/// fn twice(admission: rtdb_reclaim::MarkCloseAdmission) -> (rtdb_reclaim::MarkCloseAdmission, rtdb_reclaim::MarkCloseAdmission) {
///     (admission, admission)
/// }
/// ```
#[must_use]
#[derive(Debug, Eq, PartialEq)]
pub struct MarkCloseAdmission { database: Uuid }

impl MarkCloseAdmission {
    pub fn database(&self) -> Uuid { self.database }
}

#[derive(Debug, Eq, PartialEq)]
pub enum OwedVerdict {
    Close(MarkCloseAdmission),
    /// The erase can never be published. The living relatives are flagged before the mark closes.
    Record,
    Wait,
}

/// Judges what the log of `database` still owes its relatives, before its masking mark closes.
pub fn owed_verdict(database: Uuid, facts: &OwedFacts) -> OwedVerdict {
    match admission_step::judge(database, facts) {
        Ok(database) => OwedVerdict::Close(MarkCloseAdmission { database }),
        Err(Pending::Record) => OwedVerdict::Record,
        Err(Pending::Wait) => OwedVerdict::Wait,
    }
}
