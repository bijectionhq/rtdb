//! One passive maintenance turn. The scheduler supplies time and entropy.
//! The publisher receives one complete, scoped submission.
use std::time::Duration;

use rtdb_typed_model::submit::{maintenance_key, Head, Refusal, SWEEP_PRINCIPAL, Submit};
use {rtdb_storage_encoding::coord::{DatabaseId, LogId, TimedCut}, rtdb_value::{error::{Anomaly, IncorrectKind, Kind, Result}, timestamp::Timestamp}, rtdb_domain::{scope::DecisionScope, lapse::WitnessedLower}};

use super::LocalSubmission;
use crate::memory::family::register::Mutation;
use crate::memory::{ExpiryPlan, MemoryDatabase, expiry_plan};

#[derive(Debug)]
pub struct Swept {
    pub cut: Option<Head>,
    pub next: Option<Timestamp>,
}

#[derive(Debug)]
pub enum SweepFailure {
    Database(Anomaly),
    Refused(Refusal),
}

pub struct ExpiryPage {
    authority: Mutation,
    predecessor: TimedCut,
    request: Submit,
    stamp: Timestamp,
    witness: WitnessedLower,
}

impl MemoryDatabase {
    /// Select only observed expiries, even when the next commit must be stamped later.
    /// Empty work consumes neither a key nor a commit position.
    pub fn expiry_page(
        &self, through: Timestamp, draw: impl FnOnce() -> [u8; 24],
    ) -> Result<Option<ExpiryPage>> {
        let authority = Mutation::expiry(self)?;
        let basis = self.cut().basis;
        let entries = self.expired_keys(basis.position(), through, None)?;
        let plan = expiry_plan(
            entries.len(), through.0, self.storage_witness().map(|at| at.0), self.order_time().map(|at| at.as_micros()),
        );
        let (lower, stamp) = match plan {
            ExpiryPlan::Idle => return Ok(None),
            ExpiryPlan::Exhausted => return Err(Anomaly::from_code(
                Kind::Incorrect(IncorrectKind::Invalid).code(), "Expiry stamp exhausted",
            )),
            ExpiryPlan::Commit(lower, stamp) => (Timestamp(lower), Timestamp(stamp)),
        };
        let witness = WitnessedLower::from_persisted_widened(lower);
        let key = maintenance_key(lower, Duration::MAX, draw())?;
        let request = Submit::sweep(LogId::of(DatabaseId(basis.database_id())).bytes(), key, entries);
        Ok(Some(ExpiryPage { authority, predecessor: self.cut(), request, stamp, witness }))
    }
}

impl ExpiryPage {
    pub fn publish<T>(self, order: impl FnOnce(LocalSubmission<'_>) -> T) -> Result<T> {
        let prepared = self.request.prepare_local(false, false).ok_or_else(|| Anomaly::from_code(
            Kind::Incorrect(IncorrectKind::Invalid).code(), "Expiry page exceeds submission envelope",
        ))?;
        Ok(order(LocalSubmission {
            authority: self.authority,
            predecessor: self.predecessor, prepared: &prepared, principal: SWEEP_PRINCIPAL, visibility: &DecisionScope::unrestricted(),
            stamp: self.stamp, witness: Some(self.witness), cover: None, versions: None,
        }))
    }
}
