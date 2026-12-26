//! One passive maintenance turn. The scheduler supplies time and entropy.
//! The publisher receives one complete, scoped submission.
use std::time::Duration;

use rtdb_typed::submit::{Head, Refusal, SWEEP_PRINCIPAL, Submit, maintenance_key};
use rtdb_value::{
    coord::{DatabaseId, LogId},
    error::{Anomaly, IncorrectKind, Kind, Result},
    labels::DecisionVisibility,
    lapse::WitnessedLower,
    timestamp::Timestamp,
};

use super::LocalSubmission;
use crate::memory::{LocalClock, MemoryDatabase};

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
        let basis = self.cut().basis;
        let entries = self.expired_keys(basis.position(), through, None)?;
        if entries.is_empty() { return Ok(None); }
        let lower = self.storage_witness().map_or(through, |prior| prior.max(through));
        let witness = WitnessedLower::from_persisted_widened(lower);
        let stamp = LocalClock::External(witness).next_stamp(self.order_time().map(|at| Timestamp(at.as_micros())))
            .ok_or_else(|| Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "Expiry stamp exhausted"))?;
        let key = maintenance_key(lower, Duration::MAX, draw())?;
        let request = Submit::sweep(LogId::of(DatabaseId(basis.database_id())).bytes(), key, entries);
        Ok(Some(ExpiryPage { request, stamp, witness }))
    }
}

impl ExpiryPage {
    pub fn publish<T>(self, order: impl FnOnce(LocalSubmission<'_>) -> T) -> Result<T> {
        let prepared = self.request.prepare_local(false, false).ok_or_else(|| Anomaly::from_code(
            Kind::Incorrect(IncorrectKind::Invalid).code(), "Expiry page exceeds submission envelope",
        ))?;
        Ok(order(LocalSubmission {
            prepared: &prepared, principal: SWEEP_PRINCIPAL, visibility: &DecisionVisibility::unrestricted(),
            stamp: self.stamp, witness: Some(self.witness), cover: None, lease: None, epochs: None,
        }))
    }
}
