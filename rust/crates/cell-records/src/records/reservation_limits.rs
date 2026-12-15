//! Control-owned absolute reservation limits, keyed by cell and database identity.

use std::num::NonZeroU64;

use rtdb_typed::reservation::ChargingLimits;
use serde::{Deserialize, Serialize};

use super::{Anomaly, Cell, ControlFamily, ControlRecords, DEFAULT_CAS_BUDGET, Db, Register, RegisterKey, Result, UpdateOutcome};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReservationLimitRecord {
    pub revision: NonZeroU64,
    pub limits: Option<ChargingLimits>,
}

#[derive(Debug, Eq, PartialEq)]
pub enum ReservationLimitEdit {
    Recorded(ReservationLimitRecord),
    Conflict(Option<ReservationLimitRecord>),
}

impl ControlRecords {
    fn reservation_limits(&self) -> Register<ReservationLimitRecord> {
        self.store.family(ControlFamily::ReservationLimits.declaration())
    }

    pub async fn set_reservation_limits(
        &self, cell: &Cell, db: Db, expected: u64, limits: Option<ChargingLimits>,
    ) -> Result<ReservationLimitEdit> {
        let ceiling = self.named(cell, db).await?.and_then(|birth| birth.value.ordering.dedicated())
            .ok_or_else(|| Anomaly::from_code(crate::errors::CONFIGURATION, "Reservation limits require dedicated ordering"))?;
        if self.read_route(cell, db).await?.is_none() {
            return Err(Anomaly::from_code(crate::errors::CONFIGURATION, "Reservation limits require a routed database"));
        }
        if limits.is_some_and(|limits| limits.attempt_lease_micros > ceiling.attempt_lease_micros
            || limits.stock.count > ceiling.stock.count || limits.stock.lease_micros > ceiling.stock.lease_micros)
        {
            return Err(Anomaly::from_code(crate::errors::CONFIGURATION, "Reservation limits exceed the birth provision"));
        }
        let key = key(cell, db)?;
        let successor = expected.checked_add(1).and_then(NonZeroU64::new);
        let is_repeat = |record: ReservationLimitRecord| {
            record.limits == limits && (record.revision.get() == expected || Some(record.revision) == successor)
        };
        let outcome = self.reservation_limits().cas_update(&key, DEFAULT_CAS_BUDGET, |current| {
            let revision = current.map_or(0, |record| record.revision.get());
            if revision != expected || current.copied().is_some_and(is_repeat) {
                return Ok(None);
            }
            Ok(successor.map(|revision| ReservationLimitRecord { revision, limits }))
        }).await?;
        match outcome {
            UpdateOutcome::Applied(record) => Ok(ReservationLimitEdit::Recorded(record.value)),
            UpdateOutcome::Unchanged(Some(record)) if is_repeat(record.value) => Ok(ReservationLimitEdit::Recorded(record.value)),
            UpdateOutcome::Unchanged(current) => Ok(ReservationLimitEdit::Conflict(current.map(|record| record.value))),
            UpdateOutcome::Contended => Err(Anomaly::from_code(rtdb_store::errors::CONTENDED, "Reservation limit edit contended")),
        }
    }
}

fn key(cell: &Cell, db: Db) -> Result<RegisterKey> {
    ControlFamily::ReservationLimits.key(cell.as_str(), &[&db.to_string()])
}

#[async_trait::async_trait]
impl rtdb_writer::ReservationLimitsReader for ControlRecords {
    async fn read(&self, cell: &Cell, db: Db) -> Result<Option<rtdb_typed::reservation::ChargingLimits>> {
        let named = self.named(cell, db).await?.ok_or_else(|| {
            Anomaly::from_code(crate::errors::CONFIGURATION, "The database has no authoritative ordering provision")
        })?;
        let Some(provision) = named.value.ordering.dedicated() else { return Ok(None); };
        match self.reservation_limits().read(&key(cell, db)?).await? {
            None => Ok(Some(provision)),
            Some(record) => Ok(record.value.limits),
        }
    }
}
