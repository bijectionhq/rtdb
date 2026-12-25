//! Control-owned absolute reservation limits, keyed by cell and database identity.

use std::num::NonZeroU64;

use rtdb_typed::reservation::ChargingLimits;
use serde::{Deserialize, Serialize};

use super::bounds_step::{Charges, within_birth};
use super::{Anomaly, Cell, ControlFamily, ControlRecords, Db, Register, RegisterKey, Result};
use rtdb_store::register::NumberedEdit;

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
        if limits.is_some_and(|limits| !within_birth(charges(limits), charges(ceiling))) {
            return Err(Anomaly::from_code(crate::errors::CONFIGURATION, "Reservation limits exceed the birth provision"));
        }
        let key = key(cell, db)?;
        let edit = self.reservation_limits().edit_numbered(
            &key, expected, |record| record.revision.get(), |record| record.limits == limits,
            |_, revision| ReservationLimitRecord { revision, limits },
        ).await?;
        Ok(match edit {
            NumberedEdit::Recorded(record) => ReservationLimitEdit::Recorded(record),
            NumberedEdit::Moved(current) => ReservationLimitEdit::Conflict(current),
        })
    }
}

fn charges(limits: ChargingLimits) -> Charges {
    Charges {
        attempt_micros: limits.attempt_lease_micros.get(), stock_count: limits.stock.count.get(),
        stock_micros: limits.stock.lease_micros.get(),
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
