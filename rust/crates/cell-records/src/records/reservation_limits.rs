//! Control-owned absolute reservation limits, keyed by cell and database identity.

use std::num::NonZeroU64;

use rtdb_typed::reservation::ChargingLimits;
use serde::{Deserialize, Serialize};

use super::bounds_step::{Charges, EditAdmission, LimitRead, admit_edit, effective_limits, limit_read, repeats_edit};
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
        let routed = self.read_route(cell, db).await?.is_some();
        let asked = limits.map(charges);
        match admit_edit(routed, asked, charges(ceiling)) {
            EditAdmission::Unrouted => return Err(Anomaly::from_code(
                crate::errors::CONFIGURATION, "Reservation limits require a routed database",
            )),
            EditAdmission::ExceedsBirth => return Err(Anomaly::from_code(
                crate::errors::CONFIGURATION, "Reservation limits exceed the birth provision",
            )),
            EditAdmission::Allowed => {}
        }
        let key = key(cell, db)?;
        let edit = self.reservation_limits().edit_numbered(
            &key, expected, |record| record.revision.get(), |record| repeats_edit(record.limits.map(charges), asked),
            |_, revision| ReservationLimitRecord { revision, limits },
        ).await?;
        Ok(match edit {
            NumberedEdit::Recorded(record) => ReservationLimitEdit::Recorded(record),
            NumberedEdit::Moved(current) => ReservationLimitEdit::Conflict(current),
        })
    }

    /// The limits in force for `db`: the override that Control recorded, or else the provision of its birth.
    pub async fn effective_reservation_limits(&self, cell: &Cell, db: Db) -> Result<Option<ChargingLimits>> {
        let ordering = self.named(cell, db).await?.map(|birth| birth.value.ordering.dedicated());
        let provision = match limit_read(ordering) {
            LimitRead::MissingBirth => return Err(Anomaly::from_code(
                crate::errors::CONFIGURATION, "The database has no authoritative ordering provision",
            )),
            LimitRead::Shared => return Ok(None),
            LimitRead::ReadOverride(provision) => provision,
        };
        let recorded = self.reservation_limits().read(&key(cell, db)?).await?;
        Ok(effective_limits(provision, recorded.map(|record| record.value.limits)))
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
