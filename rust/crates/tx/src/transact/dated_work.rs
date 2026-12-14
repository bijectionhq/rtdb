//! Original unit mint evidence carried in the writer's committed transaction.

use std::{collections::BTreeSet, num::NonZeroU64};

use rtdb_value::{
    coord::{DatabaseId, TimedCut},
    error::Result,
    timestamp::Timestamp,
    unit_digest::UnitDigest,
};

use super::{Outcome, Receipt, ResolvedTransact, invalid_record};
use crate::family::{array, proto, timestamp_of};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DatedUnitAdmission {
    unit: UnitDigest,
    founder: DatabaseId,
    origin: TimedCut,
    expires_at: Timestamp,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DatedWorkEligibility {
    Eligible,
    Expired,
    WitnessUnavailable,
}

impl DatedUnitAdmission {
    pub fn unit(&self) -> UnitDigest { self.unit }
    pub fn founder(&self) -> DatabaseId { self.founder }
    pub fn origin(&self) -> TimedCut { self.origin }
    pub fn expires_at(&self) -> Timestamp { self.expires_at }

    /// Rechecks the original fixed expiry and the separately authenticated request expiry.
    pub fn eligibility(&self, request_expiry: Timestamp, witnessed_lower: Option<Timestamp>) -> DatedWorkEligibility {
        let Some(lower) = witnessed_lower.filter(|lower| *lower != Timestamp::MIN) else {
            return DatedWorkEligibility::WitnessUnavailable;
        };
        if lower >= self.expires_at || lower >= request_expiry {
            return DatedWorkEligibility::Expired;
        }
        DatedWorkEligibility::Eligible
    }

    pub(super) fn message(&self) -> proto::DatedUnitAdmission {
        proto::DatedUnitAdmission {
            unit_digest: self.unit.0.to_vec(),
            mint_micros: Some(self.origin.system_time.0),
            expires_micros: Some(self.expires_at.0),
            founder_database_id: self.founder.0.to_vec(),
        }
    }

    pub(super) fn from_message(message: proto::DatedUnitAdmission, receipt: &Receipt) -> Result<Self> {
        Ok(Self {
            unit: UnitDigest(array(message.unit_digest, "dated unit digest")?),
            founder: DatabaseId(array(message.founder_database_id, "dated unit founder")?),
            origin: TimedCut {
                basis: receipt.basis,
                system_time: timestamp_of(message.mint_micros, "dated unit mint time")?,
            },
            expires_at: timestamp_of(message.expires_micros, "dated unit expiry")?,
        })
    }
}

impl ResolvedTransact {
    pub fn dated_units(&self) -> &[DatedUnitAdmission] { &self.dated_units }

    /// Stamps the units whose first mint was proved at this ordered decision.
    /// An existing unit uses its original committed admission.
    pub fn record_unit_mints(
        &mut self, founder: DatabaseId, new_units: BTreeSet<UnitDigest>, class_window_micros: NonZeroU64,
    ) -> Result<()> {
        if new_units.is_empty() {
            return Ok(());
        }
        if !self.dated_units.is_empty() {
            return Err(invalid_record());
        }
        let origin = TimedCut { basis: self.receipt.basis, system_time: self.receipt.system_time };
        let window = i64::try_from(class_window_micros.get()).map_err(|_| invalid_record())?;
        let expires_at = Timestamp(origin.system_time.0.checked_add(window).ok_or_else(invalid_record)?);
        let admissions = new_units.into_iter().map(|unit| DatedUnitAdmission { unit, founder, origin, expires_at }).collect::<Vec<_>>();
        self.check_unit_mints(&admissions)?;
        self.dated_units = admissions;
        Ok(())
    }

    pub(super) fn check_unit_mints(&self, admissions: &[DatedUnitAdmission]) -> Result<()> {
        let Some(first) = admissions.first() else {
            return Ok(());
        };
        if matches!(self.receipt.outcome, Outcome::Refused { .. })
            || self.receipt.basis.position() == 0 || self.receipt.basis.database_id() == [0; 16]
            || first.founder.0 == [0; 16] || self.receipt.system_time == Timestamp::MIN
            || !admissions.windows(2).all(|pair| pair[0].unit < pair[1].unit)
        {
            return Err(invalid_record());
        }
        let written: BTreeSet<_> = crate::log_entry::written_units(&self.effects).map(UnitDigest).collect();
        if admissions.iter().any(|admission| {
            admission.founder != first.founder || admission.origin.basis != self.receipt.basis
                || admission.origin.system_time != self.receipt.system_time || admission.expires_at != first.expires_at
                || admission.expires_at <= admission.origin.system_time || !written.contains(&admission.unit)
        }) {
            return Err(invalid_record());
        }
        Ok(())
    }
}
