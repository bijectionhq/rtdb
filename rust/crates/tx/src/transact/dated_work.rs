//! Original unit mint evidence carried in the writer's committed transaction.

use std::collections::BTreeSet;

use rtdb_typed::erase::dated_work::{DatedUnitAdmission, OpenedDatedWork, Refusal, RequestIdentity, admit};
use rtdb_value::{
    coord::{DatabaseId, TimedCut},
    error::Result,
    timestamp::Timestamp,
    unit_digest::UnitDigest,
};

use super::{Outcome, Receipt, ResolvedTransact};
use crate::errors::invalid_record;
use crate::family::{array, proto, timestamp_of};

pub(super) fn unit_message(admission: &DatedUnitAdmission) -> proto::DatedUnitAdmission {
    proto::DatedUnitAdmission {
        unit_digest: admission.unit().0.to_vec(),
        mint_micros: Some(admission.origin().system_time.0),
        expires_micros: Some(admission.expires_at().0),
        founder_database_id: admission.founder().0.to_vec(),
    }
}

pub(super) fn unit_from_message(message: proto::DatedUnitAdmission, receipt: &Receipt) -> Result<DatedUnitAdmission> {
    Ok(DatedUnitAdmission::from_committed(
        UnitDigest(array(message.unit_digest, "dated unit digest")?),
        DatabaseId(array(message.founder_database_id, "dated unit founder")?),
        TimedCut {
            basis: receipt.basis,
            system_time: timestamp_of(message.mint_micros, "dated unit mint time")?,
        },
        timestamp_of(message.expires_micros, "dated unit expiry")?,
    ))
}

impl ResolvedTransact {
    pub fn dated_units(&self) -> &[DatedUnitAdmission] { &self.dated_units }

    /// Admits the selected write and records its first mints in the batch.
    /// The returned exclusive deadline also bounds submission of the exact
    /// encoded group to the keeper.
    pub fn admit_dated_work(
        &mut self, founder: DatabaseId, evidence: OpenedDatedWork<'_>,
    ) -> std::result::Result<Timestamp, Refusal> {
        if self.receipt.replayed || matches!(self.receipt.outcome, Outcome::Refused { .. }) || !self.dated_units.is_empty() {
            return Err(Refusal::Malformed);
        }
        let request = RequestIdentity {
            database: DatabaseId(self.receipt.basis.database_id()),
            namespace: self.receipt_namespace,
            key: self.receipt.key.as_bytes(),
            fingerprint: self.fingerprint,
        };
        let decision = TimedCut { basis: self.receipt.basis, system_time: self.receipt.system_time };
        let written: BTreeSet<_> = crate::record_effect::written_units(&self.effects).map(UnitDigest)
            .chain(self.metadata.instant_units().map(|unit| UnitDigest::of(unit))).collect();
        let (admissions, admit_before) = admit(request, founder, decision, &written, evidence)?.into_parts();
        self.check_unit_mints(&admissions).map_err(|_| Refusal::Malformed)?;
        self.dated_units = admissions;
        Ok(admit_before)
    }

    pub(super) fn check_unit_mints(&self, admissions: &[DatedUnitAdmission]) -> Result<()> {
        let Some(first) = admissions.first() else {
            return Ok(());
        };
        if matches!(self.receipt.outcome, Outcome::Refused { .. })
            || self.receipt.basis.position() == 0 || self.receipt.basis.database_id() == [0; 16]
            || first.founder().0 == [0; 16] || self.receipt.system_time == Timestamp::MIN
            || !admissions.windows(2).all(|pair| pair[0].unit() < pair[1].unit())
        {
            return Err(invalid_record());
        }
        let written: BTreeSet<_> = crate::record_effect::written_units(&self.effects).map(UnitDigest)
            .chain(self.metadata.instant_units().map(|unit| UnitDigest::of(unit))).collect();
        if admissions.iter().any(|admission| {
            admission.founder() != first.founder() || admission.origin().basis != self.receipt.basis
                || admission.origin().system_time != self.receipt.system_time || admission.expires_at() != first.expires_at()
                || admission.expires_at() <= admission.origin().system_time || !written.contains(&admission.unit())
        }) {
            return Err(invalid_record());
        }
        Ok(())
    }
}
