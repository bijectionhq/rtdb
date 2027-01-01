//! Original unit mint evidence carried in the writer's committed transaction.

use std::collections::BTreeSet;

use rtdb_query::erase::dated_work::{admit, DatedUnitAdmission, OpenedDatedWork, Refusal, RequestIdentity};
use rtdb_storage_encoding::{coord::{DatabaseId, TimedCut}, key_id::KeyId};
use rtdb_value::{error::Result, timestamp::Timestamp};

use super::{Outcome, Receipt, ResolvedTransact, record_shape};
use crate::errors::invalid_record;
use rtdb_tx_contract::proto;
use crate::family::{array, timestamp_of};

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
        KeyId(array(message.unit_digest, "dated unit digest")?),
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
        if !record_shape::fresh_mint(
            self.receipt.replayed, matches!(self.receipt.outcome, Outcome::Refused { .. }), self.dated_units.len(),
        ) {
            return Err(Refusal::Malformed);
        }
        let request = RequestIdentity {
            database: DatabaseId(self.receipt.basis.database_id()),
            namespace: self.receipt_namespace,
            key: self.receipt.key.as_bytes(),
            fingerprint: self.fingerprint,
        };
        let decision = self.receipt.timed_cut();
        let written: BTreeSet<_> = crate::record_effect::written_units(&self.effects).map(KeyId)
            .chain(self.metadata.instant_units().map(|unit| KeyId::of(unit))).collect();
        let (admissions, admit_before) = admit(request, founder, decision, &written, evidence)?.into_parts();
        self.check_unit_mints(&admissions).map_err(|_| Refusal::Malformed)?;
        self.dated_units = admissions;
        Ok(admit_before)
    }

    pub(super) fn check_unit_mints(&self, admissions: &[DatedUnitAdmission]) -> Result<()> {
        let Some(first) = admissions.first() else { return Ok(()) };
        if !self.states_mints(first, admissions) || !self.writes_mints(first, admissions) { return Err(invalid_record()); }
        Ok(())
    }

    /// Whether the record can mint at all, and lists each unit once and in order.
    fn states_mints(&self, first: &DatedUnitAdmission, admissions: &[DatedUnitAdmission]) -> bool {
        record_shape::mint_header(
            matches!(self.receipt.outcome, Outcome::Refused { .. }), self.receipt.basis.position(),
            u128::from_be_bytes(self.receipt.basis.database_id()), u128::from_be_bytes(first.founder().0),
            self.receipt.system_time != Timestamp::MIN,
            admissions.is_sorted_by(|left, right| left.unit() < right.unit()),
        )
    }

    /// Whether the record writes each minted unit, and every mint is of this record and has the bounds of the `first` one.
    fn writes_mints(&self, first: &DatedUnitAdmission, admissions: &[DatedUnitAdmission]) -> bool {
        let written: BTreeSet<_> = crate::record_effect::written_units(&self.effects).map(KeyId)
            .chain(self.metadata.instant_units().map(|unit| KeyId::of(unit))).collect();
        admissions.iter().all(|admission| record_shape::mint_member(
            admission.founder() == first.founder(), admission.origin().basis == self.receipt.basis,
            admission.origin().system_time.0, self.receipt.system_time.0,
            admission.expires_at().0, first.expires_at().0, written.contains(&admission.unit()),
        ))
    }
}
