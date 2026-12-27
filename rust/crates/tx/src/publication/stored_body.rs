//! The body of a staged part, as it is stored.
//!
//! [`Part::decode`] refuses bytes that its answer does not encode to, so one part has one spelling. That two parts share no
//! spelling is checked here, on the bytes that are stored: a body exists only where its bytes decode to the part that was
//! staged, apart from the lease, which the directory leaf keeps.

use std::{collections::BTreeSet, sync::Arc};

use rtdb_value::key_id::KeyId;

use super::{Part, PartError, StageLease};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stored_body_step;

/// A part and the bytes that decode to it. [`StoredPartBody::seal`] is the only maker. A clone shares both.
#[derive(Clone)]
pub struct StoredPartBody {
    body: Arc<Body>,
    lease: Option<StageLease>,
    /// The closed units that the Stage of this body looked up, kept over all of its rounds.
    looked_up: Option<Arc<rtdb_erase_ledger::looked_up::OwnAnswers>>,
}

struct Body {
    /// Without its lease.
    part: Part,
    bytes: Vec<u8>,
}

impl StoredPartBody {
    /// Encodes `part`, reads the bytes back as a publish does, and refuses unless they answer the same part. The work is
    /// linear in the part, so the caller of a Stage does it on its own task, before the writer has the part.
    pub fn seal(mut part: Part) -> Result<Self, PartError> {
        let lease = part.stage_lease.take();
        let bytes = part.encode();
        let same = Part::decode(&bytes)? == part;
        let body = stored_body_step::read_back(same, Body { part, bytes }).ok_or(PartError::InvalidEncoding)?;
        Ok(Self { body: Arc::new(body), lease, looked_up: None })
    }

    /// The part, without its lease.
    pub fn part(&self) -> &Part { &self.body.part }

    pub fn bytes(&self) -> &[u8] { &self.body.bytes }

    /// The same body under another lease, which its bytes do not hold.
    pub fn with_stage_lease(self, lease: StageLease) -> Self { Self { lease: Some(lease), ..self } }

    pub fn stage_lease(&self) -> Option<StageLease> { self.lease }

    /// The same body, whose Stage keeps in `own` what it looks up.
    pub fn with_looked_up(self, own: Arc<rtdb_erase_ledger::looked_up::OwnAnswers>) -> Self { Self { looked_up: Some(own), ..self } }

    pub fn looked_up(&self) -> Option<&Arc<rtdb_erase_ledger::looked_up::OwnAnswers>> { self.looked_up.as_ref() }

    /// Stable custody keys for the row bytes of the body.
    pub fn units(&self) -> BTreeSet<KeyId> { self.body.part.units() }
}

#[cfg(test)]
mod tests {
    use rtdb_typed::{model::{TableDef, TableName, ValidMode}, submit::{Guard, Mutation}};
    use rtdb_value::timestamp::Timestamp;

    use super::*;

    #[test]
    fn a_body_decodes_to_its_part_and_keeps_the_lease_beside_the_bytes() {
        let part = Part::new(Vec::new(), vec![Mutation::Observe(Guard::Witnessed { sealed: vec![1; 32] })], None).unwrap();
        let lease = StageLease::Requested { until: Timestamp(9) };
        let sealed = StoredPartBody::seal(part.clone().with_stage_lease(Some(lease))).unwrap();
        assert_eq!(Part::decode(sealed.bytes()), Ok(part.clone()));
        assert_eq!(sealed.stage_lease(), Some(lease));
        assert_eq!(sealed.part(), &part);
        assert_eq!(sealed.bytes(), StoredPartBody::seal(part).unwrap().bytes());
        let admitted = StageLease::Admitted { until: Timestamp(9), witnessed_upper: Timestamp(3) };
        let renewed = sealed.clone().with_stage_lease(admitted);
        assert_eq!((renewed.stage_lease(), renewed.bytes()), (Some(admitted), sealed.bytes()));
    }

    #[test]
    fn a_part_that_shares_its_bytes_with_another_has_no_stored_body() {
        let def = TableDef {
            table: TableName::new("app", "notes").unwrap(), columns: Vec::new(), indexes: Vec::new(), valid_mode: ValidMode::None,
            expires: false, place_by: None, domain: None, rewind_exempt: false,
        };
        let define = Part::new(Vec::new(), vec![Mutation::Define(def.clone())], None).unwrap();
        let covered = Part::new(Vec::new(), vec![Mutation::DefineWithCoverage {
            def, visibility: None, uncovered_fields: BTreeSet::new(),
        }], None).unwrap();
        assert_eq!(covered.encode(), define.encode());
        assert_eq!(StoredPartBody::seal(covered).err(), Some(PartError::InvalidEncoding));
        assert!(StoredPartBody::seal(define).is_ok());
    }
}
