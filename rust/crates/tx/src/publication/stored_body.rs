//! The body of a staged part, as it is stored.
//!
//! [`Part::decode`] refuses bytes that its answer does not encode to, so one part has one spelling. That two parts share no
//! spelling is checked here, on the bytes that are stored: a body exists only where its bytes decode to the part that was
//! staged, apart from the lease, which the directory leaf keeps.

use std::collections::BTreeSet;

use rtdb_value::unit_digest::UnitDigest;

use super::{Part, PartError, StageLease};

/// A part and the bytes that decode to it. [`StoredPartBody::seal`] is the only maker.
pub struct StoredPartBody {
    /// Without its lease.
    part: Part,
    bytes: Vec<u8>,
    lease: Option<StageLease>,
}

impl StoredPartBody {
    /// Encodes `part`, reads the bytes back as a publish does, and refuses unless they answer the same part.
    pub fn seal(mut part: Part) -> Result<Self, PartError> {
        let lease = part.stage_lease.take();
        let bytes = part.encode();
        if Part::decode(&bytes)? != part { return Err(PartError::InvalidEncoding); }
        Ok(Self { part, bytes, lease })
    }

    pub fn bytes(&self) -> &[u8] { &self.bytes }

    pub fn stage_lease(&self) -> Option<StageLease> { self.lease }

    /// Stable custody keys for the row bytes of the body.
    pub fn units(&self) -> BTreeSet<UnitDigest> { self.part.units() }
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
        assert_eq!(sealed.bytes(), StoredPartBody::seal(part).unwrap().bytes());
    }

    #[test]
    fn a_part_that_shares_its_bytes_with_another_has_no_stored_body() {
        let def = TableDef {
            table: TableName::new("app", "notes").unwrap(), columns: Vec::new(), indexes: Vec::new(), valid_mode: ValidMode::None,
            expires: false, place_by: None, domain: None,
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
