//! The structural epoch envelope of a typed read or submit: the caller's `expect_epochs`, the epochs a hit observed and
//! the `EpochMismatch` refusal a miss answers (spec/read.allium, spec/transaction.allium).

use rtdb_adapter_api::status::invalid_request_status;
use rtdb_tx::adapter::{EpochExpectation, EpochMismatch, GrantBucket, StructuralEpochs};
use tonic::Status;

use crate::protocol::proto::{self, refusal::Reason};

/// The expectation a request's `expect_epochs` names, refused InvalidRequest when it names no epoch, a bucket at or
/// above 64, or a bucket twice.
pub fn expectation(wire: Option<&proto::EpochExpectation>) -> Result<Option<EpochExpectation>, Status> {
    let Some(wire) = wire else { return Ok(None) };
    let grants = wire.grants.iter()
        .map(|grant| GrantBucket::new(grant.bucket).map(|bucket| (bucket, grant.epoch)))
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| invalid_request_status("an epoch expectation names grant buckets below 64"))?;
    EpochExpectation::new(wire.catalog, wire.program, wire.erasure, wire.control, grants)
        .map(Some)
        .ok_or_else(|| invalid_request_status("an epoch expectation names at least one epoch and each grant bucket once"))
}

pub fn expectation_to_wire(expected: &EpochExpectation) -> proto::EpochExpectation {
    proto::EpochExpectation {
        catalog: expected.catalog,
        program: expected.program,
        erasure: expected.erasure,
        control: expected.control,
        grants: expected.grants().iter()
            .map(|(bucket, epoch)| proto::epoch_expectation::Grant { bucket: bucket.index() as u32, epoch: *epoch })
            .collect(),
    }
}

pub fn epochs_to_wire(epochs: &StructuralEpochs) -> proto::StructuralEpochs {
    proto::StructuralEpochs {
        catalog: epochs.catalog,
        program: epochs.program,
        erasure: epochs.erasure,
        control: epochs.control,
        grant_buckets: epochs.grant_buckets.to_vec(),
    }
}

/// The refusal of a read or a fresh write decision whose expectation `expected` met `mismatch`.
pub fn mismatch_reason(expected: &EpochExpectation, mismatch: &EpochMismatch) -> Reason {
    Reason::EpochMismatch(proto::refusal::EpochMismatch {
        expected: Some(expectation_to_wire(expected)),
        observed: Some(epochs_to_wire(&mismatch.observed)),
        changed: Some(proto::EpochMask { fields: mismatch.changed.field_bits(), grant_buckets: mismatch.changed.grant_bits() }),
    })
}

#[cfg(test)]
mod tests {
    use rtdb_tx::adapter::StructuralMask;

    use super::*;

    #[test]
    fn a_wire_expectation_round_trips_and_refuses_what_names_nothing_or_a_bucket_twice_or_out_of_range() {
        let grant = |bucket, epoch| proto::epoch_expectation::Grant { bucket, epoch };
        let wire = proto::EpochExpectation { catalog: Some(3), control: Some(1), grants: vec![grant(9, 4), grant(2, 0)], ..Default::default() };
        let expected = expectation(Some(&wire)).unwrap().unwrap();
        assert_eq!(expectation_to_wire(&expected), proto::EpochExpectation { grants: vec![grant(2, 0), grant(9, 4)], ..wire });
        assert_eq!(expectation(None).unwrap(), None);
        for bad in [
            proto::EpochExpectation::default(),
            proto::EpochExpectation { grants: vec![grant(64, 0)], ..Default::default() },
            proto::EpochExpectation { grants: vec![grant(5, 0), grant(5, 1)], ..Default::default() },
        ] {
            assert_eq!(expectation(Some(&bad)).unwrap_err().code(), tonic::Code::InvalidArgument);
        }
    }

    #[test]
    fn a_mismatch_names_the_expectation_the_observed_epochs_and_exactly_the_changed_fields() {
        let bucket = GrantBucket::new(9).unwrap();
        let observed = StructuralEpochs::default().advanced(StructuralMask::CATALOG_ONLY.union(StructuralMask::grant(bucket)));
        let expected = EpochExpectation::new(Some(0), Some(0), None, None, [(bucket, 0)]).unwrap();
        let mismatch = observed.check(&expected).unwrap_err();
        let Reason::EpochMismatch(refusal) = mismatch_reason(&expected, &mismatch) else { panic!("an epoch mismatch") };
        assert_eq!(refusal.expected, Some(expectation_to_wire(&expected)));
        assert_eq!(refusal.observed.unwrap().grant_buckets[9], 1);
        assert_eq!(refusal.changed, Some(proto::EpochMask { fields: 1, grant_buckets: 1 << 9 }));
    }
}
