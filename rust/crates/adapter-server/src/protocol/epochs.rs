//! The structural epoch envelope of a typed read or submit: the caller's `expect_epochs`, the epochs a hit observed and
//! the `EpochMismatch` refusal a miss answers (spec/read.allium, spec/transaction.allium).

use rtdb_adapter_api::status::invalid_request_status;
use rtdb_tx::adapter::{DomainBucket, DomainExpectation, DomainName, EpochExpectation, EpochMismatch, ObservedEpochs};
use tonic::Status;

use crate::protocol::proto::{self, refusal::Reason};

/// The expectation a request's `expect_epochs` names, refused InvalidRequest when it names nothing, a malformed domain
/// name, a bucket at or above 64, more than 256 domain entries, or one domain and bucket twice. Whether each domain is
/// declared, in the shape its entry takes, is checked against the epochs in force at the cut, never defaulted here.
pub fn expectation(wire: Option<&proto::EpochExpectation>) -> Result<Option<EpochExpectation>, Status> {
    let Some(wire) = wire else { return Ok(None) };
    let domains = wire.domains.iter().map(|entry| {
        let domain = DomainName::new(entry.domain.clone())
            .map_err(|_| invalid_request_status("an epoch expectation names a malformed dependency domain"))?;
        let bucket = entry.bucket.map(|bucket| DomainBucket::new(bucket)
            .ok_or_else(|| invalid_request_status("an epoch expectation names domain buckets below 64"))).transpose()?;
        Ok(DomainExpectation { domain, bucket, epoch: entry.epoch })
    }).collect::<Result<Vec<_>, Status>>()?;
    EpochExpectation::new(wire.catalog, wire.erasure, domains)
        .map(Some)
        .ok_or_else(|| invalid_request_status("an epoch expectation names 1 to 256 entries and each domain and bucket once"))
}

pub fn expectation_to_wire(expected: &EpochExpectation) -> proto::EpochExpectation {
    proto::EpochExpectation {
        catalog: expected.catalog,
        erasure: expected.erasure,
        domains: expected.domains().iter().map(|entry| proto::DomainExpectation {
            domain: entry.domain.to_string(),
            bucket: entry.bucket.map(|bucket| bucket.index() as u32),
            epoch: entry.epoch,
        }).collect(),
    }
}

/// The epochs `observed` for the entries of `expected`, in its order.
pub fn epochs_to_wire(expected: &EpochExpectation, observed: &ObservedEpochs) -> proto::StructuralEpochs {
    proto::StructuralEpochs {
        catalog: observed.catalog,
        erasure: observed.erasure,
        domains: expected.domains().iter().zip(&observed.domains).map(|(entry, epoch)| proto::DomainEpoch {
            domain: entry.domain.to_string(),
            bucket: entry.bucket.map(|bucket| bucket.index() as u32),
            epoch: *epoch,
        }).collect(),
    }
}

/// The refusal of a read or a fresh write decision whose expectation `expected` met `mismatch`.
pub fn mismatch_reason(expected: &EpochExpectation, mismatch: &EpochMismatch) -> Reason {
    Reason::EpochMismatch(proto::refusal::EpochMismatch {
        expected: Some(expectation_to_wire(expected)),
        observed: Some(epochs_to_wire(expected, &mismatch.observed)),
        changed: Some(proto::EpochMask {
            catalog: mismatch.changed.catalog, erasure: mismatch.changed.erasure, domains: mismatch.changed.domains.clone(),
        }),
    })
}

#[cfg(test)]
mod tests {
    use rtdb_tx::adapter::{DomainAdvance, EpochRefusal, StructuralEpochs, StructuralMask};

    use super::*;

    fn entry(domain: &str, bucket: Option<u32>, epoch: Option<u64>) -> proto::DomainExpectation {
        proto::DomainExpectation { domain: domain.into(), bucket, epoch }
    }

    #[test]
    fn a_wire_expectation_round_trips_and_refuses_what_is_malformed() {
        let wire = proto::EpochExpectation {
            catalog: Some(3), erasure: None, domains: vec![entry("grants", Some(9), Some(4)), entry("control", None, None)],
        };
        let expected = expectation(Some(&wire)).unwrap().unwrap();
        assert_eq!(expectation_to_wire(&expected), wire);
        assert_eq!(expectation(None).unwrap(), None);
        for bad in [
            proto::EpochExpectation::default(),
            proto::EpochExpectation { domains: vec![entry("grants", Some(64), Some(0))], ..Default::default() },
            proto::EpochExpectation { domains: vec![entry("grants", Some(5), Some(0)), entry("grants", Some(5), Some(1))], ..Default::default() },
            proto::EpochExpectation { domains: vec![entry("Grants", None, Some(0))], ..Default::default() },
        ] {
            assert_eq!(expectation(Some(&bad)).unwrap_err().code(), tonic::Code::InvalidArgument);
        }
    }

    #[test]
    fn a_mismatch_names_the_expectation_the_observed_epochs_and_exactly_the_changed_entries() {
        let bucket = DomainBucket::new(9).unwrap();
        let grants = DomainName::new("grants").unwrap();
        let observed = StructuralEpochs::default().advanced(&StructuralMask::CATALOG_ONLY
            .union(&StructuralMask::domain(grants, DomainAdvance::bucket(bucket))));
        let expected = expectation(Some(&proto::EpochExpectation {
            catalog: Some(0), erasure: Some(0), domains: vec![entry("grants", Some(9), Some(0)), entry("grants", Some(8), Some(0))],
        })).unwrap().unwrap();
        let Err(EpochRefusal::Mismatch(mismatch)) = observed.check(&expected, true) else { panic!("an epoch mismatch") };
        let Reason::EpochMismatch(refusal) = mismatch_reason(&expected, &mismatch) else { panic!("an epoch mismatch") };
        assert_eq!(refusal.expected, Some(expectation_to_wire(&expected)));
        assert_eq!(refusal.observed.unwrap().domains.iter().map(|domain| domain.epoch).collect::<Vec<_>>(), vec![Some(1), Some(0)]);
        assert_eq!(refusal.changed, Some(proto::EpochMask { catalog: true, erasure: false, domains: vec![0] }));
    }
}
