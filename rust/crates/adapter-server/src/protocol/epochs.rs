//! The structural epoch envelope of a typed read or submit: the caller's `expect_epochs`, the epochs a hit observed and
//! the `EpochMismatch` refusal a miss answers (spec/read.allium, spec/transaction.allium).

use rtdb_adapter_api::typed::epochs as wire;
use rtdb_tx::adapter::{EpochExpectation, EpochMismatch, ObservedEpochs};
use tonic::Status;

use crate::protocol::proto::{self, refusal::Reason};

/// The expectation a request's `expect_epochs` names, refused InvalidRequest when it names nothing, a malformed domain
/// name, a bucket at or above 64, more than 256 domain entries, or one domain and bucket twice. Whether each domain is
/// declared, in the shape its entry takes, is checked against the epochs in force at the cut, never defaulted here.
pub fn expectation(value: Option<&proto::EpochExpectation>) -> Result<Option<EpochExpectation>, Status> {
    wire::expectation(value)
}

#[cfg(test)]
pub fn expectation_to_wire(expected: &EpochExpectation) -> proto::EpochExpectation {
    wire::expectation_to_wire(expected)
}

/// The epochs `observed` for the entries of `expected`, in its order.
pub fn epochs_to_wire(expected: &EpochExpectation, observed: &ObservedEpochs) -> super::Outcome<proto::StructuralEpochs> {
    wire::observed_epochs_to_wire(expected, observed).ok_or(Reason::Internal(proto::Empty {}))
}

/// The refusal of a read whose expectation `expected` met `mismatch` at `cut`.
pub fn mismatch_reason(
    expected: &EpochExpectation,
    mismatch: &EpochMismatch,
    cut: Option<proto::Cut>,
    history_truncated: bool,
) -> Reason {
    wire::epoch_mismatch_to_wire(expected, mismatch, cut, history_truncated)
        .map_or(Reason::Internal(proto::Empty {}), Reason::EpochMismatch)
}

#[cfg(test)]
mod tests {
    use rtdb_tx::adapter::{DomainAdvance, DomainBucket, DomainName, EpochRefusal, StructuralEpochs, StructuralMask};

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
        let cut = proto::Cut { database_id: bytes::Bytes::from_static(&[1; 16]), position: Some(5), time_micros: Some(100) };
        let Reason::EpochMismatch(refusal) = mismatch_reason(&expected, &mismatch, Some(cut.clone()), false) else { panic!("an epoch mismatch") };
        assert_eq!(refusal.expected, Some(expectation_to_wire(&expected)));
        assert_eq!(refusal.observed.as_ref().unwrap().domains.iter().map(|domain| domain.epoch).collect::<Vec<_>>(), vec![Some(1), Some(0)]);
        assert_eq!(
            rtdb_adapter_api::typed::epochs::epoch_mismatch_from_wire(&refusal).unwrap().mismatch.changed,
            rtdb_value::epochs::EpochChange { catalog: true, erasure: false, domains: vec![0] },
        );
        assert_eq!(refusal.cut, Some(cut));
        assert_eq!(refusal.history_truncated, Some(false));
        let mut malformed = mismatch;
        malformed.observed.domains.push(None);
        assert!(matches!(epochs_to_wire(&expected, &malformed.observed), Err(Reason::Internal(_))));
        assert!(matches!(mismatch_reason(&expected, &malformed, None, false), Reason::Internal(_)));
    }
}
