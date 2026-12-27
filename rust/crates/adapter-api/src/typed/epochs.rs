//! Wire codecs between `rtdb_value::epochs` structural epoch types and `rtdb.data.v1` protobuf messages.

use bytes::Bytes;
use rtdb_value::{
    coord::{Cut, TimedCut},
    domain::DomainName,
    epochs::{
        DomainExpectation, EpochExpectation, EpochMismatch, ObservedEpochs,
    },
    timestamp::Timestamp,
};
use rtdb_wire::status::Status;

use crate::{data::v1 as proto, status::{field_refused, invalid_request_status}, told::field::{Lack, Refused, present}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod epoch_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod mismatch_step;

/// A decoded wire [`proto::refusal::EpochMismatch`] refusal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedEpochMismatch {
    pub expected: EpochExpectation,
    pub mismatch: EpochMismatch,
    pub cut: Option<TimedCut>,
    pub history_truncated: bool,
}

/// Decodes a wire `EpochExpectation`, refusing empty, malformed, out-of-range, or duplicate entries.
pub fn expectation(wire: Option<&proto::EpochExpectation>) -> Result<Option<EpochExpectation>, Status> {
    let Some(wire) = wire else { return Ok(None) };
    let domains = wire
        .domains
        .iter()
        .map(|entry| {
            let domain = DomainName::new(entry.domain.clone())
                .map_err(|_| invalid_request_status("an epoch expectation names a malformed dependency domain"))?;
            let bucket = epoch_step::read_bucket(entry.bucket)
                .map_err(|_| invalid_request_status("an epoch expectation names domain buckets below 64"))?;
            Ok(DomainExpectation { domain, bucket, epoch: entry.epoch })
        })
        .collect::<Result<Vec<_>, Status>>()?;
    EpochExpectation::new(wire.catalog, wire.erasure, domains)
        .map(Some)
        .ok_or_else(|| invalid_request_status("an epoch expectation names 1 to 256 entries and each domain and bucket once"))
}

/// Encodes an [`EpochExpectation`] onto the wire.
pub fn expectation_to_wire(expected: &EpochExpectation) -> proto::EpochExpectation {
    proto::EpochExpectation {
        catalog: expected.catalog,
        erasure: expected.erasure,
        domains: expected
            .domains()
            .iter()
            .map(|entry| proto::DomainExpectation {
                domain: entry.domain.to_string(),
                bucket: epoch_step::write_bucket(entry.bucket),
                epoch: entry.epoch,
            })
            .collect(),
    }
}

/// Encodes one observation per expected entry, refusing both short and overlong vectors.
pub fn observed_epochs_to_wire(expected: &EpochExpectation, observed: &ObservedEpochs) -> Option<proto::StructuralEpochs> {
    let (entries, observations) = epoch_step::exact_frame(expected.domains(), &observed.domains)?;
    Some(proto::StructuralEpochs {
        catalog: Some(observed.catalog),
        erasure: observed.erasure,
        domains: entries.iter()
            .zip(observations)
            .map(|(entry, epoch)| proto::DomainEpoch {
                domain: entry.domain.to_string(),
                bucket: epoch_step::write_bucket(entry.bucket),
                epoch: *epoch,
            })
            .collect(),
    })
}

/// Decodes wire `StructuralEpochs` aligned to `expected`, verifying domain names, buckets, and ordering.
pub fn observed_epochs_from_wire(
    expected: &EpochExpectation,
    wire: &proto::StructuralEpochs,
) -> Result<ObservedEpochs, Status> {
    let (entries, observations) = epoch_step::exact_frame(expected.domains(), &wire.domains)
        .ok_or_else(|| invalid_request_status("observed structural epochs must match the expected domain count"))?;
    let mut domains = Vec::with_capacity(wire.domains.len());
    for (want, got) in entries.iter().zip(observations) {
        let domain = DomainName::new(got.domain.clone())
            .map_err(|_| invalid_request_status("observed structural epochs name a malformed dependency domain"))?;
        let bucket = epoch_step::read_bucket(got.bucket)
            .map_err(|_| invalid_request_status("observed structural epochs name domain buckets below 64"))?;
        if !epoch_step::aligned(&want.domain, want.bucket, &domain, bucket) {
            return Err(invalid_request_status("observed structural epochs must align with the expected domains"));
        }
        domains.push(got.epoch);
    }
    let catalog = present("structural_epochs.catalog", wire.catalog).map_err(field_refused)?;
    Ok(ObservedEpochs { catalog, erasure: wire.erasure, domains })
}

/// A recipient must be able to reconstruct the claimed changed coordinates from the transmitted evidence.
pub fn epoch_mismatch_to_wire(
    expected: &EpochExpectation,
    mismatch: &EpochMismatch,
    cut: Option<proto::Cut>,
    history_truncated: bool,
) -> Option<proto::refusal::EpochMismatch> {
    let changed = mismatch_step::changed(expected.changes(&mismatch.observed)).ok()?;
    if !mismatch_step::same_claim(&changed, &mismatch.changed) { return None; }
    let (expected, observed, cut, history_truncated) = mismatch_step::write_mismatch(
        expectation_to_wire(expected), observed_epochs_to_wire(expected, &mismatch.observed)?, cut, history_truncated,
    );
    Some(proto::refusal::EpochMismatch { expected, observed, cut, history_truncated })
}

/// Encodes a [`TimedCut`] onto a wire [`proto::Cut`].
pub fn cut_to_wire(cut: TimedCut) -> proto::Cut {
    let position = cut.basis.position();
    proto::Cut {
        database_id: Bytes::copy_from_slice(&cut.basis.database_id()),
        position: Some(position),
        time_micros: epoch_step::write_cut_time(position, cut.system_time.0),
    }
}

/// Decodes a wire [`proto::Cut`] into a [`TimedCut`].
pub fn cut_from_wire(wire: &proto::Cut) -> Result<TimedCut, Status> {
    let cut = wire.told().map_err(field_refused)?;
    let system_time = epoch_step::cut_time(cut.position, cut.time_micros).map(Timestamp).map_err(|problem| match problem {
        epoch_step::TimeProblem::DatedGenesis => invalid_request_status("a genesis cut carries no timestamp"),
        epoch_step::TimeProblem::UndatedCommit => field_refused(Refused { field: "cut.time_micros", lack: Lack::Missing }),
    })?;
    Ok(TimedCut { basis: Cut::new(cut.database, cut.position), system_time })
}

/// Decodes a wire [`proto::refusal::EpochMismatch`] refusal.
pub fn epoch_mismatch_from_wire(wire: &proto::refusal::EpochMismatch) -> Result<DecodedEpochMismatch, Status> {
    use mismatch_step::{ChangeProblem, InputProblem};

    let (expected, observed_wire) = mismatch_step::read_inputs(
        expectation(wire.expected.as_ref())?, wire.observed.as_ref(),
    ).map_err(|problem| match problem {
        InputProblem::MissingExpectation => invalid_request_status("an epoch mismatch requires its expectation"),
        InputProblem::MissingObservation => invalid_request_status("an epoch mismatch requires its observed epochs"),
    })?;
    let observed = observed_epochs_from_wire(&expected, observed_wire)?;
    let changed = mismatch_step::changed(expected.changes(&observed)).map_err(|problem| match problem {
        ChangeProblem::Incomplete => invalid_request_status("an epoch mismatch requires every checked epoch"),
        ChangeProblem::Unchanged => invalid_request_status("an epoch mismatch must name at least one changed epoch"),
    })?;
    let cut = wire.cut.as_ref().map(cut_from_wire).transpose()?;
    Ok(DecodedEpochMismatch {
        expected,
        mismatch: EpochMismatch { observed, changed },
        cut,
        history_truncated: present("epoch_mismatch.history_truncated", wire.history_truncated).map_err(field_refused)?,
    })
}

#[cfg(test)]
mod tests {
    use rtdb_value::domain::DomainBucket;
    use rtdb_value::epochs::{DomainAdvance, EpochRefusal, StructuralEpochs, StructuralMask};

    use super::*;

    fn domain_entry(domain: &str, bucket: Option<u32>, epoch: Option<u64>) -> proto::DomainExpectation {
        proto::DomainExpectation { domain: domain.into(), bucket, epoch }
    }

    #[test]
    fn epoch_expectation_round_trips_and_rejects_malformed_inputs() {
        let wire = proto::EpochExpectation {
            catalog: Some(3),
            erasure: Some(1),
            domains: vec![
                domain_entry("grants", Some(9), Some(4)),
                domain_entry("grants", Some(0), Some(0)),
                domain_entry("grants", Some(63), None),
                domain_entry("control", None, None),
            ],
        };
        let decoded = expectation(Some(&wire)).unwrap().unwrap();
        assert_eq!(expectation_to_wire(&decoded), wire);
        assert_eq!(expectation(None).unwrap(), None);

        for malformed in [
            proto::EpochExpectation::default(),
            proto::EpochExpectation { domains: vec![domain_entry("grants", Some(64), Some(0))], ..Default::default() },
            proto::EpochExpectation {
                domains: vec![
                    domain_entry("grants", Some(5), Some(0)),
                    domain_entry("grants", Some(5), Some(1)),
                ],
                ..Default::default()
            },
            proto::EpochExpectation { domains: vec![domain_entry("Grants", None, Some(0))], ..Default::default() },
        ] {
            assert_eq!(expectation(Some(&malformed)).unwrap_err().code(), rtdb_wire::status::Code::InvalidArgument);
        }
    }

    #[test]
    fn observed_epochs_round_trip() {
        let bucket = DomainBucket::new(11).unwrap();
        let grants = DomainName::new("grants").unwrap();
        let control = DomainName::new("control").unwrap();
        let snapshot = StructuralEpochs::default()
            .advanced(&StructuralMask::CATALOG_ONLY)
            .advanced(&StructuralMask::ERASURE_ONLY)
            .advanced(&StructuralMask::domain(grants, DomainAdvance::bucket(bucket)))
            .advanced(&StructuralMask::domain(control, DomainAdvance::Whole));

        let expected = expectation(Some(&proto::EpochExpectation {
            catalog: Some(1),
            erasure: Some(1),
            domains: vec![
                domain_entry("grants", Some(11), Some(1)),
                domain_entry("grants", Some(2), Some(0)),
                domain_entry("control", None, None),
                domain_entry("undeclared", None, None),
            ],
        }))
        .unwrap()
        .unwrap();
        let observed = snapshot.check(&expected, true).unwrap();
        let wire_observed = observed_epochs_to_wire(&expected, &observed).unwrap();
        let decoded_observed = observed_epochs_from_wire(&expected, &wire_observed).unwrap();
        assert_eq!(decoded_observed, observed);

        let mut extra = observed.clone();
        extra.domains.push(None);
        assert!(observed_epochs_to_wire(&expected, &extra).is_none());
        let mut missing = observed.clone();
        missing.domains.pop();
        assert!(observed_epochs_to_wire(&expected, &missing).is_none());
        let mut longer = wire_observed.clone();
        longer.domains.push(proto::DomainEpoch::default());
        assert!(observed_epochs_from_wire(&expected, &longer).is_err());

        let mut shorter = wire_observed.clone();
        shorter.domains.pop();
        assert!(observed_epochs_from_wire(&expected, &shorter).is_err());
        let mut substituted = wire_observed.clone();
        substituted.domains[2].bucket = Some(0);
        assert!(observed_epochs_from_wire(&expected, &substituted).is_err());

        let mut wrong_order = wire_observed.clone();
        wrong_order.domains.swap(0, 1);
        assert_eq!(
            observed_epochs_from_wire(&expected, &wrong_order).unwrap_err().code(),
            rtdb_wire::status::Code::InvalidArgument
        );
    }

    #[test]
    fn cut_time_distinguishes_genesis_from_a_commit_at_zero() {
        for (position, micros, expected) in [(0, 3, None), (1, 0, Some(0)), (u64::MAX, i64::MIN, Some(i64::MIN))] {
            let basis = Cut::new([9; 16], position);
            let wire = cut_to_wire(TimedCut { basis, system_time: Timestamp(micros) });
            assert_eq!(wire.position, Some(position));
            assert_eq!(wire.time_micros, expected);
            assert_eq!(cut_from_wire(&wire).unwrap(), TimedCut { basis, system_time: Timestamp(expected.unwrap_or(0)) });
        }
        let mut cut = proto::Cut {
            database_id: Bytes::from_static(&[9; 16]), position: Some(0), time_micros: None,
        };
        assert_eq!(cut_from_wire(&cut).unwrap().system_time, Timestamp(0));
        cut.time_micros = Some(0);
        assert_eq!(cut_from_wire(&cut).unwrap_err().message(), "a genesis cut carries no timestamp");
        cut.position = Some(1);
        assert_eq!(cut_from_wire(&cut).unwrap().system_time, Timestamp(0));
        cut.time_micros = None;
        assert_eq!(cut_from_wire(&cut).unwrap_err().message(), "cut.time_micros is missing");
    }

    #[test]
    fn epoch_mismatch_round_trips_with_cut_and_history_truncated() {
        let bucket = DomainBucket::new(9).unwrap();
        let grants = DomainName::new("grants").unwrap();
        let snapshot = StructuralEpochs::default().advanced(
            &StructuralMask::CATALOG_ONLY
                .union(&StructuralMask::domain(grants, DomainAdvance::bucket(bucket))),
        );
        let expected = expectation(Some(&proto::EpochExpectation {
            catalog: Some(0),
            erasure: Some(0),
            domains: vec![
                domain_entry("grants", Some(9), Some(0)),
                domain_entry("grants", Some(8), Some(0)),
            ],
        }))
        .unwrap()
        .unwrap();
        let Err(EpochRefusal::Mismatch(mismatch)) = snapshot.check(&expected, true) else {
            panic!("expected an epoch mismatch");
        };
        let cut = TimedCut {
            basis: Cut::new([7u8; 16], 42),
            system_time: Timestamp(123_456),
        };
        let wire = epoch_mismatch_to_wire(&expected, &mismatch, Some(cut_to_wire(cut)), true).unwrap();
        let decoded = epoch_mismatch_from_wire(&wire).unwrap();
        assert_eq!(decoded.expected, expected);
        assert_eq!(decoded.mismatch, mismatch);
        assert_eq!(decoded.cut, Some(cut));
        assert!(decoded.history_truncated);

        let mut wrong = mismatch.clone();
        wrong.changed.domains[0] = 1;
        assert!(epoch_mismatch_to_wire(&expected, &wrong, None, false).is_none());
        wrong.changed.domains.clear();
        assert!(epoch_mismatch_to_wire(&expected, &wrong, None, false).is_none());
        let mut wrong = mismatch.clone();
        wrong.changed.catalog = false;
        assert!(epoch_mismatch_to_wire(&expected, &wrong, None, false).is_none());
        let mut incomplete = mismatch.clone();
        incomplete.observed.domains[0] = None;
        assert!(epoch_mismatch_to_wire(&expected, &incomplete, None, false).is_none());
        let mut short = epoch_mismatch_to_wire(&expected, &mismatch, None, false).unwrap();
        assert_eq!(short.history_truncated, Some(false));
        let decoded = epoch_mismatch_from_wire(&short).unwrap();
        assert_eq!(decoded.cut, None);
        assert!(!decoded.history_truncated);
        short.history_truncated = None;
        assert_eq!(epoch_mismatch_from_wire(&short).unwrap_err().message(), "epoch_mismatch.history_truncated is missing");
        short.observed = None;
        assert_eq!(epoch_mismatch_from_wire(&short).unwrap_err().message(), "an epoch mismatch requires its observed epochs");
        short.expected = None;
        assert_eq!(epoch_mismatch_from_wire(&short).unwrap_err().message(), "an epoch mismatch requires its expectation");

        let mut hit = wire.clone();
        let observed = hit.observed.as_mut().unwrap();
        observed.catalog = Some(0);
        observed.domains[0].epoch = Some(0);
        assert_eq!(epoch_mismatch_from_wire(&hit).unwrap_err().code(), rtdb_wire::status::Code::InvalidArgument);

        let mut unsaid = wire.clone();
        unsaid.observed.as_mut().unwrap().catalog = None;
        assert_eq!(epoch_mismatch_from_wire(&unsaid).unwrap_err().code(), rtdb_wire::status::Code::InvalidArgument);

        let mut incomplete = wire.clone();
        incomplete.observed.as_mut().unwrap().domains[1].epoch = None;
        assert_eq!(epoch_mismatch_from_wire(&incomplete).unwrap_err().code(), rtdb_wire::status::Code::InvalidArgument);
        incomplete.expected.as_mut().unwrap().domains[1].epoch = None;
        assert_eq!(epoch_mismatch_from_wire(&incomplete).unwrap().mismatch.changed, mismatch.changed);

        let mut missing_erasure = wire.clone();
        missing_erasure.observed.as_mut().unwrap().erasure = None;
        assert_eq!(epoch_mismatch_from_wire(&missing_erasure).unwrap_err().code(), rtdb_wire::status::Code::InvalidArgument);

        let mut undated = wire.clone();
        undated.cut.as_mut().unwrap().time_micros = None;
        assert_eq!(epoch_mismatch_from_wire(&undated).unwrap_err().message(), "cut.time_micros is missing");

        let mut bad_cut = wire;
        bad_cut.cut = Some(proto::Cut {
            database_id: Bytes::from_static(&[1; 8]),
            position: Some(1),
            time_micros: Some(10),
        });
        assert_eq!(
            epoch_mismatch_from_wire(&bad_cut).unwrap_err().code(),
            rtdb_wire::status::Code::InvalidArgument
        );
    }
}
