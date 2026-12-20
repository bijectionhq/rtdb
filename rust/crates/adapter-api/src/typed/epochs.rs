//! Wire codecs between `rtdb_value::epochs` structural epoch types and `rtdb.data.v1` protobuf messages.

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use rtdb_value::{
    coord::{Cut, TimedCut},
    domain::{DOMAIN_BUCKETS, DomainBucket, DomainName},
    epochs::{
        DomainEpoch, DomainExpectation, EpochChange, EpochExpectation, EpochMismatch, ObservedEpochs,
        StructuralEpochs,
    },
    timestamp::Timestamp,
};
use tonic::Status;

use crate::{data::v1 as proto, status::invalid_request_status};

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
            let bucket = entry
                .bucket
                .map(|bucket| {
                    DomainBucket::new(bucket)
                        .ok_or_else(|| invalid_request_status("an epoch expectation names domain buckets below 64"))
                })
                .transpose()?;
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
                bucket: entry.bucket.map(|bucket| bucket.index() as u32),
                epoch: entry.epoch,
            })
            .collect(),
    }
}

/// Encodes [`ObservedEpochs`] aligned to the entries of `expected`, in its order.
pub fn observed_epochs_to_wire(expected: &EpochExpectation, observed: &ObservedEpochs) -> proto::StructuralEpochs {
    proto::StructuralEpochs {
        catalog: observed.catalog,
        erasure: observed.erasure,
        domains: expected
            .domains()
            .iter()
            .zip(&observed.domains)
            .map(|(entry, epoch)| proto::DomainEpoch {
                domain: entry.domain.to_string(),
                bucket: entry.bucket.map(|bucket| bucket.index() as u32),
                epoch: *epoch,
            })
            .collect(),
    }
}

/// Decodes wire `StructuralEpochs` aligned to `expected`, verifying domain names, buckets, and ordering.
pub fn observed_epochs_from_wire(
    expected: &EpochExpectation,
    wire: &proto::StructuralEpochs,
) -> Result<ObservedEpochs, Status> {
    if wire.domains.len() != expected.domains().len() {
        return Err(invalid_request_status("observed structural epochs must match the expected domain count"));
    }
    let mut domains = Vec::with_capacity(wire.domains.len());
    for (want, got) in expected.domains().iter().zip(&wire.domains) {
        let domain = DomainName::new(got.domain.clone())
            .map_err(|_| invalid_request_status("observed structural epochs name a malformed dependency domain"))?;
        let bucket = got
            .bucket
            .map(|bucket| {
                DomainBucket::new(bucket)
                    .ok_or_else(|| invalid_request_status("observed structural epochs name domain buckets below 64"))
            })
            .transpose()?;
        if domain != want.domain || bucket != want.bucket {
            return Err(invalid_request_status("observed structural epochs must align with the expected domains"));
        }
        domains.push(got.epoch);
    }
    Ok(ObservedEpochs { catalog: wire.catalog, erasure: wire.erasure, domains })
}

/// Encodes a full [`StructuralEpochs`] snapshot onto the wire.
/// Whole domains emit one entry with `bucket: None`; partitioned domains emit all 64 bucket entries in index order.
pub fn structural_epochs_to_wire(epochs: &StructuralEpochs, complete_erasure: bool) -> proto::StructuralEpochs {
    let mut domains = Vec::new();
    for (name, epoch) in epochs.domains() {
        match epoch {
            DomainEpoch::Whole(value) => {
                domains.push(proto::DomainEpoch {
                    domain: name.to_string(),
                    bucket: None,
                    epoch: Some(*value),
                });
            }
            DomainEpoch::Partitioned(buckets) => {
                for (index, value) in buckets.iter().enumerate() {
                    domains.push(proto::DomainEpoch {
                        domain: name.to_string(),
                        bucket: Some(index as u32),
                        epoch: Some(*value),
                    });
                }
            }
        }
    }
    proto::StructuralEpochs {
        catalog: epochs.catalog,
        erasure: complete_erasure.then_some(epochs.erasure),
        domains,
    }
}

/// Decodes a complete wire `StructuralEpochs` snapshot into [`StructuralEpochs`].
/// Every declared entry must carry an epoch; partitioned domains must provide all 64 distinct buckets.
pub fn structural_epochs_from_wire(wire: &proto::StructuralEpochs) -> Result<StructuralEpochs, Status> {
    let erasure = wire.erasure.unwrap_or(0);
    enum Builder {
        Whole(u64),
        Partitioned { buckets: Box<[u64; DOMAIN_BUCKETS]>, seen: u64 },
    }
    let mut builders: BTreeMap<DomainName, Builder> = BTreeMap::new();
    for entry in &wire.domains {
        let domain = DomainName::new(entry.domain.clone())
            .map_err(|_| invalid_request_status("structural epochs name a malformed dependency domain"))?;
        let epoch = entry
            .epoch
            .ok_or_else(|| invalid_request_status("a structural epochs snapshot requires every domain epoch"))?;
        match entry.bucket {
            None => {
                if builders.insert(domain, Builder::Whole(epoch)).is_some() {
                    return Err(invalid_request_status("structural epochs name each whole domain once"));
                }
            }
            Some(raw_bucket) => {
                let bucket = DomainBucket::new(raw_bucket)
                    .ok_or_else(|| invalid_request_status("structural epochs name domain buckets below 64"))?;
                let bit = 1u64 << bucket.index();
                match builders.entry(domain) {
                    std::collections::btree_map::Entry::Vacant(slot) => {
                        let mut buckets = Box::new([0u64; DOMAIN_BUCKETS]);
                        buckets[bucket.index()] = epoch;
                        slot.insert(Builder::Partitioned { buckets, seen: bit });
                    }
                    std::collections::btree_map::Entry::Occupied(mut slot) => match slot.get_mut() {
                        Builder::Whole(_) => {
                            return Err(invalid_request_status("structural epochs mix whole and partitioned entries for one domain"));
                        }
                        Builder::Partitioned { buckets, seen } => {
                            if (*seen & bit) != 0 {
                                return Err(invalid_request_status("structural epochs name each domain bucket once"));
                            }
                            buckets[bucket.index()] = epoch;
                            *seen |= bit;
                        }
                    },
                }
            }
        }
    }
    let mut domains = BTreeMap::new();
    for (name, builder) in builders {
        match builder {
            Builder::Whole(value) => {
                domains.insert(name, DomainEpoch::Whole(value));
            }
            Builder::Partitioned { buckets, seen } => {
                if seen != u64::MAX {
                    return Err(invalid_request_status("a partitioned structural epoch snapshot must include all 64 buckets"));
                }
                domains.insert(name, DomainEpoch::Partitioned(buckets));
            }
        }
    }
    Ok(StructuralEpochs::new(wire.catalog, erasure, domains))
}

/// Encodes an [`EpochMismatch`] refusal onto the wire, including the evaluated cut and history truncation flag.
pub fn epoch_mismatch_to_wire(
    expected: &EpochExpectation,
    mismatch: &EpochMismatch,
    cut: Option<proto::Cut>,
    history_truncated: bool,
) -> proto::refusal::EpochMismatch {
    proto::refusal::EpochMismatch {
        expected: Some(expectation_to_wire(expected)),
        observed: Some(observed_epochs_to_wire(expected, &mismatch.observed)),
        changed: Some(proto::EpochMask {
            catalog: mismatch.changed.catalog,
            erasure: mismatch.changed.erasure,
            domains: mismatch.changed.domains.clone(),
        }),
        cut,
        history_truncated,
    }
}

/// Encodes a [`TimedCut`] onto a wire [`proto::Cut`].
pub fn cut_to_wire(cut: TimedCut) -> proto::Cut {
    let position = cut.basis.position();
    proto::Cut {
        database_id: Bytes::copy_from_slice(&cut.basis.database_id()),
        position,
        time_micros: (position > 0).then_some(cut.system_time.0),
    }
}

/// Decodes a wire [`proto::Cut`] into a [`TimedCut`].
pub fn cut_from_wire(wire: &proto::Cut) -> Result<TimedCut, Status> {
    let database_id: [u8; 16] = wire
        .database_id
        .as_ref()
        .try_into()
        .map_err(|_| invalid_request_status("a cut database id holds 16 bytes"))?;
    if wire.position == 0 && wire.time_micros.is_some() {
        return Err(invalid_request_status("a genesis cut carries no timestamp"));
    }
    let system_time = Timestamp(wire.time_micros.unwrap_or(0));
    Ok(TimedCut { basis: Cut::new(database_id, wire.position), system_time })
}

/// Decodes a wire [`proto::refusal::EpochMismatch`] refusal.
pub fn epoch_mismatch_from_wire(wire: &proto::refusal::EpochMismatch) -> Result<DecodedEpochMismatch, Status> {
    let expected = expectation(wire.expected.as_ref())?
        .ok_or_else(|| invalid_request_status("an epoch mismatch requires its expectation"))?;
    let observed_wire = wire
        .observed
        .as_ref()
        .ok_or_else(|| invalid_request_status("an epoch mismatch requires its observed epochs"))?;
    let observed = observed_epochs_from_wire(&expected, observed_wire)?;
    let changed_wire = wire
        .changed
        .as_ref()
        .ok_or_else(|| invalid_request_status("an epoch mismatch requires its changed mask"))?;
    let mut seen_domains = BTreeSet::new();
    for &index in &changed_wire.domains {
        if (index as usize) >= expected.domains().len() {
            return Err(invalid_request_status("an epoch mismatch changed index exceeds the expected domain count"));
        }
        if !seen_domains.insert(index) {
            return Err(invalid_request_status("an epoch mismatch names each changed domain index once"));
        }
    }
    let changed = EpochChange {
        catalog: changed_wire.catalog,
        erasure: changed_wire.erasure,
        domains: changed_wire.domains.clone(),
    };
    if changed.is_empty() {
        return Err(invalid_request_status("an epoch mismatch must name at least one changed epoch"));
    }
    let cut = wire.cut.as_ref().map(cut_from_wire).transpose()?;
    Ok(DecodedEpochMismatch {
        expected,
        mismatch: EpochMismatch { observed, changed },
        cut,
        history_truncated: wire.history_truncated,
    })
}

#[cfg(test)]
mod tests {
    use rtdb_value::epochs::{DomainAdvance, EpochRefusal, StructuralMask};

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
            assert_eq!(expectation(Some(&malformed)).unwrap_err().code(), tonic::Code::InvalidArgument);
        }
    }

    #[test]
    fn observed_and_structural_epochs_round_trip() {
        let bucket = DomainBucket::new(11).unwrap();
        let grants = DomainName::new("grants").unwrap();
        let control = DomainName::new("control").unwrap();
        let snapshot = StructuralEpochs::default()
            .advanced(&StructuralMask::CATALOG_ONLY)
            .advanced(&StructuralMask::ERASURE_ONLY)
            .advanced(&StructuralMask::domain(grants, DomainAdvance::bucket(bucket)))
            .advanced(&StructuralMask::domain(control, DomainAdvance::Whole));

        let wire_full = structural_epochs_to_wire(&snapshot, true);
        let decoded_full = structural_epochs_from_wire(&wire_full).unwrap();
        assert_eq!(decoded_full, snapshot);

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
        let wire_observed = observed_epochs_to_wire(&expected, &observed);
        let decoded_observed = observed_epochs_from_wire(&expected, &wire_observed).unwrap();
        assert_eq!(decoded_observed, observed);

        let mut wrong_order = wire_observed.clone();
        wrong_order.domains.swap(0, 1);
        assert_eq!(
            observed_epochs_from_wire(&expected, &wrong_order).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );

        let mut incomplete_partitioned = wire_full.clone();
        incomplete_partitioned.domains.pop();
        assert_eq!(
            structural_epochs_from_wire(&incomplete_partitioned).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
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
        let wire = epoch_mismatch_to_wire(&expected, &mismatch, Some(cut_to_wire(cut)), true);
        let decoded = epoch_mismatch_from_wire(&wire).unwrap();
        assert_eq!(decoded.expected, expected);
        assert_eq!(decoded.mismatch, mismatch);
        assert_eq!(decoded.cut, Some(cut));
        assert!(decoded.history_truncated);

        let mut empty_changed = wire.clone();
        empty_changed.changed = Some(proto::EpochMask::default());
        assert_eq!(
            epoch_mismatch_from_wire(&empty_changed).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );

        let mut oob_domain = wire.clone();
        oob_domain.changed = Some(proto::EpochMask { catalog: false, erasure: false, domains: vec![99] });
        assert_eq!(
            epoch_mismatch_from_wire(&oob_domain).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );

        let mut bad_cut = wire;
        bad_cut.cut = Some(proto::Cut {
            database_id: Bytes::from_static(&[1; 8]),
            position: 1,
            time_micros: Some(10),
        });
        assert_eq!(
            epoch_mismatch_from_wire(&bad_cut).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }
}
