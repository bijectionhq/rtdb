//! The versions that a typed read or submit names: the caller's `expect_versions`, the versions that an answer observed and
//! the `VersionMismatch` refusal of an answer that does not hold (spec/read.allium, spec/transaction.allium).

use rtdb_adapter_api::typed::table_versions as wire;
use rtdb_domain::table_versions::{ObservedVersions, VersionExpectation, VersionMismatch};
use tonic::Status;

use crate::protocol::proto::{self, Reason};

/// The expectation that a request's `expect_versions` names.
/// It is refused InvalidRequest when it names nothing, no table in an entry, more than 256 tables, one table twice, or a
/// table that only the database writes.
pub fn expectation(value: Option<&proto::VersionExpectation>) -> Result<Option<VersionExpectation>, Status> {
    wire::expectation(value)
}

#[cfg(test)]
pub fn expectation_to_wire(expected: &VersionExpectation) -> proto::VersionExpectation {
    wire::expectation_to_wire(expected)
}

/// The versions `observed` for the entries of `expected`, in its order.
pub fn versions_to_wire(expected: &VersionExpectation, observed: &ObservedVersions) -> super::Outcome<proto::TableVersions> {
    wire::observed_to_wire(expected, observed).ok_or(Reason::Internal(proto::Empty {}))
}

/// The refusal of a read whose expectation `expected` met `mismatch` at `cut`.
pub fn mismatch_reason(
    expected: &VersionExpectation,
    mismatch: &VersionMismatch,
    cut: Option<proto::Cut>,
    history_truncated: bool,
) -> Reason {
    wire::version_mismatch_to_wire(expected, mismatch, cut, history_truncated)
        .map_or(Reason::Internal(proto::Empty {}), Reason::VersionMismatch)
}

#[cfg(test)]
mod tests {
    use rtdb_domain::table_versions::{TableVersions, VersionMask, VersionRefusal};
    use rtdb_storage_encoding::id::TableRef;

    use super::*;

    fn entry(name: &str, version: Option<u64>) -> proto::TableVersionExpectation {
        proto::TableVersionExpectation { table: Some(proto::Table { schema: "app".into(), name: name.into() }), version }
    }

    #[test]
    fn a_wire_expectation_round_trips_and_refuses_what_is_malformed() {
        let wire = proto::VersionExpectation {
            catalog: Some(3), erasure: None, tables: vec![entry("grants", Some(4)), entry("control", None)],
        };
        let expected = expectation(Some(&wire)).unwrap().unwrap();
        assert_eq!(expectation_to_wire(&expected), wire);
        assert_eq!(expectation(None).unwrap(), None);
        for bad in [
            proto::VersionExpectation::default(),
            proto::VersionExpectation { tables: vec![entry("grants", Some(0)), entry("grants", Some(1))], ..Default::default() },
            proto::VersionExpectation { tables: vec![entry("", Some(0))], ..Default::default() },
        ] {
            assert_eq!(expectation(Some(&bad)).unwrap_err().code(), tonic::Code::InvalidArgument);
        }
    }

    #[test]
    fn a_mismatch_names_the_expectation_the_observed_versions_and_exactly_the_changed_entries() {
        let observed = TableVersions::default().advanced(&VersionMask::CATALOG_ONLY
            .union(&VersionMask::table(TableRef::new("app", "grants"))));
        let expected = expectation(Some(&proto::VersionExpectation {
            catalog: Some(0), erasure: Some(0), tables: vec![entry("grants", Some(0)), entry("notes", Some(0))],
        })).unwrap().unwrap();
        let Err(VersionRefusal::Mismatch(mismatch)) = observed.check(&expected, true) else { panic!("a version mismatch") };
        let cut = proto::Cut { database_id: bytes::Bytes::from_static(&[1; 16]), position: Some(5), time_micros: Some(100) };
        let Reason::VersionMismatch(refusal) = mismatch_reason(&expected, &mismatch, Some(cut.clone()), false) else { panic!("a version mismatch") };
        assert_eq!(refusal.expected, Some(expectation_to_wire(&expected)));
        assert_eq!(refusal.observed.as_ref().unwrap().tables.iter().map(|table| table.version).collect::<Vec<_>>(), vec![Some(1), Some(0)]);
        assert_eq!(
            wire::version_mismatch_from_wire(&refusal).unwrap().mismatch.changed,
            rtdb_domain::table_versions::VersionChange { catalog: true, erasure: false, tables: vec![0] },
        );
        assert_eq!(refusal.cut, Some(cut));
        assert_eq!(refusal.history_truncated, Some(false));
        let mut malformed = mismatch;
        malformed.observed.tables.push(0);
        assert!(matches!(versions_to_wire(&expected, &malformed.observed), Err(Reason::Internal(_))));
        assert!(matches!(mismatch_reason(&expected, &malformed, None, false), Reason::Internal(_)));
    }
}
