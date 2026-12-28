//! Wire codecs between the versions of `rtdb_domain::table_versions` and their `rtdb.v1.tables` messages.

use bytes::Bytes;
use rtdb_typed_model::client_write::keeps_version;
use {
    rtdb_storage_encoding::coord::{Cut, TimedCut},
    rtdb_storage_encoding::id::TableRef,
    rtdb_value::timestamp::Timestamp,
    rtdb_domain::table_versions::{ObservedVersions, TableExpectation, VersionExpectation, VersionMismatch},
};
use rtdb_wire::status::Status;

use crate::{v1::tables as proto, status::{field_refused, invalid_request_status}, told::field::{Lack, Refused, present}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod frame_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod mismatch_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod table_versions_w41_step;
use table_versions_w41_step::{self as entry_step, EntryProblem};

/// A decoded wire [`proto::refusal::VersionMismatch`] refusal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedVersionMismatch {
    pub expected: VersionExpectation,
    pub mismatch: VersionMismatch,
    pub cut: Option<TimedCut>,
    pub history_truncated: bool,
}

fn named_table(wire: Option<&proto::Table>) -> Option<TableRef> {
    let wire = wire?;
    entry_step::is_named(wire.schema.len(), wire.name.len()).then(|| TableRef::new(wire.schema.as_str(), wire.name.as_str()))
}

/// Decodes a wire `VersionExpectation`. Refuses an empty one, an entry without a table, a table named twice, and a table that
/// only the database writes: such a table has no version, so an expected 0 would hold whatever its rows are.
pub fn expectation(wire: Option<&proto::VersionExpectation>) -> Result<Option<VersionExpectation>, Status> {
    let Some(wire) = wire else { return Ok(None) };
    let tables = wire
        .tables
        .iter()
        .map(|entry| {
            let table = named_table(entry.table.as_ref())
                .ok_or_else(|| invalid_request_status("an expectation of versions names each table by schema and name"))?;
            if !keeps_version(&table) {
                return Err(invalid_request_status("an expectation of versions names a table that only the database writes"));
            }
            Ok(TableExpectation { table, version: entry.version })
        })
        .collect::<Result<Vec<_>, Status>>()?;
    VersionExpectation::new(wire.catalog, wire.erasure, tables)
        .map(Some)
        .ok_or_else(|| invalid_request_status("an expectation of versions names at least one entry, at most 256 tables, and each table once"))
}

/// Encodes a [`VersionExpectation`] onto the wire.
pub fn expectation_to_wire(expected: &VersionExpectation) -> proto::VersionExpectation {
    proto::VersionExpectation {
        catalog: expected.catalog,
        erasure: expected.erasure,
        tables: expected
            .tables()
            .iter()
            .map(|entry| proto::TableVersionExpectation { table: Some(super::table_reference(&entry.table)), version: entry.version })
            .collect(),
    }
}

/// Encodes one observation per expected entry, refusing both short and overlong vectors.
pub fn observed_to_wire(expected: &VersionExpectation, observed: &ObservedVersions) -> Option<proto::TableVersions> {
    let (entries, observations) = frame_step::exact_frame(expected.tables(), &observed.tables)?;
    Some(proto::TableVersions {
        catalog: Some(observed.catalog),
        erasure: observed.erasure,
        tables: entries.iter()
            .zip(observations)
            .map(|(entry, version)| proto::TableVersion { table: Some(super::table_reference(&entry.table)), version: Some(*version) })
            .collect(),
    })
}

fn entry_refused(problem: EntryProblem) -> Status {
    match problem {
        EntryProblem::OtherTable => invalid_request_status("the observed versions must align with the expected tables"),
        EntryProblem::Unversioned => field_refused(Refused { field: "table_version.version", lack: Lack::Missing }),
    }
}

/// Decodes wire `TableVersions` aligned to `expected`, verifying the tables and their order.
pub fn observed_from_wire(
    expected: &VersionExpectation,
    wire: &proto::TableVersions,
) -> Result<ObservedVersions, Status> {
    let (entries, observations) = frame_step::exact_frame(expected.tables(), &wire.tables)
        .ok_or_else(|| invalid_request_status("the observed versions must match the number of the expected tables"))?;
    let mut tables = Vec::with_capacity(wire.tables.len());
    for (want, got) in entries.iter().zip(observations) {
        let aligned = named_table(got.table.as_ref()).as_ref() == Some(&want.table);
        tables.push(entry_step::observation(aligned, got.version).map_err(entry_refused)?);
    }
    let catalog = present("table_versions.catalog", wire.catalog).map_err(field_refused)?;
    Ok(ObservedVersions { catalog, erasure: wire.erasure, tables })
}

/// A recipient must be able to reconstruct the claimed changes from the transmitted evidence.
pub fn version_mismatch_to_wire(
    expected: &VersionExpectation,
    mismatch: &VersionMismatch,
    cut: Option<proto::Cut>,
    history_truncated: bool,
) -> Option<proto::refusal::VersionMismatch> {
    let changed = mismatch_step::changed(expected.changes(&mismatch.observed)).ok()?;
    if !mismatch_step::same_claim(&changed, &mismatch.changed) { return None; }
    let (expected, observed, cut, history_truncated) = mismatch_step::write_mismatch(
        expectation_to_wire(expected), observed_to_wire(expected, &mismatch.observed)?, cut, history_truncated,
    );
    Some(proto::refusal::VersionMismatch { expected, observed, cut, history_truncated })
}

/// Encodes a [`TimedCut`] onto a wire [`proto::Cut`].
pub fn cut_to_wire(cut: TimedCut) -> proto::Cut {
    let position = cut.basis.position();
    proto::Cut {
        database_id: Bytes::copy_from_slice(&cut.basis.database_id()),
        position: Some(position),
        time_micros: frame_step::write_cut_time(position, cut.system_time.0),
    }
}

/// Decodes a wire [`proto::Cut`] into a [`TimedCut`].
pub fn cut_from_wire(wire: &proto::Cut) -> Result<TimedCut, Status> {
    let cut = wire.told().map_err(field_refused)?;
    let system_time = frame_step::cut_time(cut.position, cut.time_micros).map(Timestamp).map_err(|problem| match problem {
        frame_step::TimeProblem::DatedGenesis => invalid_request_status("a genesis cut carries no timestamp"),
        frame_step::TimeProblem::UndatedCommit => field_refused(Refused { field: "cut.time_micros", lack: Lack::Missing }),
    })?;
    Ok(TimedCut { basis: Cut::new(cut.database, cut.position), system_time })
}

/// Decodes a wire [`proto::refusal::VersionMismatch`] refusal.
pub fn version_mismatch_from_wire(wire: &proto::refusal::VersionMismatch) -> Result<DecodedVersionMismatch, Status> {
    use mismatch_step::{ChangeProblem, InputProblem};

    let (expected, observed_wire) = mismatch_step::read_inputs(
        expectation(wire.expected.as_ref())?, wire.observed.as_ref(),
    ).map_err(|problem| match problem {
        InputProblem::MissingExpectation => invalid_request_status("a version mismatch requires its expectation"),
        InputProblem::MissingObservation => invalid_request_status("a version mismatch requires its observed versions"),
    })?;
    let observed = observed_from_wire(&expected, observed_wire)?;
    let changed = mismatch_step::changed(expected.changes(&observed)).map_err(|problem| match problem {
        ChangeProblem::Incomplete => invalid_request_status("a version mismatch requires every checked version"),
        ChangeProblem::Unchanged => invalid_request_status("a version mismatch must name at least one changed version"),
    })?;
    let cut = wire.cut.as_ref().map(cut_from_wire).transpose()?;
    Ok(DecodedVersionMismatch {
        expected,
        mismatch: VersionMismatch { observed, changed },
        cut,
        history_truncated: present("version_mismatch.history_truncated", wire.history_truncated).map_err(field_refused)?,
    })
}

#[cfg(test)]
mod tests {
    use rtdb_domain::table_versions::{TableVersions, VersionMask, VersionRefusal};

    use super::*;

    fn table(name: &str) -> proto::Table { proto::Table { schema: "app".into(), name: name.into() } }

    fn entry(name: &str, version: Option<u64>) -> proto::TableVersionExpectation {
        proto::TableVersionExpectation { table: Some(table(name)), version }
    }

    #[test]
    fn an_expectation_round_trips_and_rejects_malformed_inputs() {
        let wire = proto::VersionExpectation {
            catalog: Some(3),
            erasure: Some(1),
            tables: vec![
                entry("grants", Some(4)),
                entry("unwritten", Some(0)),
                entry("control", None),
                proto::TableVersionExpectation { table: Some(proto::Table { schema: "public".into(), name: "docs".into() }), version: Some(2) },
            ],
        };
        let decoded = expectation(Some(&wire)).unwrap().unwrap();
        assert_eq!(expectation_to_wire(&decoded), wire);
        assert_eq!(expectation(None).unwrap(), None);

        let of_tables = |tables| proto::VersionExpectation { tables, ..Default::default() };
        let of_own = |schema: &str, name: &str| of_tables(vec![proto::TableVersionExpectation {
            table: Some(proto::Table { schema: schema.into(), name: name.into() }), version: Some(0),
        }]);
        for malformed in [
            proto::VersionExpectation::default(),
            of_tables(vec![entry("grants", Some(0)), entry("grants", None)]),
            of_tables(vec![proto::TableVersionExpectation { table: None, version: Some(0) }]),
            of_tables(vec![entry("", Some(0))]),
            of_tables((0..=256).map(|at| entry(&format!("t{at}"), None)).collect()),
            of_own("rtdb", "receipts"), of_own("rtdb", "_tables"), of_own("rtdb", "bounds"), of_own("app", "grants$units"),
        ] {
            assert_eq!(expectation(Some(&malformed)).unwrap_err().code(), rtdb_wire::status::Code::InvalidArgument);
        }
    }

    #[test]
    fn the_observed_versions_round_trip() {
        let snapshot = TableVersions::default()
            .advanced(&VersionMask::CATALOG_ONLY)
            .advanced(&VersionMask::ERASURE_ONLY)
            .advanced(&VersionMask::table(TableRef::new("app", "grants")))
            .advanced(&VersionMask::table(TableRef::new("app", "control")));

        let expected = expectation(Some(&proto::VersionExpectation {
            catalog: Some(1),
            erasure: Some(1),
            tables: vec![entry("grants", Some(1)), entry("unwritten", Some(0)), entry("control", None)],
        }))
        .unwrap()
        .unwrap();
        let observed = snapshot.check(&expected, true).unwrap();
        let wire_observed = observed_to_wire(&expected, &observed).unwrap();
        let decoded_observed = observed_from_wire(&expected, &wire_observed).unwrap();
        assert_eq!(decoded_observed, observed);

        let mut extra = observed.clone();
        extra.tables.push(0);
        assert!(observed_to_wire(&expected, &extra).is_none());
        let mut missing = observed.clone();
        missing.tables.pop();
        assert!(observed_to_wire(&expected, &missing).is_none());
        let mut longer = wire_observed.clone();
        longer.tables.push(proto::TableVersion::default());
        assert!(observed_from_wire(&expected, &longer).is_err());

        let mut shorter = wire_observed.clone();
        shorter.tables.pop();
        assert!(observed_from_wire(&expected, &shorter).is_err());
        let mut substituted = wire_observed.clone();
        substituted.tables[2].table = Some(table("stops"));
        assert!(observed_from_wire(&expected, &substituted).is_err());
        let mut unsaid = wire_observed.clone();
        unsaid.tables[1].version = None;
        assert_eq!(observed_from_wire(&expected, &unsaid).unwrap_err().message(), "table_version.version is missing");

        let mut wrong_order = wire_observed.clone();
        wrong_order.tables.swap(0, 1);
        assert_eq!(
            observed_from_wire(&expected, &wrong_order).unwrap_err().code(),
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
    fn a_version_mismatch_round_trips_with_cut_and_history_truncated() {
        let snapshot = TableVersions::default().advanced(
            &VersionMask::CATALOG_ONLY.union(&VersionMask::table(TableRef::new("app", "grants"))),
        );
        let expected = expectation(Some(&proto::VersionExpectation {
            catalog: Some(0),
            erasure: Some(0),
            tables: vec![entry("grants", Some(0)), entry("control", Some(0))],
        }))
        .unwrap()
        .unwrap();
        let Err(VersionRefusal::Mismatch(mismatch)) = snapshot.check(&expected, true) else {
            panic!("expected a version mismatch");
        };
        let cut = TimedCut {
            basis: Cut::new([7u8; 16], 42),
            system_time: Timestamp(123_456),
        };
        let wire = version_mismatch_to_wire(&expected, &mismatch, Some(cut_to_wire(cut)), true).unwrap();
        let decoded = version_mismatch_from_wire(&wire).unwrap();
        assert_eq!(decoded.expected, expected);
        assert_eq!(decoded.mismatch, mismatch);
        assert_eq!(decoded.cut, Some(cut));
        assert!(decoded.history_truncated);

        let mut wrong = mismatch.clone();
        wrong.changed.tables[0] = 1;
        assert!(version_mismatch_to_wire(&expected, &wrong, None, false).is_none());
        wrong.changed.tables.clear();
        assert!(version_mismatch_to_wire(&expected, &wrong, None, false).is_none());
        let mut wrong = mismatch.clone();
        wrong.changed.catalog = false;
        assert!(version_mismatch_to_wire(&expected, &wrong, None, false).is_none());
        let mut incomplete = mismatch.clone();
        incomplete.observed.erasure = None;
        assert!(version_mismatch_to_wire(&expected, &incomplete, None, false).is_none());
        let mut short = version_mismatch_to_wire(&expected, &mismatch, None, false).unwrap();
        assert_eq!(short.history_truncated, Some(false));
        let decoded = version_mismatch_from_wire(&short).unwrap();
        assert_eq!(decoded.cut, None);
        assert!(!decoded.history_truncated);
        short.history_truncated = None;
        assert_eq!(version_mismatch_from_wire(&short).unwrap_err().message(), "version_mismatch.history_truncated is missing");
        short.observed = None;
        assert_eq!(version_mismatch_from_wire(&short).unwrap_err().message(), "a version mismatch requires its observed versions");
        short.expected = None;
        assert_eq!(version_mismatch_from_wire(&short).unwrap_err().message(), "a version mismatch requires its expectation");

        let mut hit = wire.clone();
        let observed = hit.observed.as_mut().unwrap();
        observed.catalog = Some(0);
        observed.tables[0].version = Some(0);
        assert_eq!(version_mismatch_from_wire(&hit).unwrap_err().code(), rtdb_wire::status::Code::InvalidArgument);

        let mut unsaid = wire.clone();
        unsaid.observed.as_mut().unwrap().catalog = None;
        assert_eq!(version_mismatch_from_wire(&unsaid).unwrap_err().code(), rtdb_wire::status::Code::InvalidArgument);

        let mut incomplete = wire.clone();
        incomplete.observed.as_mut().unwrap().tables[1].version = None;
        assert_eq!(version_mismatch_from_wire(&incomplete).unwrap_err().code(), rtdb_wire::status::Code::InvalidArgument);

        let mut missing_erasure = wire.clone();
        missing_erasure.observed.as_mut().unwrap().erasure = None;
        assert_eq!(version_mismatch_from_wire(&missing_erasure).unwrap_err().code(), rtdb_wire::status::Code::InvalidArgument);

        let mut undated = wire.clone();
        undated.cut.as_mut().unwrap().time_micros = None;
        assert_eq!(version_mismatch_from_wire(&undated).unwrap_err().message(), "cut.time_micros is missing");

        let mut bad_cut = wire;
        bad_cut.cut = Some(proto::Cut {
            database_id: Bytes::from_static(&[1; 8]),
            position: Some(1),
            time_micros: Some(10),
        });
        assert_eq!(
            version_mismatch_from_wire(&bad_cut).unwrap_err().code(),
            rtdb_wire::status::Code::InvalidArgument
        );
    }
}
