use std::collections::BTreeSet;

use rtdb_conformance::{HostedCase, Memory, RefusalKind, Reopen, standalone_exclusion, refusal_catalogue, run, vectors};
use rtdb_typed::submit::Refusal;
use rtdb_value::timestamp::Timestamp;

#[tokio::test]
async fn memory_database() {
    for vector in vectors(Timestamp(10_000_000)) {
        run(&mut Memory::isolated(), &vector)
            .await
            .unwrap_or_else(|error| panic!("{}: {error}", vector.name));
    }
}

#[tokio::test]
async fn standalone_recovers_the_shared_contract_between_operations() {
    for schedule in [Reopen::Wal, Reopen::Checkpoint] {
        let mut exercised = 0;
        for vector in vectors(Timestamp(10_000_000)) {
            if let Some(reason) = standalone_exclusion(&vector) {
                eprintln!("{} excluded from {schedule:?}: {reason}", vector.name);
                continue;
            }
            run(&mut Memory::reopening(schedule).unwrap(), &vector).await
                .unwrap_or_else(|error| panic!("{} {schedule:?}: {error}", vector.name));
            if !vector.setup.is_empty() || vector.operation.iter()
                .any(|step| !matches!(&step.operation, rtdb_conformance::Operation::Evolution { .. }))
            {
                exercised += 1;
            }
        }
        assert!(exercised > 0);
    }
}

#[test]
fn every_advertised_typed_feature_has_a_conformance_case() {
    assert_eq!(HostedCase::UnwitnessedRead.features(), &[rtdb_typed::read::UNWITNESSED_READ_FEATURE]);
    assert_eq!(HostedCase::Join.features(), &[rtdb_typed::query::join_read::JOIN_FEATURE]);
    let manifest: serde_json::Value =
        serde_json::from_str(include_str!("../../../release/capabilities.json")).unwrap();
    let advertised: BTreeSet<_> = manifest["features"]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| value.as_str().expect("feature names are strings"))
        .filter(|name| name.starts_with("typed."))
        .collect();
    let vectors = vectors(Timestamp(10_000_000));
    let exercised: BTreeSet<_> = vectors
        .iter()
        .flat_map(|vector| vector.features.iter().copied())
        .chain(HostedCase::ALL.into_iter().flat_map(HostedCase::features).copied())
        .collect();
    assert!(!advertised.is_empty());
    assert_eq!(exercised, advertised);
}

#[test]
fn refusal_catalogue_carries_one_example_per_kind_and_names_both_tables() {
    let mut kinds = BTreeSet::new();
    for (expected, example) in refusal_catalogue() {
        assert_eq!(RefusalKind::from(&example), expected);
        assert!(kinds.insert(expected));
        let (_, cause) = example.site_and_cause();
        if let Refusal::UnknownTable { table } | Refusal::IncompatibleDefinition { table, .. } =
            cause
        {
            assert_eq!(table.to_string(), "app.records");
        }
    }
}
