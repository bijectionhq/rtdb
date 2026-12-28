use std::collections::BTreeSet;

use rtdb_conformance::{HostedCase, RefusalKind, vectors};
use crate::{adapter::Adapter, refusal::refusal_catalogue};
use rtdb_client_api::submit::Refusal;
use rtdb_value::timestamp::Timestamp;

#[test]
fn every_advertised_typed_feature_has_a_conformance_case() {
    assert_eq!(HostedCase::UnwitnessedRead.features(), &[rtdb_typed_model::read::UNWITNESSED_READ_FEATURE]);
    assert_eq!(HostedCase::Join.features(), &[rtdb_client_api::query::join_read::JOIN_FEATURE]);
    let manifest: serde_json::Value =
        serde_json::from_str(include_str!("../../../../release/capabilities.json")).unwrap();
    let advertised: BTreeSet<_> = manifest["features"]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| value.as_str().expect("feature names are strings"))
        .filter(|name| name.starts_with("typed."))
        .collect();
    let vectors = vectors::<Adapter>(Timestamp(10_000_000));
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
        let cause = &example;
        if let Refusal::UnknownTable { table } | Refusal::IncompatibleDefinition { table, .. } =
            cause
        {
            assert_eq!(table.to_string(), "app.records");
        }
    }
}
