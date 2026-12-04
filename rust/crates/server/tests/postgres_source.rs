#![cfg(feature = "pg-source")]

use std::{collections::BTreeMap, sync::Arc};

use rtdb_columnar::MemoryBudget;
use rtdb_db::{CredentialRef, SourceBinding};
use rtdb_format::config::decode_database_yaml;
use rtdb_server::{config::NodeConfiguration, source_factories};
use rtdb_types::AnomalyCategory;
use serde_json::Value;

#[tokio::test]
async fn postgres_source_distinguishes_missing_aliases_from_other_remote_types() {
    let config = NodeConfiguration::from_yaml_with_environment(
        r#"
logClusters:
  broker: !Kafka
    bootstrapServers: broker.invalid:9092
remotes:
  objects: !S3
    accessKey: unused
    secretKey: unused
  blobs: !AzureBlob
    storageAccountKey: unused
  upstream: !Postgres
    hostname: upstream.invalid
    database: app
    username: replicator
    password: unused
"#,
        &|_| None,
        false,
    ).unwrap();
    let memory = MemoryBudget::new(64 << 20);
    let sources = source_factories(&config, &Arc::clone(&memory)).unwrap();
    let kind = "xtdb.postgres.proto.PostgresSourceConfig";
    let factory = &sources[kind];
    let source = |alias: &str| SourceBinding {
        owner: [1; 16], kind: kind.into(), credential: CredentialRef::new(alias).unwrap(), rewound: false, bound_at: 0,
        snapshot_until: None,
        settings: decode_database_yaml(&format!(
            "externalSource: !Postgres\n  remote: {alias}\n  slotName: test_slot\n  publicationName: test_publication\n  indexer: !DirectMirror {{}}",
        )).unwrap().external_source.unwrap().value,
    };

    let postgres = source("upstream");
    factory.validate(&postgres.settings).unwrap();
    factory.open(&postgres).await.unwrap();

    for (alias, actual_type) in [
        ("absent", None),
        ("broker", Some("KafkaCluster")),
        ("objects", Some("S3Remote")),
        ("blobs", Some("AzureRemote")),
    ] {
        let source = source(alias);
        let validation_error = factory.validate(&source.settings).unwrap_err();
        let opening_error = factory.open(&source).await.err().expect("opening the source unexpectedly succeeded");
        assert_eq!(opening_error, validation_error);
        assert_eq!(validation_error.category, AnomalyCategory::Incorrect);

        let mut context = BTreeMap::from([("alias".into(), Value::from(alias))]);
        let (code, message) = match actual_type {
            Some(actual_type) => {
                context.insert("actualType".into(), Value::from(actual_type));
                ("xtdb.postgres/wrong-remote-type", format!("remote '{alias}' is a {actual_type}, expected a !Postgres remote"))
            }
            None => (
                "xtdb.postgres/missing-remote",
                format!("no remote configured with alias '{alias}' — add a '!Postgres' entry under 'remotes:' in node config"),
            ),
        };
        assert_eq!(validation_error.code, code);
        assert_eq!(validation_error.message.as_deref(), Some(message.as_str()));
        assert_eq!(validation_error.context, context);
    }
}
