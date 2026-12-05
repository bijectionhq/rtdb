#![cfg(feature = "pg-source")]

use std::{collections::BTreeMap, sync::Arc};

use prost::Message;
use rtdb_types::MemoryBudget;
use rtdb_types::source::CredentialRef;
use rtdb_types::source::SourceBinding;
use rtdb_unit_store::crypt::source_credentials::{SourceCredentials, SourceSecret};
use rtdb_format::postgres::proto::PostgresSourceConfig;
use rtdb_pg_source::PostgresCredential;
use rtdb_host::source_factories;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};

/// The key home's source credentials, as a map from name to entry.
struct Credentials(BTreeMap<String, SourceSecret>);

#[async_trait::async_trait]
impl SourceCredentials for Credentials {
    async fn dereference(&self, credential: &CredentialRef) -> Result<SourceSecret> {
        self.0.get(credential.key_home_name()).map(|secret| SourceSecret::new(secret.expose().to_vec()))
            .ok_or_else(|| Anomaly::incorrect("rtdb/source-credential", "The credential names no key-home entry"))
    }
}

fn settings(remote: Option<&str>) -> Vec<u8> {
    PostgresSourceConfig {
        remote: remote.map(str::to_owned),
        slot_name: Some("test_slot".into()),
        publication_name: Some("test_publication".into()),
        indexer: Some(prost_types::Any { type_url: rtdb_pg_source::DIRECT_MIRROR_TYPE.into(), value: Vec::new() }),
        ignore_tables: Vec::new(),
    }.encode_to_vec()
}

#[tokio::test]
async fn a_postgres_source_opens_with_its_key_home_credential_and_never_a_node_remote() {
    let upstream = PostgresCredential {
        hostname: "upstream.invalid".into(), port: 5432, database: "app".into(), username: "replicator".into(), password: "unused".into(),
    };
    let credentials: Arc<dyn SourceCredentials> = Arc::new(Credentials(BTreeMap::from([("upstream".into(), upstream.secret().unwrap())])));
    let memory = MemoryBudget::new(64 << 20);
    let sources = source_factories(&credentials, &memory, rtdb_host::process_runtime::process_clock());
    let kind = "xtdb.postgres.proto.PostgresSourceConfig";
    let factory = &sources[kind];
    let binding = |credential: &str| SourceBinding {
        owner: [1; 16], kind: kind.into(), credential: CredentialRef::new(credential).unwrap(), rewound: false, bound_at: 0,
        snapshot_until: None, settings: settings(None),
    };

    factory.validate(&settings(None)).unwrap();
    factory.open(&binding("upstream")).await.unwrap();

    let absent = factory.open(&binding("absent")).await.err().expect("a credential naming no key-home entry opens nothing");
    assert_eq!((absent.code.as_str(), absent.category), ("rtdb/source-credential", AnomalyCategory::Incorrect));

    let aliased = factory.validate(&settings(Some("upstream"))).unwrap_err();
    assert_eq!(aliased.code, "xtdb.postgres/invalid-config", "settings naming a node remote are refused");
}
