#![cfg(feature = "source-postgres")]

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

use rtdb_host::source_kinds;
use rtdb_keys::secret_vault::{Secret, SecretVault};
use rtdb_outbound::{NonZeroTimeout, TransportSecurity};
use rtdb_source::PgCredential;
use rtdb_source_postgres::PgSourceSettings;
use rtdb_source_state::{CredentialRef, MapperSpec, SourceKindId};
use rtdb_tx::ingest::SourceRuntime;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
const SOURCE_CREDENTIAL: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb/source-credential", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid));

/// The key home's source credentials, as a map from name to entry.
struct Credentials(BTreeMap<String, Secret>);

#[async_trait::async_trait]
impl SecretVault for Credentials {
    async fn dereference(&self, credential: &str) -> Result<Secret> {
        self.0
            .get(credential)
            .map(|secret| Secret::new(secret.expose().to_vec()))
            .ok_or_else(|| {
                Anomaly::from_code(SOURCE_CREDENTIAL, "The credential names no key-home entry")
            })
    }
}

#[tokio::test]
async fn postgres_source_runtime_validates_secret_free_settings_and_refuses_unknown_fields() {
    let timeout = NonZeroTimeout::new(Duration::from_secs(5)).unwrap();
    let upstream = PgCredential {
        host: "upstream.invalid".into(),
        port: 5432,
        database: "app".into(),
        user: "replicator".into(),
        password: None,
        transport: TransportSecurity::Plaintext,
        connect_timeout: timeout,
        statement_timeout: timeout,
    };
    let encoded_cred = Secret::new(serde_json::to_vec(&upstream).unwrap());
    let credentials: Arc<dyn SecretVault> =
        Arc::new(Credentials(BTreeMap::from([("upstream".into(), encoded_cred)])));
    let effects = rtdb_effects::system::effects();
    let runtime = source_kinds(&credentials, &effects, rtdb_outbound::EgressPolicy::default(),
        Arc::new(rtdb_net::TcpNetwork::new(Arc::clone(effects.monotonic()))));

    let settings = PgSourceSettings {
        publication: "test_publication".into(),
        ignore_tables: BTreeSet::new(),
        snapshot_batch_size: 1024,
    };
    let settings_bytes = serde_json::to_vec(&settings).unwrap();
    runtime
        .validate(SourceKindId::Postgres, &settings_bytes, &MapperSpec::mirror(vec![]))
        .unwrap();

    // Unknown fields (such as legacy `remote` or `slotName`) are refused by deny_unknown_fields.
    let bad = br#"{"publication":"p","remote":"upstream"}"#;
    let err = runtime
        .validate(SourceKindId::Postgres, bad, &MapperSpec::mirror(vec![]))
        .unwrap_err();
    assert_eq!(err.category(), AnomalyCategory::Incorrect);

    let cred_ref = CredentialRef::new("upstream").unwrap();
    assert_eq!(cred_ref.key_home_name(), "upstream");
}
