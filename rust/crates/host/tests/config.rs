use rtdb_trust::rights::{Right, RightSet};
use std::time::Duration;
use rtdb_auth::{AuthConfig, Method};
use chrono::TimeDelta;
use rtdb_host::config::{KeyVaultSettings, NodeConfiguration, RemoteConfig, parse_duration, parse_signed_duration};

fn decode(yaml: &str) -> rtdb_value::error::Result<NodeConfiguration> { NodeConfiguration::from_yaml_with_environment(yaml, &|_| None, false, std::time::UNIX_EPOCH) }

#[test]
fn managed_workload_oidc_tag_is_refused() {
    let yaml = r#"
authn: !ManagedWorkloadOidc
  create:
    issuerUrl: https://create.example.invalid/
    issuerCaCertificate: create fixture CA
    audience: create-cell
    clientIdPrefix: create-
"#;
    assert!(decode(yaml).is_err());
}

#[test]
fn a_configuration_without_authn_disables_login_without_a_password_and_takes_rtdb_password() {
    let yaml = "{}";
    let config = NodeConfiguration::from_yaml_with_environment(yaml, &|_| None, false, std::time::UNIX_EPOCH).unwrap();
    assert!(matches!(config.auth, AuthConfig::Disabled));
    let config = NodeConfiguration::from_yaml_with_environment(yaml, &|name| (name == "RTDB_PASSWORD").then(|| "from-env".into()), false, std::time::UNIX_EPOCH).unwrap();
    let AuthConfig::SingleRootUser { password } = config.auth else { panic!("RTDB_PASSWORD sets the root password") };
    assert_eq!(password.expose(), "from-env");
}

#[test]
fn engine_refuses_probe_and_retired_healthz_even_when_null() {
    for yaml in ["healthz: {port: 8080}", "healthz: null", "probe: '[::1]:8080'", "probe: null"] {
        assert!(decode(yaml).is_err(), "{yaml}");
        assert!(NodeConfiguration::from_yaml_with_environment(yaml, &|_| None, true, std::time::UNIX_EPOCH).is_err(), "{yaml}");
    }
}

#[test]
fn configured_control_is_independent_of_data_rights_and_requires_all_labels() {
    let yaml = |labels: &str| format!(r#"
authn: !UserList
  users: {{operator: {{incarnation: 00000000-0000-0000-0000-000000000001, password: !Argon2id encoded}}}}
  rules: []
  grants:
    operator:
      orders: {{access: DENY, control: true, labels: {labels}}}
"#);
    let AuthConfig::UserList { grants, .. } = decode(&yaml("{all: true}")).unwrap().auth else {
        panic!("expected configured account grants");
    };
    assert_eq!(grants["operator"]["orders"], rtdb_auth::PolicyGrant::rights(RightSet::NONE).with_control().unwrap());
    assert!(decode(&yaml("{read: [public]}")).is_err());
}

#[test]
fn single_root_config_requires_a_password_or_explicit_local_opt_in() {
    for fields in ["{}", "{password: null}", "{password: ''}", "{insecureLocal: false}", "{insecureLocal: true, password: secret}"] {
        assert!(decode(&format!("authn: !SingleRootUser {fields}")).is_err(), "{fields}");
    }
    let config = decode("authn: !SingleRootUser {insecureLocal: true}").unwrap();
    assert!(matches!(config.auth, AuthConfig::InsecureLocalRoot));
}

#[test]
fn embedded_node_defaults_are_the_server_defaults() {
    let config = decode("{}").unwrap();
    assert_eq!(config.indexer.flush_duration, Duration::from_secs(15 * 60));
    assert_eq!(config.compactor.threads, rtdb_host::config::default_compaction_threads(|_| None));
}

#[test]
fn startup_defaults_match_the_pinned_factories() {
    let config = decode("{}").unwrap();
    assert_eq!(config.pgwire.unwrap().connections, 42);
    let grpc = config.grpc.unwrap();
    assert_eq!(grpc.flight_sql.unwrap().transaction_idle_timeout, Duration::from_secs(1800));
    assert_eq!(config.indexer.log_limit, 64);
    assert_eq!(config.indexer.page_limit, 1024);
    assert_eq!(config.indexer.flush_duration, Duration::from_secs(900));
    assert_eq!(config.memory_cache.maximum_ratio, 0.5);
    assert!(config.disk_cache.is_none());
    assert!(matches!(config.auth, AuthConfig::Disabled));
}

#[test]
fn a_typed_read_ends_after_five_minutes_by_default_and_always_has_a_limit() {
    assert_eq!(decode("{}").unwrap().grpc.unwrap().typed_read_time, Duration::from_secs(300));
    assert_eq!(decode("typedReadTimeout: PT30M").unwrap().grpc.unwrap().typed_read_time, Duration::from_secs(1800));
    assert!(decode("typedReadTimeout: PT0S").is_err());
    assert!(decode("typedReadTimeout: -PT1M").is_err());
}

#[test]
fn paging_page_token_ttl_defaults_to_fifteen_minutes_and_must_be_positive() {
    assert_eq!(decode("{}").unwrap().grpc.unwrap().page_token_ttl, Duration::from_secs(900));
    assert_eq!(decode("paging: {pageTokenTtl: PT2M30S}").unwrap().grpc.unwrap().page_token_ttl, Duration::from_secs(150));
    assert!(decode("paging: {pageTokenTtl: PT0S}").is_err());
    assert!(decode("paging: {pageTokenTtl: -PT1M}").is_err());
    assert!(decode("flightSql: {pageTokenTtl: PT2M30S}").is_err(), "the page token lifetime is every gRPC service's");
}

#[test]
fn flight_sql_mounts_beside_the_grpc_services_unless_it_is_null() {
    let grpc = decode("flightSql: null").unwrap().grpc.unwrap();
    assert!(grpc.flight_sql.is_none());
    let mounted = decode("flightSql: {sessionIdleTimeout: PT1M}").unwrap().grpc.unwrap().flight_sql.unwrap();
    assert_eq!(mounted.session_idle_timeout, Duration::from_secs(60));
    assert!(decode("flightSql: {port: 0}").is_err(), "the engine binds no socket");
}

#[test]
fn the_engine_names_no_client_socket() {
    for yaml in ["server: {port: 5432}", "server: null", "grpc: {port: 3000}", "grpc: null", "pgwire: {port: 5432}", "pgwire: {numThreads: 4}"] {
        assert!(decode(yaml).is_err(), "{yaml}");
    }
    assert_eq!(decode("pgwire: {maxConnections: 4}").unwrap().pgwire.unwrap().connections, 4);
    assert!(decode("pgwire: {maxConnections: 0}").is_err());
}

#[test]
fn the_peer_cache_is_on_with_a_tight_timeout_unless_configured() {
    let defaults = decode("{}").unwrap().peer_cache;
    assert!(defaults.enabled);
    assert_eq!(defaults.timeout, Duration::from_millis(50));
    let configured = decode("peerCache: {enabled: false, timeout: PT0.02S}").unwrap().peer_cache;
    assert!(!configured.enabled);
    assert_eq!(configured.timeout, Duration::from_millis(20));
    assert!(decode("peerCache: {timeout: PT0S}").is_err());
}

#[test]
fn retired_classic_checkpoint_options_are_removed() {
    let error = decode("multiCheckpoints: {deferred: true}").unwrap_err();
    assert!(error.message.as_deref().is_some_and(|message| message.contains("multiCheckpoints")));

    let environment = |name: &str| {
        assert_ne!(name, "RTDB_MULTI_DEFERRED_CHECKPOINTS");
        None
    };
    NodeConfiguration::from_yaml_with_environment("{}", &environment, false, std::time::UNIX_EPOCH).unwrap();
}

#[test]
fn retired_ordered_index_reference_setting_is_refused() {
    assert!(decode("orderedIndexArrowReferences: false").is_err());
}

#[test]
fn yaml_preserves_the_difference_between_omitted_and_configured_timezones() {
    let omitted = decode("{}").unwrap();
    assert_eq!(omitted.default_timezone, None);
    assert_eq!(omitted.node_options(1 << 20).unwrap().default_timezone, "Z");
    let utc = decode("defaultTz: UTC").unwrap();
    assert_eq!(utc.default_timezone.as_deref(), Some("UTC"));
    assert_eq!(utc.node_options(1 << 20).unwrap().default_timezone, "UTC");
    let paris = decode("defaultTz: Europe/Paris").unwrap();
    assert_eq!(paris.node_options(1 << 20).unwrap().default_timezone, "Europe/Paris");
}

#[test]
fn a_configured_statement_timeout_is_every_session_s_default_and_zero_disables_it() {
    assert_eq!(decode("{}").unwrap().node_options(1 << 20).unwrap().statement_timeout, None);
    let configured = decode("statementTimeout: PT5S").unwrap();
    assert_eq!(configured.statement_timeout, Some(Duration::from_secs(5)));
    assert_eq!(configured.node_options(1 << 20).unwrap().statement_timeout, Some(Duration::from_secs(5)));
    assert_eq!(decode("statementTimeout: PT0S").unwrap().statement_timeout, None);
    assert!(decode("statementTimeout: five seconds").is_err());
}

#[test]
fn a_configured_default_timezone_does_not_reach_the_pgwire_session_zone() {
    let environment = |name: &str| (name == "TZ").then(|| "Asia/Tokyo".to_owned());
    let config = NodeConfiguration::from_yaml_with_environment("defaultTz: Europe/Paris", &environment, false, std::time::UNIX_EPOCH).unwrap();
    assert_eq!(config.node_timezone(), "Europe/Paris");
    assert_eq!(config.pgwire_timezone(), "Europe/Paris");
}

#[test]
fn pgwire_timezone_defaults_to_utc_and_ignores_host_tz() {
    let environment = |name: &str| (name == "TZ").then(|| "Asia/Tokyo".to_owned());
    let config = NodeConfiguration::from_yaml_with_environment("", &environment, false, std::time::UNIX_EPOCH).unwrap();
    assert_eq!(config.node_timezone(), "Z");
    assert_eq!(config.pgwire_timezone(), "Z");
}

#[test]
fn nonpositive_compactor_threads_disable_the_compactor() {
    for threads in [0, -1] { assert_eq!(decode(&format!("compactor: {{threads: {threads}}}")).unwrap().compactor.threads, 0); }
}

#[test]
fn startup_environment_resolves_inside_provider_properties_and_numeric_fields() {
    let environment = |name: &str| match name { "ACCESS_KEY" => Some("access".into()), "CONNECTIONS" => Some("8081".into()), "RTDB_PASSWORD" => Some("secret".into()), "RTDB_SKIP_TXS" => Some("9, 2".into()), _ => None };
    let config = NodeConfiguration::from_yaml_with_environment("remotes:\n  objects: !S3\n    accessKey: !Env ACCESS_KEY\n    secretKey: 'secret-config'\npgwire:\n  maxConnections: !Env CONNECTIONS", &environment, false, std::time::UNIX_EPOCH).unwrap();
    assert_eq!(config.pgwire.as_ref().unwrap().connections, 8081);
    assert_eq!(config.indexer.skip_transactions.iter().map(|position| position.0).collect::<Vec<_>>(), vec![2, 9]);
    assert!(matches!(config.remotes.get("objects"), Some(RemoteConfig::S3 { access_key, .. }) if access_key.expose() == "access"));
    assert!(!format!("{config:?}").contains("secret"));
    assert!(!format!("{:?}", config.remotes).contains("secret-config"));
    let AuthConfig::SingleRootUser { password } = config.auth else { panic!() };
    assert_eq!(password.expose(), "secret");
}

#[test]
fn a_user_list_grants_databases_per_user() {
    let config = decode("authn: !UserList\n  users:\n    alice: {incarnation: 00000000-0000-0000-0000-000000000001, password: !Argon2id encoded}\n  grants:\n    alice:\n      '*': {access: READ_WRITE, labels: {all: true}}\n      control: {access: DENY, labels: {}}\n      blog: {access: READ, labels: {read: [editor]}}").unwrap();
    let AuthConfig::UserList { grants, .. } = config.auth else { panic!() };
    assert_eq!(grants["alice"]["*"], rtdb_auth::PolicyGrant::rights(RightSet::only(Right::Read).with(Right::Write).with(Right::ReadProtected)));
    assert_eq!(grants["alice"]["control"], rtdb_auth::PolicyGrant::scoped(RightSet::NONE, Default::default()));
    assert_eq!(grants["alice"]["blog"], rtdb_auth::PolicyGrant::scoped(
        RightSet::only(Right::Read).with(Right::ReadProtected),
        rtdb_value::labels::LabelScope { read: [b"editor".to_vec()].into(), write: Default::default() },
    ));
    assert!(decode("authn: !UserList\n  users: {}\n  grants:\n    alice:\n      shop: {access: READ}").is_err());
}

#[test]
fn the_retired_reader_scope_grant_field_is_refused() {
    let config = decode("authn: !UserList\n  users: {alice: {incarnation: 00000000-0000-0000-0000-000000000001, password: !Argon2id encoded}}\n  grants: {alice: {store: {access: READ_WRITE, labels: {all: true}, assertReaderScope: true}}}");
    assert!(config.is_err());
}

#[test]
fn installation_administration_grants_require_explicit_principals() {
    let local = "installationAdminPrincipals: [{kind: local, realm: cell, subject: automation, incarnation: 01010101-0101-0101-0101-010101010101}]";
    let issuer = "installationCreatePrincipals: [{kind: oidc, issuer: 'https://issuer.example/team/', subject: automation}]";
    assert!(decode(local).is_ok());
    assert!(decode(&format!("{local}\nflightSql: null")).is_ok());
    assert!(decode("installationAdminPrincipals: [{kind: local, realm: cell, subject: automation}]").is_err());
    assert!(decode("installationAdminPrincipals: [automation]").is_err());
    assert!(decode("installationAdminPrincipals: [123]").is_err());
    assert!(decode("installationAdminPrincipals: [' ']").is_err());
    assert!(decode(issuer).is_ok());
    assert!(decode("installationCreatePrincipals: [{kind: oidc, subject: automation}]").is_err());
    assert!(decode("installationCreatePrincipals: [123]").is_err());
}

#[test]
fn no_root_is_a_census_client_unless_the_configuration_names_it() {
    assert!(decode("").unwrap().census_client_roots.is_empty());
    let named = decode("censusClientRoots: [metering]").unwrap().census_client_roots;
    assert_eq!(named.iter().map(|root| root.as_str()).collect::<Vec<_>>(), ["metering"]);
    assert!(decode("censusClientRoots: metering").is_err());
    assert!(decode("censusClientRoots: ['two words']").is_err());
}

const DOMAIN_STORAGE: &str = "domainStorage:
  collectionInterval: PT5M
  jobInterval: PT10S
";

#[test]
fn a_domain_storage_section_names_the_collection_and_job_cadence_and_no_medium() {
    let settings = decode(DOMAIN_STORAGE).unwrap().domain_storage;
    assert_eq!(settings.collection_interval, Duration::from_secs(5 * 60));
    assert_eq!(settings.job_interval, Duration::from_secs(10));

    let defaults = decode("{}").unwrap().domain_storage;
    assert_eq!(defaults, rtdb_host::config::DomainSettings::default(), "an absent section takes every default");
    assert_eq!(defaults.collection_interval, Duration::from_secs(10 * 60));
    assert_eq!(defaults.job_interval, Duration::from_secs(30));
    assert!(decode(&DOMAIN_STORAGE.replace("  jobInterval: PT10S\n", "  jobInterval: PT10S\n  retiredGenerationGrace: P2D\n")).is_err(),
        "key generations are gone, and so is their grace");
    assert!(decode(&DOMAIN_STORAGE.replace("jobInterval: PT10S", "jobInterval: PT0S")).is_err());
    for medium in ["  bucket: objects\n", "  domain: pool-a\n", "  keyService: {files: /keys}\n", "  gcs: {projectId: p, bucket: b}\n"] {
        assert!(decode(&format!("{DOMAIN_STORAGE}{medium}")).is_err(), "the deployment names the medium: {medium}");
    }
}

#[test]
fn a_domain_storage_section_names_t_inflight_and_refuses_one_outside_its_bounds() {
    assert_eq!(decode(DOMAIN_STORAGE).unwrap().domain_storage.erase_inflight, Duration::from_secs(60 * 60));
    let named = |inflight: &str| decode(&DOMAIN_STORAGE.replace("  jobInterval: PT10S\n", &format!("  jobInterval: PT10S\n  eraseInflight: {inflight}\n")));
    assert_eq!(named("PT1M").unwrap().domain_storage.erase_inflight, Duration::from_secs(60));
    assert_eq!(named("P1D").unwrap().domain_storage.erase_inflight, Duration::from_secs(24 * 60 * 60));
    for refused in ["PT59S", "PT24H1S", "P30D"] {
        assert!(named(refused).is_err(), "{refused}");
    }
}

#[test]
fn a_processs_engine_settings_follow_the_one_engine_contract() {
    use rtdb_host::config::NodeConfiguration;
    let engine = |yaml: &str| NodeConfiguration::from_engine(rtdb_host::config::yaml::parse_yaml(yaml).unwrap(), std::time::UNIX_EPOCH);
    assert!(!engine("peerCache: {enabled: false}").unwrap().peer_cache.enabled);
    assert!(NodeConfiguration::from_engine(rtdb_host::config::yaml::Yaml::Null, std::time::UNIX_EPOCH).is_ok(), "an absent engine mapping takes every default");
    assert!(engine(DOMAIN_STORAGE).is_ok());
    assert!(engine("domainStorage: {domain: pool-a, keyService: {files: /var/lib/rtdb/keys}}").is_err(), "media are the deployment's");
    assert!(engine("defaultV1Serving: true").is_err());
}

#[test]
fn a_collection_grace_is_no_longer_accepted() {
    let error = decode(&DOMAIN_STORAGE.replace("  collectionInterval: PT5M\n", "  collectionInterval: PT5M\n  collectionGrace: PT30M\n")).unwrap_err();
    assert_eq!(error.category(), rtdb_value::error::AnomalyCategory::Incorrect);
}

#[test]
fn startup_auth_rules_remain_ordered() {
    let config = decode("authn: !UserList\n  users:\n    alice: {incarnation: 00000000-0000-0000-0000-000000000001, password: !Argon2id encoded}\n  rules:\n    - user: alice\n      method: PASSWORD\n    - remoteAddress: 127.0.0.1\n      method: TRUST").unwrap();
    let AuthConfig::UserList { users, rules, .. } = config.auth else { panic!() };
    assert_eq!(users["alice"].password.encoded(), "encoded");
    assert_eq!(rules[0].method, Method::Password);
    assert_eq!(rules[1].remote_address.as_ref().map(|block| block.as_str()), Some("127.0.0.1"));
}

#[test]
fn the_retired_unprovisioned_attachment_flag_is_rejected() {
    assert!(decode("openUnprovisionedAttachments: false").is_err());
    assert!(decode("openUnprovisionedAttachments: true").is_err());
}

#[test]
fn omitted_user_list_rules_match_no_login() {
    let config = decode("authn: !UserList {users: {alice: {incarnation: 00000000-0000-0000-0000-000000000001, password: !Argon2id encoded}}}").unwrap();
    let AuthConfig::UserList { rules, .. } = config.auth else { panic!() };
    assert!(rules.is_empty());
}

fn oidc_config(url: &str) -> String {
    format!("authn: !OpenIdConnect\n  issuerUrl: {url}\n  clientId: db\n  clientSecret: secret\n  maxProofAgeSeconds: 300")
}

fn issuer_bundle() -> String {
    let mut field = String::from("\n  issuerCaCertificate: |\n");
    for line in include_str!("wire_fixtures/xtdb.example.com.crt").lines() {
        field.push_str(&format!("    {line}\n"));
    }
    field
}

#[test]
fn startup_requires_https_and_a_nonempty_pinned_issuer_bundle() {
    let https = format!("{}\n  audience: cell", oidc_config("https://issuer.example/realm"));
    assert!(decode(&https).is_err());
    assert!(decode(&format!("{https}\n  issuerCaCertificate: invalid")).is_err());
    assert!(decode(&format!("{}\n  audience: cell{}", oidc_config("http://issuer.example"), issuer_bundle())).is_err());
    let config = decode(&format!("{https}{}  endpointHosts: [login.example]", issuer_bundle())).unwrap();
    let AuthConfig::OpenIdConnect(config) = config.auth else { panic!() };
    assert!(config.rules.is_empty());
    assert_eq!(config.audience.as_deref(), Some("cell"));
    assert_eq!(config.endpoint_hosts, ["login.example"]);
}

#[test]
fn oidc_requires_a_nonempty_audience_and_refuses_workload_grants() {
    let oidc = format!("{}{}", oidc_config("https://issuer.example/realm"), issuer_bundle());
    for field in ["", "  audience: null", "  audience: ''", "  audience: '  '"] {
        let error = decode(&format!("{oidc}{field}")).err().unwrap();
        assert!(error.message.as_deref().is_some_and(|message| message.contains("audience")));
    }
    let config = decode(&format!("{oidc}  audience: cell")).unwrap();
    let AuthConfig::OpenIdConnect(config) = config.auth else { panic!() };
    assert_eq!(config.audience.as_deref(), Some("cell"));
    assert!(decode(&format!("{oidc}  audience: cell\n  workloadGrants: {{audience: cell, clientIdPrefix: workload-}}")).is_err());
}

#[test]
fn an_oidc_subject_erases_only_by_a_stated_grant_and_is_never_trusted_without_a_proof() {
    let oidc = format!("{}{}  audience: cell", oidc_config("https://issuer.example/realm"), issuer_bundle());
    let config = decode(&format!(
        "{oidc}\n  grants: {{operator: {{plain: {{access: READ_WRITE, labels: {{all: true}}, control: true}}, erasing: {{access: READ_WRITE, labels: {{all: true}}, erase: true}}}}}}"
    )).unwrap();
    let AuthConfig::OpenIdConnect(config) = config.auth else { panic!() };
    let labelled = RightSet::only(Right::Read).with(Right::Write).with(Right::ReadProtected);
    assert_eq!(config.grants["operator"]["plain"], rtdb_auth::PolicyGrant::rights(labelled.with(Right::ReadFootprint)).with_control().unwrap());
    assert_eq!(config.grants["operator"]["erasing"], rtdb_auth::PolicyGrant::rights(labelled.with(Right::Erase)));
    let error = decode(&format!("{oidc}\n  rules: [{{method: TRUST, remoteAddress: 127.0.0.1}}]")).unwrap_err();
    assert!(error.to_string().contains("TRUST"), "{error}");
}

#[test]
fn startup_rejects_unknown_fields() {
    assert!(decode("indexer: {logLmit: 5}").is_err());
    assert!(decode("pgwire: {maxConnection: 4}").is_err());
    assert!(decode("memoryCache: {maxSizeRatio: 1.1}").is_err());
    assert!(decode("remotes: {azure: !AzureBlob {connectionString: secret}}").is_err());
}

#[test]
fn startup_rejects_a_kafka_remote() {
    let error = decode("remotes: {source: !Kafka {bootstrapServers: 'broker:9092', propertiesMap: {security.protocol: SSL}}}").unwrap_err();
    assert_eq!(error.message.as_deref(), Some("Unknown remote configuration tag '!Kafka'"));
}

#[test]
fn startup_rejects_postgres_remote_configuration() {
    let yaml = "remotes: {source: !Postgres {hostname: source, database: source, username: user, password: fixture}}";
    let error = decode(yaml).unwrap_err();
    assert_eq!(error.message.as_deref(), Some("Unknown remote configuration tag '!Postgres'"));
}

#[test]
fn ingest_configuration_serves_no_listener_and_names_no_database_media() {
    let config = NodeConfiguration::from_yaml_with_environment("{}", &|_| None, true, std::time::UNIX_EPOCH).unwrap();
    assert!(config.pgwire.is_none());
    assert!(config.grpc.is_none());
    for yaml in ["databases:\n  ingest: {log: !InMemory {}, storage: !InMemory {}}", "log: !Local {path: /log}", "storage: !Local {path: /objects}"] {
        assert!(NodeConfiguration::from_yaml_with_environment(yaml, &|_| None, true, std::time::UNIX_EPOCH).is_err(), "{yaml}");
        assert!(decode(yaml).is_err(), "the deployment names a database's media: {yaml}");
    }
    assert!(NodeConfiguration::from_yaml_with_environment("pgwire: {maxConnections: 4}", &|_| None, true, std::time::UNIX_EPOCH).is_err());
}

#[test]
fn durations_keep_fractional_and_component_sign_semantics() {
    assert_eq!(parse_duration("PT1.000000001S").unwrap(), Duration::new(1, 1));
    assert_eq!(parse_duration("P1DT2H3M4S").unwrap(), Duration::from_secs(93784));
    assert_eq!(parse_duration("PT1M-2S").unwrap(), Duration::from_secs(58));
    assert_eq!(parse_duration("-PT-1S").unwrap(), Duration::from_secs(1));
    assert!(parse_duration("PT-0.1S").is_err());
    assert_eq!(parse_signed_duration("PT-0.1S").unwrap(), TimeDelta::milliseconds(-100));
    assert_eq!(parse_signed_duration("-PT1.000000001S").unwrap(), TimeDelta::nanoseconds(-1_000_000_001));
    assert_eq!(parse_signed_duration("PT1M-2S").unwrap(), TimeDelta::seconds(58));
    assert!(parse_signed_duration("PT").is_err());
    assert!(parse_duration("P1MT").is_err());
    assert!(parse_duration("PT").is_err());
}

#[test]
fn scan_tie_order_is_not_configurable() {
    assert!(decode("compactor: {scanTieOrderFromNamingEpoch: 7}").is_err());
}

#[test]
fn retired_optimistic_conflict_limit_is_rejected() {
    assert!(decode("indexer: {optimisticConflictLimit: 5}").is_err());
}

#[test]
fn a_malformed_auth_rule_remote_address_stops_the_configuration_loading() {
    let error = decode("authn: !UserList\n  users: {}\n  rules:\n    - method: TRUST\n      remoteAddress: 10.0.0.0/33\n").unwrap_err();
    assert_eq!(error.code.name, "rtdb.auth/invalid-remote-address");
}

#[test]
fn compactor_config_rejects_retired_layout_options() {
    for removed in ["optIn221", "reeIids", "withinFileRecencyBranching"] {
        assert!(decode(&format!("compactor: {{{removed}: true}}")).is_err(), "{removed}");
    }
}

#[test]
fn compactor_config_reads_scheduling_without_a_layout_environment_setting() {
    let environment = |name: &str| {
        assert_ne!(name, "XTDB_COMPACTOR_221_OPT_IN");
        None
    };
    let config = NodeConfiguration::from_yaml_with_environment(
        "compactor: {threads: 2}", &environment, false, std::time::UNIX_EPOCH,
    ).unwrap();
    assert_eq!(config.compactor.threads, 2);
}

#[test]
fn compactor_config_refuses_automatic_in_yaml() {
    let decoders: &[fn(&str) -> rtdb_value::error::Result<NodeConfiguration>] = &[
        decode,
        |yaml| NodeConfiguration::from_ingest_yaml(yaml, std::time::UNIX_EPOCH),
        |yaml| NodeConfiguration::from_engine(rtdb_host::config::yaml::parse_yaml(yaml)?, std::time::UNIX_EPOCH),
    ];
    for value in ["true", "false", "null", "!Env RTDB_RETIRED_COMPACTOR_AUTOMATIC"] {
        let yaml = format!("compactor: {{threads: 2, automatic: {value}}}");
        for decode in decoders {
            let error = decode(&yaml).unwrap_err();
            assert_eq!(error.code.name, "rtdb.host/invalid-node-config");
            assert!(error.to_string().contains("compactor.automatic"), "{error}");
        }
    }
}

#[test]
fn node_options_split_the_shared_memory_between_cache_and_execution() {
    let config = decode("memoryCache: {maxSizeBytes: 1024}").unwrap();
    let options = config.node_options(8192).unwrap();
    assert_eq!(options.execution_memory_bytes, 7168);
    assert!(config.node_options(1024).is_err());
}

#[test]
fn removed_block_and_garbage_window_keys_are_rejected() {
    assert!(decode("indexer: {rowsPerBlock: 42}").is_err());
    for key in ["blocksToKeep: 4", "garbageLifetime: PT12H", "readerLease: PT1H", "readerLeaseMargin: PT1H"] {
        assert!(decode(&format!("garbageCollector: {{{key}}}")).is_err(), "{key}");
    }
}

#[test]
fn search_is_on_by_default_and_switches_off_without_touching_other_settings() {
    let defaults = decode("{}").unwrap();
    assert!(defaults.search.enabled);
    assert_eq!(decode("search: {threads: 3}").unwrap().search.threads, 3);
    let off = decode("search: {enabled: false}").unwrap();
    assert!(!off.search.enabled);
    assert!(off.node_options(8192).unwrap().scan_acceleration && defaults.node_options(8192).unwrap().scan_acceleration);
    assert_eq!(off.compactor.threads, defaults.compactor.threads);
    assert!(decode("search: {threads: 0}").is_err());
    assert!(decode("search: {unknown: 1}").is_err());
}

#[test]
fn search_settings_reject_removed_write_format_key() {
    assert_eq!(decode("{}").unwrap().search.threads, 1);
    assert_eq!(decode("search: {threads: 2}").unwrap().search.threads, 2);
    assert!(decode("search: {writeFormat: 13}").is_err());
    assert!(decode("search: {writeFormat: 16}").is_err());
}

#[test]
fn default_erasure_reads_yaml_then_its_historical_environment_variables() {
    let off = decode("{}").unwrap().default_erasure;
    assert!(!off.local);
    let on = decode("defaultLocalErasure: true").unwrap().default_erasure;
    assert!(on.local);
    let environment = |name: &str| match name {
        "RTDB_DEFAULT_LOCAL_ERASURE" => Some("1".into()),
        _ => None,
    };
    let from_environment = NodeConfiguration::from_yaml_with_environment("{}", &environment, false, std::time::UNIX_EPOCH).unwrap().default_erasure;
    assert!(from_environment.local);
    let overridden = NodeConfiguration::from_yaml_with_environment("defaultLocalErasure: false", &environment, false, std::time::UNIX_EPOCH).unwrap().default_erasure;
    assert!(!overridden.local);
    for value in ["true", "yes", " 1", "2"] {
        let environment = |name: &str| (name == "RTDB_DEFAULT_LOCAL_ERASURE").then(|| value.to_owned());
        assert_eq!(NodeConfiguration::from_yaml_with_environment("{}", &environment, false, std::time::UNIX_EPOCH).unwrap_err().code.name, "rtdb.host/invalid-node-config", "{value}");
    }
}

#[test]
fn key_vaults_are_captured_from_the_startup_environment() {
    let environment = |name: &str| match name {
        "RTDB_CLASSIC_KEY_VAULT" => Some("/vaults/classic".into()),
        "RTDB_V1_CHECKPOINT_KEY_VAULT" => Some("/vaults/checkpoint".into()),
        _ => None,
    };
    let expected = KeyVaultSettings { classic: Some("/vaults/classic".into()), v1_checkpoint: Some("/vaults/checkpoint".into()) };
    for ingest in [false, true] {
        assert_eq!(NodeConfiguration::from_yaml_with_environment("", &environment, ingest, std::time::UNIX_EPOCH).unwrap().key_vaults, expected);
    }
    assert_eq!(decode("").unwrap().key_vaults, KeyVaultSettings::default());
}

#[test]
fn apple_sync_is_validated_from_the_startup_environment() {
    let typo = |name: &str| (name == rtdb_host::config::APPLE_SYNC_SETTING).then(|| "fsnyc".to_owned());
    assert_eq!(rtdb_host::config::apple_sync(&typo).unwrap_err().code.name, "rtdb.storage/apple-sync");
    assert_eq!(NodeConfiguration::from_yaml_with_environment("{}", &typo, false, std::time::UNIX_EPOCH).unwrap_err().code.name, "rtdb.storage/apple-sync");
    assert_eq!(rtdb_host::config::apple_sync(&|_| None).unwrap(), rtdb_store_fs::AppleSync::Full);
    let weaker = |name: &str| (name == rtdb_host::config::APPLE_SYNC_SETTING).then(|| "fsync".to_owned());
    assert_eq!(rtdb_host::config::apple_sync(&weaker).unwrap(), rtdb_store_fs::AppleSync::Fsync);

    let full_config = NodeConfiguration::from_yaml_with_environment("{}", &|_| None, false, std::time::UNIX_EPOCH).unwrap();
    let fsync_config = NodeConfiguration::from_yaml_with_environment("{}", &weaker, false, std::time::UNIX_EPOCH).unwrap();
    assert_eq!(full_config.apple_sync, rtdb_store_fs::AppleSync::Full);
    assert_eq!(fsync_config.apple_sync, rtdb_store_fs::AppleSync::Fsync);

}

#[test]
fn startup_does_not_read_the_retired_checkpoint_segments_setting() {
    let environment = |name: &str| {
        assert_ne!(name, "RTDB_CHECKPOINT_SEGMENTS");
        None
    };
    NodeConfiguration::from_yaml_with_environment("{}", &environment, false, std::time::UNIX_EPOCH).unwrap();
}

#[tokio::test]
async fn a_storage_domain_over_a_shared_key_service_is_refused_for_want_of_the_key_retirement() {
    use std::sync::Arc;
    use rtdb_host::providers::{Keys, OpenedObjects, StorageMedia};

    /// Keepers that witness nothing: the refusal under test comes before the removal job would ask for time.
    struct NoErasureTime;
    #[async_trait::async_trait]
    impl rtdb_maintenance::jobs::ErasureTime for NoErasureTime {
        async fn witnessed_lower(&self, _db: uuid::Uuid) -> Option<rtdb_value::timestamp::Timestamp> { None }
    }

    let configuration = decode("{}").unwrap();
    let (opened, retirement) = rtdb_blob::memory::MemoryBlobStore::new("test")
        .open_with_retirement(&rtdb_blob::StorageRoot::root())
        .unwrap();
    let media = StorageMedia {
        domain: rtdb_keys::bucket::StorageDomain::new("pool-a").unwrap(),
        opened: rtdb_identity::issuer_records::StorageBinding::in_memory("pool-a"),
        objects: OpenedObjects { opened, retirement: Some(Arc::new(retirement)) },
        keys: Keys::Shared(Arc::new(rtdb_keys::memory::LocalKeyService::new(rtdb_effects::system::entropy()))),
        key_home: rtdb_host::KeyHomeMedia::new(
            rtdb_keys::bucket::StorageDomain::new("pool-a").unwrap(),
            Arc::new(keyhome::MemoryKeyBucket::new("primary")),
            Arc::new(keyhome::MemoryKeyBucket::new("secondary")),
            rtdb_keys::keyrings::HomeMedium::Unstated,
            Arc::new(keyhome::MemoryKms::new(keyhome::Key32::new([7; 32]), rtdb_effects::system::entropy())),
            &rtdb_effects::system::effects(),
        ).node_home().await.unwrap(),
        keyrings: rtdb_keys::memory::boot_clock_keyrings(),
        recovery_history: None,
    };
    let memory = rtdb_budget::memory::MemoryBudget::new(1 << 30);
    let registers = rtdb_cell_due::due_store::DueStore::in_memory();
    let seat = rtdb_host::process::PoolSeat {
        replication: logkeeper_contract::Replication::Standard,
        registers: &registers,
        pool: &rtdb_store::register::Pool::new("pool-a"),
        node: &rtdb_store::register::NodeId::new("node"),
        cell: rtdb_store::register::Cell::new("cell"),
    };
    struct NoFiringAuthority;
    #[async_trait::async_trait]
    impl rtdb_writer::writer::firing_gate::FiringAuthority for NoFiringAuthority {
        async fn decide(
            &self, _: rtdb_writer::writer::firing_gate::FiringTarget<'_>, _: &[rtdb_writer::writer::firing_gate::RecordedSource<'_>],
        ) -> rtdb_value::error::Result<rtdb_writer::writer::firing_gate::Observed> {
            Ok(rtdb_writer::writer::firing_gate::Observed::Withhold)
        }

        fn require_current(&self, _: &rtdb_format::event::EventAdmission) -> rtdb_value::error::Result<()> {
            Err(rtdb_trust::trust_roots::unavailable())
        }

        fn withheld(&self) -> rtdb_value::error::Anomaly { rtdb_trust::trust_roots::unavailable() }
    }

    struct NoEquivocations;
    #[async_trait::async_trait]
    impl rtdb_writer::EquivocationRecorder for NoEquivocations {
        async fn record(&self, _: rtdb_store::register::Db, _: &rtdb_writer::EquivocationReport) -> rtdb_value::error::Result<()> { Ok(()) }
    }

    let roots = Arc::new(rtdb_fold_persisted::durable_roots::ParentRoots::cached());
    let refused = rtdb_host::process::node_domain(
        &configuration, media, &memory, None, &rtdb_effects::system::effects(), seat, roots,
        Arc::new(rtdb_observe::recording::IncidentRecorder::default()),
        Arc::new(NoErasureTime),
        &rtdb_host::database_runtime::install(),
        Arc::new(NoFiringAuthority),
        Arc::new(NoEquivocations),
    ).err().unwrap();
    assert_eq!(refused.code, rtdb_host::errors::KEY_RETIREMENT_ROLE);
}

#[test]
fn configured_roles_compile_only_final_disjoint_memberships() {
    let source = "authn: !UserList
  users: {alice: {incarnation: 00000000-0000-0000-0000-000000000001, password: !Argon2id encoded}, Bob: {incarnation: 00000000-0000-0000-0000-000000000002, password: !BCrypt encoded}}
  roles:
    editor: {db: {access: READ_WRITE, labels: {all: true}}}
    reader: {db: {access: READ, labels: {read: [public]}}}
  memberships: |
    GRANT editor TO alice;
    REVOKE editor FROM alice;
    GRANT reader TO alice;
    GRANT editor TO \"Bob\";
";
    let AuthConfig::UserList { grants, .. } = decode(source).unwrap().auth else { panic!() };
    assert_eq!(grants["alice"]["db"], rtdb_auth::PolicyGrant::scoped(
        RightSet::only(Right::Read).with(Right::ReadProtected),
        rtdb_value::labels::LabelScope { read: [b"public".to_vec()].into(), write: Default::default() },
    ));
    assert_eq!(grants["Bob"]["db"], rtdb_auth::PolicyGrant::rights(
        RightSet::only(Right::Read).with(Right::Write).with(Right::ReadProtected)));
    for suffix in ["GRANT editor TO alice", "GRANT editor TO bob", "GRANT ghost TO alice",
                   "GRANT reader ON db TO alice", "SELECT 1", "GRANT editor TO"] {
        assert!(decode(&format!("{source}    {suffix}")).is_err(), "{suffix}");
    }
    for key in ["db", "*"] {
        assert!(decode(&format!("{source}  grants: {{alice: {{'{key}': {{access: DENY, labels: {{}}}}}}}}")).is_err());
    }
}
