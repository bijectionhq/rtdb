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
fn cluster_default_image_config_funds_the_required_remote_disk_cache() {
    let environment = |name: &str| match name {
        "RTDB_KAFKA_TOPIC" => Some("rtdb".into()),
        "RTDB_BUCKET" => Some("rtdb-test-objects".into()),
        "AWS_REGION" => Some("eu-north-1".into()),
        "RTDB_ROOT_PASSWORD" => Some("fixture".into()),
        _ => None,
    };
    let config = NodeConfiguration::from_yaml_with_environment(
        include_str!("../../../release/cluster-default.yaml"), &environment, false, std::time::UNIX_EPOCH,
    ).unwrap();
    assert!(matches!(config.primary.storage, Some(rtdb_format::database::proto::database_config::Storage::RemoteStorage(_))));
    assert!(config.default_v1_serving);
    let cache = config.disk_cache.unwrap();
    assert_eq!(cache.path, std::path::Path::new("/var/lib/rtdb/cache"));
    assert_eq!(cache.maximum_bytes, Some(8 << 30));
}

#[test]
fn default_image_config_starts_without_a_password_and_takes_rtdb_password() {
    let image = include_str!("../../../release/default.yaml");
    let config = NodeConfiguration::from_yaml_with_environment(image, &|_| None, false, std::time::UNIX_EPOCH).unwrap();
    assert!(matches!(config.auth, AuthConfig::SingleRootUser { password: None }));
    let config = NodeConfiguration::from_yaml_with_environment(image, &|name| (name == "RTDB_PASSWORD").then(|| "from-env".into()), false, std::time::UNIX_EPOCH).unwrap();
    let AuthConfig::SingleRootUser { password: Some(password) } = config.auth else { panic!("RTDB_PASSWORD sets the root password") };
    assert_eq!(password.expose(), "from-env");
    assert_eq!(config.health.unwrap().port, 8080);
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
    assert_eq!(config.server.unwrap().port, 0);
    assert_eq!(config.flight_sql.unwrap().transaction_idle_timeout, Duration::from_secs(1800));
    assert_eq!(config.indexer.log_limit, 64);
    assert_eq!(config.indexer.page_limit, 1024);
    assert_eq!(config.indexer.flush_duration, Duration::from_secs(900));
    assert_eq!(config.memory_cache.maximum_ratio, 0.5);
    assert!(config.disk_cache.is_none());
    assert!(matches!(config.auth, AuthConfig::SingleRootUser { password: None }));
}

#[test]
fn flight_page_token_ttl_defaults_to_fifteen_minutes_and_must_be_positive() {
    assert_eq!(decode("{}").unwrap().flight_sql.unwrap().page_token_ttl, Duration::from_secs(900));
    assert_eq!(decode("flightSql: {pageTokenTtl: PT2M30S}").unwrap().flight_sql.unwrap().page_token_ttl, Duration::from_secs(150));
    assert!(decode("flightSql: {pageTokenTtl: PT0S}").is_err());
    assert!(decode("flightSql: {pageTokenTtl: -PT1M}").is_err());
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
    assert_eq!(config.node_timezone(), "UTC");
    assert_eq!(config.pgwire_timezone(), "UTC");
}

#[test]
fn nonpositive_compactor_threads_disable_the_compactor() {
    for threads in [0, -1] { assert_eq!(decode(&format!("compactor: {{threads: {threads}}}")).unwrap().compactor.threads, 0); }
}

#[test]
fn startup_environment_resolves_inside_provider_properties_and_numeric_fields() {
    let environment = |name: &str| match name { "ACCESS_KEY" => Some("access".into()), "PORT" => Some("8081".into()), "RTDB_PASSWORD" => Some("secret".into()), "RTDB_SKIP_TXS" => Some("9, 2".into()), _ => None };
    let config = NodeConfiguration::from_yaml_with_environment("remotes:\n  objects: !S3\n    accessKey: !Env ACCESS_KEY\n    secretKey: 'secret-config'\nhealthz:\n  port: !Env PORT\nserver: null\nflightSql: null", &environment, false, std::time::UNIX_EPOCH).unwrap();
    assert!(config.server.is_none());
    assert!(config.flight_sql.is_none());
    assert_eq!(config.health.as_ref().unwrap().port, 8081);
    assert_eq!(config.indexer.skip_transactions.iter().map(|position| position.0).collect::<Vec<_>>(), vec![2, 9]);
    assert!(matches!(config.remotes.get("objects"), Some(RemoteConfig::S3 { access_key, .. }) if access_key.expose() == "access"));
    assert!(!format!("{config:?}").contains("secret"));
    assert!(!format!("{:?}", config.remotes).contains("secret-config"));
    let AuthConfig::SingleRootUser { password: Some(password) } = config.auth else { panic!() };
    assert_eq!(password.expose(), "secret");
}

#[test]
fn a_user_list_grants_databases_per_user() {
    let config = decode("authn: !UserList\n  users:\n    alice: !Argon2id encoded\n  grants:\n    alice:\n      '*': READ_WRITE\n      control: DENY\n      blog: READ").unwrap();
    let AuthConfig::UserList { grants, .. } = config.auth else { panic!() };
    assert_eq!(grants["alice"]["*"], RightSet::only(Right::Read).with(Right::Write));
    assert_eq!(grants["alice"]["control"], RightSet::NONE);
    assert_eq!(grants["alice"]["blog"], RightSet::only(Right::Read));
    assert!(decode("authn: !UserList\n  users: {}\n  grants:\n    alice:\n      shop: ADMIN").is_err());
}

#[cfg(feature = "multi")]
#[test]
fn deployment_administration_grants_require_explicit_principals_and_flight() {
    assert!(decode("deploymentAdminPrincipals: [automation]").is_ok());
    assert!(decode("deploymentAdminPrincipals: [automation]\nflightSql: null").is_err());
    assert!(decode("deploymentAdminPrincipals: [123]").is_err());
    assert!(decode("deploymentAdminPrincipals: [' ']").is_err());
    assert!(decode("deploymentCreatePrincipals: [cell-creator]").is_ok());
    assert!(decode("deploymentCreatePrincipals: [cell-creator]\nflightSql: null").is_err());
    assert!(decode("deploymentCreatePrincipals: [123]").is_err());
}

#[cfg(feature = "multi")]
const DOMAIN_STORAGE: &str = "domainStorage:
  bucket: objects
  prefix: cells/one
  domain: pool-a
  collectionInterval: PT5M
  jobInterval: PT10S
  keyService:
    primaryBucket: keys-primary
    replicaBucket: keys-replica
    kmsKeyArn: arn:aws:kms:eu-north-1:000000000000:key/mrk-0
    replicaKmsKeyArn: arn:aws:kms:eu-west-1:000000000000:key/mrk-0
";

#[cfg(feature = "multi")]
#[test]
fn a_domain_storage_section_names_the_objects_keys_and_collection_cadence() {
    let settings = decode(DOMAIN_STORAGE).unwrap().domain_storage.unwrap();
    let rtdb_host::config::DomainObjects::S3 { bucket, prefix } = &settings.objects else {
        panic!("the hosted fixture uses object storage");
    };
    assert_eq!(bucket, "objects");
    assert_eq!(prefix.as_deref(), Some("cells/one"));
    assert_eq!(settings.domain.as_str(), "pool-a");
    assert_eq!(settings.collection_interval, Duration::from_secs(5 * 60));
    assert_eq!(settings.job_interval, Duration::from_secs(10));
    let rtdb_host::config::KeyServiceSettings::Buckets { primary_bucket, replica_bucket, kms_key, replica_kms_key } = &settings.key_service
    else { panic!("expected bucket key media") };
    assert_eq!(primary_bucket, "keys-primary");
    assert_eq!(replica_bucket, "keys-replica");
    assert_eq!(kms_key.as_str(), "arn:aws:kms:eu-north-1:000000000000:key/mrk-0");
    assert_eq!(kms_key.region(), "eu-north-1");
    assert_eq!(replica_kms_key.as_str(), "arn:aws:kms:eu-west-1:000000000000:key/mrk-0");
    assert_eq!(replica_kms_key.region(), "eu-west-1");

    let defaults = DOMAIN_STORAGE.replace("  prefix: cells/one\n", "").replace("  collectionInterval: PT5M\n", "")
        .replace("  jobInterval: PT10S\n", "");
    let settings = decode(&defaults).unwrap().domain_storage.unwrap();
    assert!(matches!(settings.objects, rtdb_host::config::DomainObjects::S3 { prefix: None, .. }));
    assert_eq!(settings.collection_interval, Duration::from_secs(10 * 60));
    assert!(decode(&DOMAIN_STORAGE.replace("  jobInterval: PT10S\n", "  jobInterval: PT10S\n  retiredGenerationGrace: P2D\n")).is_err(),
        "key generations are gone, and so is their grace");
    assert_eq!(settings.job_interval, Duration::from_secs(30));
    assert!(decode(&DOMAIN_STORAGE.replace("jobInterval: PT10S", "jobInterval: PT0S")).is_err());
    assert!(decode("server: null").unwrap().domain_storage.is_none());
}

#[cfg(feature = "multi")]
#[test]
fn a_hosted_domain_selects_one_cloud_object_medium() {
    use rtdb_host::config::{CloudObjects, DomainObjects, NodeConfiguration};

    let s3_fields = "  bucket: objects\n  prefix: cells/one\n";
    let azure = "  azure: {storageAccount: account, container: objects, prefix: cells/one, userManagedIdentityClientId: client}\n";
    let gcs = "  gcs: {projectId: project, bucket: objects, prefix: cells/two}\n";
    let hosted = |objects: &str| NodeConfiguration::from_hosted_yaml(
        &DOMAIN_STORAGE.replace(s3_fields, objects), std::time::UNIX_EPOCH,
    );

    assert_eq!(hosted(azure).unwrap().domain_storage.unwrap().objects, DomainObjects::Cloud(CloudObjects::Azure {
        storage_account: "account".into(), container: "objects".into(), prefix: Some("cells/one".into()),
        user_managed_identity_client_id: Some("client".into()), storage_account_endpoint: None,
    }));
    assert_eq!(hosted(gcs).unwrap().domain_storage.unwrap().objects, DomainObjects::Cloud(CloudObjects::Gcs {
        project_id: "project".into(), bucket: "objects".into(), prefix: Some("cells/two".into()),
    }));
    assert!(hosted(&format!("{azure}{gcs}")).is_err());
    assert!(hosted(&format!("{s3_fields}{azure}")).is_err());
    assert!(hosted(&format!("  prefix: cells/one\n{gcs}")).is_err());
    assert!(hosted("  gcs: {bucket: objects}\n").is_err());
    assert!(decode(&format!("domainStorage:\n{azure}  domain: pool-a\n  keyService: {{files: /keys}}\n")).is_err());
}

#[cfg(feature = "multi")]
#[test]
fn a_domain_storage_section_names_t_inflight_and_refuses_one_outside_its_bounds() {
    assert_eq!(decode(DOMAIN_STORAGE).unwrap().domain_storage.unwrap().erase_inflight, Duration::from_secs(60 * 60));
    let named = |inflight: &str| decode(&DOMAIN_STORAGE.replace("  jobInterval: PT10S\n", &format!("  jobInterval: PT10S\n  eraseInflight: {inflight}\n")));
    assert_eq!(named("PT1M").unwrap().domain_storage.unwrap().erase_inflight, Duration::from_secs(60));
    assert_eq!(named("P1D").unwrap().domain_storage.unwrap().erase_inflight, Duration::from_secs(24 * 60 * 60));
    for refused in ["PT59S", "PT24H1S", "P30D"] {
        assert!(named(refused).is_err(), "{refused}");
    }
}

#[cfg(feature = "multi")]
#[test]
fn a_files_key_service_names_one_local_directory_and_nothing_else() {
    let files = "domainStorage:\n  domain: pool-a\n  keyService:\n    files: /var/lib/rtdb/keys\n";
    let local = rtdb_host::config::NodeConfiguration::from_local_multi_yaml(
        &format!("{files}peerCache: {{enabled: false}}\n"), std::time::UNIX_EPOCH,
    ).unwrap();
    assert!(!local.peer_cache.enabled);
    assert!(rtdb_host::config::NodeConfiguration::from_hosted_yaml(files, std::time::UNIX_EPOCH).is_err());
    assert!(rtdb_host::config::NodeConfiguration::from_local_multi_yaml(DOMAIN_STORAGE, std::time::UNIX_EPOCH).is_err());
    let settings = decode(files).unwrap().domain_storage.unwrap();
    assert_eq!(settings.objects, rtdb_host::config::DomainObjects::Files("/var/lib/rtdb/keys".into()));
    assert_eq!(settings.key_service, rtdb_host::config::KeyServiceSettings::Files("/var/lib/rtdb/keys".into()));
    assert!(decode(&format!("{files}    primaryBucket: keys-primary\n")).is_err(), "files beside a bucket");
    assert!(decode(&files.replace("files: /var/lib/rtdb/keys", "files: ''")).is_err(), "an empty path");
}

#[cfg(feature = "multi")]
#[test]
fn a_key_home_bucket_that_is_the_data_bucket_is_refused() {
    for shared in [
        DOMAIN_STORAGE.replace("primaryBucket: keys-primary", "primaryBucket: objects"),
        DOMAIN_STORAGE.replace("replicaBucket: keys-replica", "replicaBucket: objects"),
    ] {
        let error = decode(&shared).unwrap_err();
        assert_eq!(error.category(), rtdb_value::error::AnomalyCategory::Incorrect, "{shared}");
    }
}

#[cfg(feature = "multi")]
#[test]
fn a_collection_grace_is_no_longer_accepted() {
    let error = decode(&DOMAIN_STORAGE.replace("  collectionInterval: PT5M\n", "  collectionInterval: PT5M\n  collectionGrace: PT30M\n")).unwrap_err();
    assert_eq!(error.category(), rtdb_value::error::AnomalyCategory::Incorrect);
}

#[cfg(feature = "multi")]
#[test]
fn a_domain_storage_section_refuses_unknown_and_missing_keys() {
    for invalid in [
        DOMAIN_STORAGE.replace("  domain: pool-a\n", "  domain: pool-a\n  region: eu-north-1\n"),
        DOMAIN_STORAGE.replace("    kmsKeyArn:", "    kmsKeyId:"),
        DOMAIN_STORAGE.replace("    replicaKmsKeyArn: arn:aws:kms:eu-west-1:000000000000:key/mrk-0\n", ""),
        DOMAIN_STORAGE.replace("  bucket: objects\n", ""),
        DOMAIN_STORAGE.replace("domain: pool-a", "domain: Pool_A"),
    ] {
        assert_eq!(decode(&invalid).unwrap_err().category(), rtdb_value::error::AnomalyCategory::Incorrect, "{invalid}");
    }
    assert!(decode("log: binding.json").is_err());
}

#[cfg(feature = "multi")]
#[test]
fn a_kms_key_arn_without_a_parseable_region_is_refused() {
    for arn in [
        "arn:aws:kms::000000000000:key/mrk-0",
        "arn:aws:s3:eu-west-1:000000000000:key/mrk-0",
        "arn:aws:kms:eu-west-1:000000000000:alias/rtdb",
        "arn:aws:kms:eu-west-1:000000000000:key/",
        "mrk-0",
    ] {
        for key in ["kmsKeyArn: arn:aws:kms:eu-north-1", "replicaKmsKeyArn: arn:aws:kms:eu-west-1"] {
            let field = key.split_once(':').unwrap().0;
            let invalid = DOMAIN_STORAGE.replace(&format!("{key}:000000000000:key/mrk-0"), &format!("{field}: {arn}"));
            assert_ne!(invalid, DOMAIN_STORAGE);
            assert_eq!(decode(&invalid).unwrap_err().category(), rtdb_value::error::AnomalyCategory::Incorrect, "{invalid}");
        }
    }
}

#[test]
fn startup_auth_rules_remain_ordered_and_default_oidc_to_reference_trust() {
    let config = decode("authn: !UserList\n  users:\n    alice: !Argon2id encoded\n  rules:\n    - user: alice\n      method: PASSWORD\n    - remoteAddress: 127.0.0.1\n      method: TRUST").unwrap();
    let AuthConfig::UserList { users, rules, .. } = config.auth else { panic!() };
    assert_eq!(users["alice"].encoded(), "encoded");
    assert_eq!(rules[0].method, Method::Password);
    assert_eq!(rules[1].remote_address.as_ref().map(|block| block.as_str()), Some("127.0.0.1"));
    let config = decode("authn: !OpenIdConnect\n  issuerUrl: http://localhost:8080/realm\n  clientId: db\n  clientSecret: secret").unwrap();
    let AuthConfig::OpenIdConnect(config) = config.auth else { panic!() };
    assert_eq!(config.rules[0].method, Method::Trust);
    assert!(config.audience.is_none());
}

#[test]
fn startup_bounds_private_oidc_issuer_trust_to_https() {
    let https = "authn: !OpenIdConnect\n  issuerUrl: https://issuer.example/realm\n  clientId: db\n  clientSecret: secret";
    let config = decode(&format!("{https}\n  issuerCaCertificate: private-ca")).unwrap();
    let AuthConfig::OpenIdConnect(config) = config.auth else { panic!() };
    assert_eq!(config.issuer_ca_pem.as_deref(), Some("private-ca"));
    assert!(decode(&format!("{https}\n  issuerCaCertificate: ''")).is_err());
    assert!(decode(&format!("{}\n  issuerCaCertificate: private-ca", https.replace("https:", "http:"))).is_err());
}

#[test]
fn oidc_accepts_optional_audience_and_refuses_workload_grants() {
    let oidc = "authn: !OpenIdConnect\n  issuerUrl: https://issuer.example/realm\n  clientId: db\n  clientSecret: secret";
    let config = decode(&format!("{oidc}\n  audience: cell")).unwrap();
    let AuthConfig::OpenIdConnect(config) = config.auth else { panic!() };
    assert_eq!(config.audience.as_deref(), Some("cell"));
    assert!(decode(&format!("{oidc}\n  workloadGrants: {{audience: cell, clientIdPrefix: workload-}}")).is_err());
}

#[test]
fn startup_rejects_remote_alias_collisions_and_unknown_fields() {
    let config = "logClusters:\n  shared: !AzureBlob {connectionString: secret}\nremotes:\n  shared: !S3 {accessKey: access, secretKey: secret}";
    assert_eq!(decode(config).unwrap_err().code, "xtdb/duplicate-remote-alias");
    assert!(decode("indexer: {logLmit: 5}").is_err());
    assert!(decode("server: {port: 65536}").is_err());
    assert!(decode("memoryCache: {maxSizeRatio: 1.1}").is_err());
    assert!(decode("remotes: {azure: !AzureBlob {connectionString: secret, typo: true}}").is_err());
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
fn ingest_configuration_owns_a_fixed_database_set() {
    let config = NodeConfiguration::from_yaml_with_environment("databases:\n  ingest: {log: !InMemory {}, storage: !InMemory {}}\nhealthz: {port: 0}", &|_| None, true, std::time::UNIX_EPOCH).unwrap();
    assert!(config.fixed_databases.unwrap().contains_key("ingest"));
    assert!(config.server.is_none());
    assert!(NodeConfiguration::from_yaml_with_environment("server: {port: 0}", &|_| None, true, std::time::UNIX_EPOCH).is_err());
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
    assert_eq!(error.code, "xtdb.authn/invalid-remote-address");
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
        #[cfg(feature = "multi")]
        |yaml| NodeConfiguration::from_hosted_yaml(yaml, std::time::UNIX_EPOCH),
        #[cfg(feature = "multi")]
        |yaml| NodeConfiguration::from_local_multi_yaml(yaml, std::time::UNIX_EPOCH),
    ];
    for value in ["true", "false", "null", "!Env RTDB_RETIRED_COMPACTOR_AUTOMATIC"] {
        let yaml = format!("compactor: {{threads: 2, automatic: {value}}}");
        for decode in decoders {
            let error = decode(&yaml).unwrap_err();
            assert_eq!(error.code, "xtdb/invalid-node-config");
            assert!(error.to_string().contains("compactor.automatic"), "{error}");
        }
    }
}

#[test]
fn server_ssl_names_a_pem_certificate_and_private_key() {
    let config = decode("server: {ssl: {certificate: /tls/certificate.pem, privateKey: /tls/key.pem}}").unwrap();
    let ssl = config.server.unwrap().ssl.unwrap();
    assert_eq!(ssl.certificate, std::path::PathBuf::from("/tls/certificate.pem"));
    assert_eq!(ssl.private_key, std::path::PathBuf::from("/tls/key.pem"));
    assert!(decode("server: {ssl: {certificate: /tls/certificate.pem}}").is_err());
}

#[test]
fn a_java_keystore_setting_is_refused_by_every_decoder() {
    let decoders: &[fn(&str) -> rtdb_value::error::Result<NodeConfiguration>] = &[
        decode,
        |yaml| NodeConfiguration::from_ingest_yaml(yaml, std::time::UNIX_EPOCH),
        #[cfg(feature = "multi")]
        |yaml| NodeConfiguration::from_hosted_yaml(yaml, std::time::UNIX_EPOCH),
        #[cfg(feature = "multi")]
        |yaml| NodeConfiguration::from_local_multi_yaml(yaml, std::time::UNIX_EPOCH),
    ];
    for (yaml, key) in [
        ("server: {ssl: {keyStore: /tls/server.jks, keyStorePassword: fixture}}", "server.ssl.keyStore"),
        ("server: {ssl: {keyStore: /tls/server.p12}}", "server.ssl.keyStore"),
        ("server: {ssl: {certificate: /tls/certificate.pem, privateKey: /tls/key.pem, keyStorePassword: fixture}}", "server.ssl.keyStorePassword"),
        ("server: {ssl: {keyStore: !Env RTDB_KEYSTORE}}", "server.ssl.keyStore"),
    ] {
        for decode in decoders {
            let error = decode(yaml).unwrap_err();
            assert_eq!(error.code, "rtdb.server/java-keystore", "{yaml}");
            assert!(error.to_string().contains(key), "{error}");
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
fn an_out_of_range_listener_port_is_the_reference_illegal_argument() {
    for (yaml, port) in [("server: {port: 99999}", 99999), ("flightSql: {port: -2}", -2), ("healthz: {port: 65536}", 65536)] {
        let error = decode(yaml).unwrap_err();
        assert_eq!((error.code.as_str(), error.message), ("xtdb.error/illegal-arg", Some(format!("Port value out of range: {port}"))), "{yaml}");
    }
    assert!(decode("server: {port: -1}").is_ok());
}

#[test]
fn default_erasure_reads_yaml_then_its_historical_environment_variables() {
    let off = decode("{}").unwrap().default_erasure;
    assert_eq!((off.local, off.kafka), (false, false));
    let on = decode("defaultLocalErasure: true\ndefaultKafkaErasure: true").unwrap().default_erasure;
    assert_eq!((on.local, on.kafka), (true, true));
    let environment = |name: &str| match name {
        "RTDB_DEFAULT_LOCAL_ERASURE" => Some("1".into()),
        "RTDB_DEFAULT_KAFKA_ERASURE" => Some("0".into()),
        _ => None,
    };
    let from_environment = NodeConfiguration::from_yaml_with_environment("{}", &environment, false, std::time::UNIX_EPOCH).unwrap().default_erasure;
    assert_eq!((from_environment.local, from_environment.kafka), (true, false));
    let overridden = NodeConfiguration::from_yaml_with_environment("defaultLocalErasure: false", &environment, false, std::time::UNIX_EPOCH).unwrap().default_erasure;
    assert!(!overridden.local);
    for value in ["true", "yes", " 1", "2"] {
        let environment = |name: &str| (name == "RTDB_DEFAULT_LOCAL_ERASURE").then(|| value.to_owned());
        assert_eq!(NodeConfiguration::from_yaml_with_environment("{}", &environment, false, std::time::UNIX_EPOCH).unwrap_err().code, "xtdb/invalid-node-config", "{value}");
    }
    assert!(decode("defaultKafkaErasure: 1").is_err());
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
    assert_eq!(rtdb_host::config::apple_sync(&typo).unwrap_err().code, "rtdb.storage/apple-sync");
    assert_eq!(NodeConfiguration::from_yaml_with_environment("{}", &typo, false, std::time::UNIX_EPOCH).unwrap_err().code, "rtdb.storage/apple-sync");
    assert_eq!(rtdb_host::config::apple_sync(&|_| None).unwrap(), rtdb_store_fs::AppleSync::Full);
    let weaker = |name: &str| (name == rtdb_host::config::APPLE_SYNC_SETTING).then(|| "fsync".to_owned());
    assert_eq!(rtdb_host::config::apple_sync(&weaker).unwrap(), rtdb_store_fs::AppleSync::Fsync);

    let full_config = NodeConfiguration::from_yaml_with_environment("server: null\nflightSql: null", &|_| None, false, std::time::UNIX_EPOCH).unwrap();
    let fsync_config = NodeConfiguration::from_yaml_with_environment("server: null\nflightSql: null", &weaker, false, std::time::UNIX_EPOCH).unwrap();
    assert_eq!(full_config.apple_sync, rtdb_store_fs::AppleSync::Full);
    assert_eq!(fsync_config.apple_sync, rtdb_store_fs::AppleSync::Fsync);

}

#[test]
fn startup_does_not_read_the_retired_checkpoint_segments_setting() {
    let environment = |name: &str| {
        assert_ne!(name, "RTDB_CHECKPOINT_SEGMENTS");
        None
    };
    NodeConfiguration::from_yaml_with_environment("server: null\nflightSql: null", &environment, false, std::time::UNIX_EPOCH).unwrap();
}

#[cfg(feature = "hosted")]
#[test]
fn a_storage_domain_over_a_shared_key_service_is_refused_for_want_of_the_key_retirement() {
    use std::sync::Arc;
    use rtdb_host::providers::{Keys, OpenedObjects, StorageMedia};

    let configuration = decode("domainStorage:\n  domain: pool-a\n  keyService:\n    files: /var/lib/rtdb/keys\n").unwrap();
    let media = StorageMedia {
        domain: rtdb_keys::bucket::StorageDomain::new("pool-a").unwrap(),
        objects: OpenedObjects::Store(Arc::new(rtdb_store::memory::MemoryStore::new())),
        keys: Keys::Shared(Arc::new(rtdb_keys::memory::LocalKeyService::new())),
        keyrings: rtdb_keys::memory::boot_clock_keyrings(),
    };
    let memory = rtdb_budget::memory::MemoryBudget::new(1 << 30);
    let refused = rtdb_host::process::domain_storage(&configuration, media, &memory, None, &rtdb_effects::system::effects()).err().unwrap();
    assert_eq!(refused.code, rtdb_host::process::KEY_RETIREMENT_ROLE);
}

#[cfg(feature = "multi")]
#[test]
fn egress_admits_only_the_configured_destinations() {
    let config = decode("egress:\n  allowedHosts: [pg.internal.example, .brokers.example]\n  allowedPorts: [5432, 9092]\nserver: null\nflightSql: null").unwrap();
    assert!(config.egress.admit_tcp("pg.internal.example", 5432, false).is_ok());
    assert!(config.egress.admit_tcp("b-1.brokers.example", 9092, false).is_ok());
    assert_eq!(config.egress.admit_tcp("other.example", 5432, false).unwrap_err().code, "rtdb/outbound-egress");
    assert_eq!(config.egress.admit_tcp("pg.internal.example", 6432, false).unwrap_err().code, "rtdb/outbound-egress");
    assert_eq!(config.egress.admit_tcp("pg.internal.example", 5432, true).unwrap_err().code, "rtdb/outbound-egress", "plaintext stays refused unless configured");
    assert_eq!(config.egress.admit_url("https://registry.example/schemas/ids/1").unwrap_err().code, "rtdb/outbound-egress");

    let unconfigured = decode("server: null\nflightSql: null").unwrap();
    assert_eq!(unconfigured.egress.admit_tcp("pg.internal.example", 5432, false).unwrap_err().code, "rtdb/outbound-egress", "no egress section denies every destination");

    assert!(decode("egress: {allowedHosts: ['']}").is_err());
    assert!(decode("egress: {allowedPorts: [0]}").is_err());
    assert!(decode("egress: {allowedPorts: [65536]}").is_err());
    assert!(decode("egress: {allowedHost: [pg.internal.example]}").is_err());
}
