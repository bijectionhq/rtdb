use std::time::UNIX_EPOCH;
use rtdb_host_config::config::sql_roles;

use super::*;
use crate::deployment::{IdentitySource, CloudObjects, RetiredCa, retired_anchors};

pub(crate) const CLOUD: &str = "\
deployment:
  cloud:
    trust: trust.pem
    identity: {issued: {url: 'https://issuer.example', caCertificate: pinned-ca}}
    registers: {bucket: registers}
    keepers: {zones: [use1-az1, use1-az2, use1-az3], quietMs: 10000}
    log:
      registers: {bucket: log-registers}
      keys:
        primaryBucket: log-keys
        replicaBucket: log-replica
        kmsKeyArn: arn:aws:kms:eu-north-1:000000000000:key/mrk-1
        replicaKmsKeyArn: arn:aws:kms:eu-west-1:000000000000:key/mrk-1
    domain: pool
    objects: {s3: {bucket: data, prefix: cells/one}}
    keys:
      primaryBucket: keys
      replicaBucket: replica
      kmsKeyArn: arn:aws:kms:eu-north-1:000000000000:key/mrk-0
      replicaKmsKeyArn: arn:aws:kms:eu-west-1:000000000000:key/mrk-0
    recoveryHistoryBucket: history
    recoveryWitness: {table: rtdb-cell-witness, clockErrorBoundMs: 5}
    metrics: {namespace: rtdb.test.metrics}
process:
  node:
    peer: '[::]:3001'
    cache: /var/lib/rtdb/cache
    quotaBytes: 1073741824
    maxRecordBytes: 1048576
    maxNodes: 12
    engine:
      pgwire: {maxConnections: 8}
";

const CLOUD_METRICS: &str = "    metrics: {namespace: rtdb.test.metrics}\n";

fn local(process: &str) -> String {
    format!("\
deployment:
  local:
    directory: /var/lib/rtdb
    trust: /var/lib/rtdb/trust.pem
    identity: {{certificate: /var/lib/rtdb/node.pem, privateKey: /var/lib/rtdb/node.key}}
    keepers: {{zones: [euw1-az1], quietMs: 1000}}
    domain: local
    keys: {{directory: /var/lib/rtdb/keys}}
process:
{process}")
}

const LOCAL_NODE: &str = "  node: {peer: '[::1]:3001', cache: /var/lib/rtdb/cache, quotaBytes: 1024, maxRecordBytes: 64}\n";

#[test]
fn a_cloud_document_names_its_media_and_its_node() {
    let config = ResolvedConfig::decode(CLOUD).unwrap();
    let Deployment::Cloud(cloud) = &config.deployment else { panic!("a cloud deployment") };
    assert_eq!(cloud.identity, IdentitySource::Issued { url: "https://issuer.example".into(), ca_certificate: "pinned-ca".into() });
    assert_eq!(cloud.objects, CloudObjects::S3(crate::deployment::S3Location { bucket: "data".into(), prefix: Some("cells/one".into()) }));
    assert_eq!(cloud.keys.kms_key_arn.region(), "eu-north-1");
    assert_eq!(cloud.keys.replica_kms_key_arn.region(), "eu-west-1");
    assert_eq!(cloud.registers.bucket, "registers");
    assert_eq!(cloud.log.registers.bucket, "log-registers");
    assert_eq!((cloud.log.keys.primary_bucket.as_str(), cloud.log.keys.replica_bucket.as_str()), ("log-keys", "log-replica"));
    assert_eq!(cloud.log.keys.kms_key_arn.as_str(), "arn:aws:kms:eu-north-1:000000000000:key/mrk-1");
    assert_eq!(cloud.recovery_history_bucket, "history");
    assert_eq!(cloud.recovery_witness.table, "rtdb-cell-witness");
    for witness in ["{table: rtdb-cell-witness, clockErrorBoundMs: 0}", "{table: 'witness table', clockErrorBoundMs: 5}"] {
        let document = CLOUD.replace("{table: rtdb-cell-witness, clockErrorBoundMs: 5}", witness);
        assert!(ResolvedConfig::decode(&document).is_err(), "{witness}");
    }
    assert!(!config.is_local());
    let Process::Node(node) = &config.process else { panic!("a node") };
    assert!(node.local_compaction, "a node compacts its own databases unless told otherwise");
    let ProcessSpec { role: Role::Node(sections), .. } = node.spec(&config.deployment, UNIX_EPOCH, sql_roles).unwrap() else {
        panic!("expected Role::Node");
    };
    assert_eq!(sections.limits, LogLimits { quota_bytes: 1 << 30, max_record_bytes: 1 << 20 });
    assert_eq!(sections.drain_within, Duration::from_secs(80));
    assert!(sections.configuration.grpc.as_ref().unwrap().flight_sql.is_some());
    assert_eq!(sections.peer, "[::]:3001".parse().unwrap());
    assert_eq!(sections.client, "[::]:6432".parse().unwrap());
    assert_eq!(sections.max_nodes, std::num::NonZeroU32::new(12), "the pool envelope's node bound is the pool root's");
    assert!(matches!(
        sections.configuration.modules.as_slice(),
        [ModuleSettings::CloudWatch { namespace }] if namespace == "rtdb.test.metrics"
    ));
}

#[test]
fn retired_anchors_are_parsed_separately_from_live_trust() {
    // A self-signed CA certificate, spelled for a double-quoted YAML string.
    const FORMER: &str = "-----BEGIN CERTIFICATE-----\\nMIIBbTCCARKgAwIBAgIUMBmi36DuFEhx+T+LTQsLmjhQ86MwCgYIKoZIzj0EAwIw\\nGzEZMBcGA1UEAwwQcnRkYiBmb3JtZXIgY2VsbDAgFw0yNjEyMjMwNDM4MjlaGA8y\\nMTI2MTEyOTA0MzgyOVowGzEZMBcGA1UEAwwQcnRkYiBmb3JtZXIgY2VsbDBZMBMG\\nByqGSM49AgEGCCqGSM49AwEHA0IABHViIKcJFWfcWoMVMyApeDSuiPZjMrDVaJ6J\\nZb8F9aoyeqycCnOzYndAnCFwSlocBbZ9SLcagouP9bizWB626HWjMjAwMB0GA1Ud\\nDgQWBBSTtasLVPR9zhRV+InXopKL4H7KJzAPBgNVHRMBAf8EBTADAQH/MAoGCCqG\\nSM49BAMCA0kAMEYCIQDo6TPiniYH2HcpAZ9pHh6ltwe/shN6i76HXzPKs76mBwIh\\nALdxxOwufdzZLRz3Z7Yc2nwe1KyauFM7txI6ekJwK/uR\\n-----END CERTIFICATE-----";
    let entry = format!("{{caPem: \"{FORMER}\", retiredAt: '1970-01-01T01:00:01+01:00'}}");
    let retired = |entries: &str| CLOUD.replace("    trust: trust.pem\n", &format!("    trust: trust.pem\n    retiredTrust: [{entries}]\n"));
    assert!(ResolvedConfig::decode(&retired("")).is_ok(), "an empty list names no CA");
    assert!(ResolvedConfig::decode(&retired(&entry)).is_ok());
    let refused = ResolvedConfig::decode(&retired(&entry.replace(FORMER, "bad pem"))).unwrap_err();
    assert_eq!(refused.code, crate::errors::INVALID_DEPLOYMENT);
    assert!(refused.message.unwrap().contains("caPem of a retired CA"));

    let ca: RetiredCa = serde_yaml::from_str(&entry).unwrap();
    assert_eq!(ca.retired_at.epoch_ms(), 1_000);
    assert!(retired_anchors(std::slice::from_ref(&ca)).is_ok());
    assert!(retired_anchors(&[RetiredCa { ca_pem: String::new(), ..ca }]).is_err());
    for undated in ["", ", retiredAt: '2026-03-01'", ", retiredAt: '2026-03-01T12:00:00'"] {
        assert!(serde_yaml::from_str::<RetiredCa>(&format!("{{caPem: \"{FORMER}\"{undated}}}")).is_err(), "{undated}");
    }
}

/// Two Ed25519 public keys, as Control answers them.
const SIGNER: &str = "MCowBQYDK2VwAyEA11qYAYKxCrfVS/7TyWQHOg7hcvPapiMlrwIaaPcHURo=";
const FORMER_SIGNER: &str = "MCowBQYDK2VwAyEAPUAXw+hDiVqStwqnTRt+vJyYLM8uxJaMwM1V8Sr0Zgw=";

fn shipping_document(fields: &str) -> String {
    const WITNESS: &str = "    recoveryWitness: {table: rtdb-cell-witness, clockErrorBoundMs: 5}\n";
    CLOUD.replace(WITNESS, &format!("{WITNESS}{fields}"))
}

#[test]
fn a_recovery_reader_takes_each_pool_signer_key_once_and_only_as_an_ed25519_key() {
    let document = |signers: &str| shipping_document(&format!(
        "    recoveryShipping: {{pool: recovery, class: standard, widthSeconds: 3600, windowSeconds: 14400, \
        shipperPeriodSeconds: 600, bucketPeriodSeconds: 300, servingBucket: cell-recovery, historyRoot: recovery, poolSigners: {signers}}}\n"
    ));
    let config = ResolvedConfig::decode(&document(&format!("{{app: {{present: '{SIGNER}', former: ['{FORMER_SIGNER}']}}}}"))).unwrap();
    let Deployment::Cloud(cloud) = &config.deployment else { panic!("a cloud deployment") };
    assert_eq!(cloud.recovery_shipping.as_ref().unwrap().pool_signers["app"].former.len(), 1);
    assert!(ResolvedConfig::decode(&document(&format!("{{app: {{present: '{SIGNER}'}}, batch: {{present: '{FORMER_SIGNER}'}}}}"))).is_ok());
    for refused in [
        "{}".to_owned(),
        "{app: {present: ''}}".to_owned(),
        "{app: {present: bm90IGEga2V5}}".to_owned(),
        format!("{{app: {{former: ['{SIGNER}']}}}}"),
        format!("{{app: {{present: '{SIGNER}', former: ['{SIGNER}']}}}}"),
        format!("{{app: {{present: '{SIGNER}'}}, batch: {{present: '{SIGNER}'}}}}"),
    ] {
        assert!(ResolvedConfig::decode(&document(&refused)).is_err(), "{refused}");
    }
}

#[test]
fn every_process_of_a_shipping_cell_names_its_designated_pool() {
    let shipping = |fields: &str| shipping_document(&format!(
        "    recoveryShipping: {{{fields}, poolSigners: {{app: {{present: '{SIGNER}'}}}}}}\n"
    ));
    let valid = "pool: recovery, class: standard, widthSeconds: 3600, windowSeconds: 14400, shipperPeriodSeconds: 600, \
        bucketPeriodSeconds: 300, servingBucket: cell-recovery, historyRoot: recovery";
    let config = ResolvedConfig::decode(&shipping(valid)).unwrap();
    let Deployment::Cloud(cloud) = &config.deployment else { panic!("a cloud deployment") };
    assert_eq!(cloud.recovery_shipping.as_ref().unwrap().pool, "recovery");
    assert_eq!(cloud.recovery_shipping.as_ref().unwrap().max_uncovered_commits, None, "nothing bounds the loss unless the cell says so");
    let bounded = ResolvedConfig::decode(&shipping(&format!("{valid}, maxUncoveredCommits: 50000"))).unwrap();
    let Deployment::Cloud(bounded) = &bounded.deployment else { panic!("a cloud deployment") };
    assert_eq!(bounded.recovery_shipping.as_ref().unwrap().max_uncovered_commits.map(|limit| limit.get()), Some(50_000));
    for refused in [
        valid.replace("pool: recovery, ", "pool: '', "),
        valid.replace("pool: recovery, ", ""),
        valid.replace("windowSeconds: 14400", "windowSeconds: 60"),
        valid.replace("servingBucket: cell-recovery", "servingBucket: history"),
        format!("{valid}, maxUncoveredCommits: 0"),
    ] {
        assert!(ResolvedConfig::decode(&shipping(&refused)).is_err(), "{refused}");
    }
}

#[test]
fn a_partner_cell_names_its_source_in_its_own_region_beside_its_shipping() {
    let shipping = format!("    recoveryShipping: {{pool: recovery, class: standard, widthSeconds: 3600, windowSeconds: 14400, \
        shipperPeriodSeconds: 600, bucketPeriodSeconds: 300, servingBucket: cell-recovery, historyRoot: recovery, \
        poolSigners: {{app: {{present: '{SIGNER}'}}}}}}\n");
    let partner = |fields: &str| shipping_document(&format!("{shipping}    recoveryPartner: {{{fields}}}\n"));
    let valid = &format!("sourceCell: cell-b, sourceDomain: source, \
        sourceWitness: {{table: rtdb-cell-b-witness, clockErrorBoundMs: 5}}, sourceHistoryBucket: cell-b-history, \
        sourceReplicaKeyBucket: cell-b-keys, sourceReplicaKmsKeyArn: 'arn:aws:kms:eu-north-1:111122223333:key/mrk-1', \
        readerRoleArn: 'arn:aws:iam::111122223333:role/rtdb-loss/cell-b', \
        sourcePoolSigners: {{app: {{present: '{FORMER_SIGNER}'}}}}");
    let config = ResolvedConfig::decode(&partner(valid)).unwrap();
    let Deployment::Cloud(cloud) = &config.deployment else { panic!("a cloud deployment") };
    assert_eq!(cloud.recovery_partner.as_ref().unwrap().source_cell, "cell-b");
    let Deployment::Cloud(plain) = ResolvedConfig::decode(CLOUD).unwrap().deployment else { panic!("a cloud deployment") };
    assert!(plain.recovery_partner.is_none());
    for refused in [
        valid.replace("eu-north-1:111122223333", "eu-west-1:111122223333"),
        valid.replace("role/rtdb-loss/cell-b", "role/other"),
        valid.replace("sourceDomain: source", "sourceDomain: pool"),
        valid.replace("table: rtdb-cell-b-witness", "table: rtdb-cell-witness"),
        valid.replace(&format!("{{app: {{present: '{FORMER_SIGNER}'}}}}"), "{}"),
        format!("pool: recovery, {valid}"),
    ] {
        assert!(ResolvedConfig::decode(&partner(&refused)).is_err(), "{refused}");
    }
    let unshipped = shipping_document(&format!("    recoveryPartner: {{{valid}}}\n"));
    assert!(ResolvedConfig::decode(&unshipped).is_err(), "a partner Cell bears its replacements on its designated node");
}

#[test]
fn one_local_keeper_zone_selects_single_keeper_replication_and_hosted_cells_require_three_distinct_zones() {
    let local_document = local(LOCAL_NODE);
    ResolvedConfig::decode(&local_document).unwrap();
    let local_multi_zone = local_document.replace("[euw1-az1]", "[euw1-az1, euw1-az2, euw1-az3]");
    ResolvedConfig::decode(&local_multi_zone).unwrap();
    let local_two_zones = local_document.replace("[euw1-az1]", "[euw1-az1, euw1-az2]");
    assert_eq!(ResolvedConfig::decode(&local_two_zones).unwrap_err().code, crate::errors::INVALID_DEPLOYMENT);

    for zones in ["use1-az1", "use1-az1, use1-az2", "use1-az1, use1-az2, use1-az1"] {
        let document = CLOUD.replace("use1-az1, use1-az2, use1-az3", zones);
        assert_eq!(ResolvedConfig::decode(&document).unwrap_err().code, crate::errors::INVALID_DEPLOYMENT, "{zones}");
    }
    ResolvedConfig::decode(CLOUD).unwrap();
}

#[test]
fn cloud_worker_and_follower_specs_take_the_deployment_metrics_namespace() {
    let (deployment, _) = CLOUD.split_once("process:\n").unwrap();
    for (role, port) in [("worker", 3002), ("follower", 3006)] {
        let config = ResolvedConfig::decode(&format!(
            "{deployment}process:\n  {role}: {{peer: '[::]:{port}', cache: /var/lib/rtdb/cache}}\n",
        )).unwrap();
        let configuration = match config.spec(UNIX_EPOCH, sql_roles).unwrap().role {
            Role::Worker(sections) => sections.configuration,
            Role::Follower(sections) => sections.configuration,
            _ => panic!("expected {role}"),
        };
        assert!(matches!(
            configuration.modules.as_slice(),
            [ModuleSettings::CloudWatch { namespace }] if namespace == "rtdb.test.metrics"
        ));
    }
}

#[test]
fn a_cloud_document_requires_a_valid_cloudwatch_destination() {
    for metrics in ["", "    metrics: {}\n", "    metrics: null\n"] {
        let document = CLOUD.replace(CLOUD_METRICS, metrics);
        assert_eq!(ResolvedConfig::decode(&document).unwrap_err().code, crate::errors::INVALID_CONFIG);
    }

    let too_long = "x".repeat(256);
    for namespace in ["", "   ", ":custom", "AWS/EC2", "snow☃", "bad|name", too_long.as_str()] {
        let document = CLOUD.replace(CLOUD_METRICS, &format!("    metrics: {{namespace: '{namespace}'}}\n"));
        assert_eq!(ResolvedConfig::decode(&document).unwrap_err().code, crate::errors::INVALID_CONFIG, "{namespace:?}");
    }
}

#[test]
fn a_node_engine_cannot_select_its_cloudwatch_destination() {
    let document = format!("{CLOUD}      modules: [!CloudWatch {{namespace: other.metrics}}]\n");
    let config = ResolvedConfig::decode(&document).unwrap();
    assert!(config.spec(UNIX_EPOCH, sql_roles).is_err());
}

#[test]
fn cloud_objects_require_workload_credentials_and_pinned_trust() {
    for objects in [
        "azure: {storageAccount: account, container: data}",
        "gcs: {projectId: project, bucket: data}",
    ] {
        let document = CLOUD.replace("s3: {bucket: data, prefix: cells/one}", objects);
        assert_eq!(ResolvedConfig::decode(&document).unwrap_err().code, crate::errors::INVALID_CONFIG);
    }
}

#[test]
fn a_cloud_node_refuses_the_retired_monitor_module() {
    let document = format!("{CLOUD}      modules: [!AzureMonitor {{connectionString: fixture}}]\n");
    let config = ResolvedConfig::decode(&document).unwrap();
    let error = config.spec(UNIX_EPOCH, sql_roles).err().unwrap();
    assert_eq!(error.code, rtdb_host_config::errors::INVALID_NODE_CONFIG);
}

#[test]
fn a_document_with_a_field_no_section_names_is_refused() {
    for document in [
        CLOUD.replace("registers: {bucket: registers}", "registers: {bucket: registers, prefix: cells/one}"),
        CLOUD.replace("    domain: pool\n", "    domain: pool\n    region: eu-north-1\n"),
        CLOUD.replace("    cache: /var/lib/rtdb/cache\n", "    cache: /var/lib/rtdb/cache\n    qCellMs: 10\n"),
        format!("{CLOUD}extra: true\n"),
        CLOUD.replace("      replicaKmsKeyArn: arn:aws:kms:eu-west-1:000000000000:key/mrk-0\n", "      replicaKmsKeyArn: arn:aws:kms:eu-west-1:000000000000:key/mrk-0\n    clientTls: {certificate: c.pem, privateKey: c.key}\n"),
    ] {
        assert_eq!(ResolvedConfig::decode(&document).unwrap_err().code, crate::errors::INVALID_CONFIG, "{document}");
    }
}

#[test]
fn a_cloud_deployment_keeps_its_keys_under_kms() {
    let files = CLOUD.replace(
        "    keys:\n      primaryBucket: keys\n      replicaBucket: replica\n      kmsKeyArn: arn:aws:kms:eu-north-1:000000000000:key/mrk-0\n      replicaKmsKeyArn: arn:aws:kms:eu-west-1:000000000000:key/mrk-0\n",
        "    keys: {directory: /var/lib/rtdb/keys}\n",
    );
    assert_eq!(ResolvedConfig::decode(&files).unwrap_err().code, crate::errors::INVALID_CONFIG);
    let regionless = CLOUD.replace("arn:aws:kms:eu-north-1:000000000000:key/mrk-0", "arn:aws:kms::000000000000:key/mrk-0");
    assert_eq!(ResolvedConfig::decode(&regionless).unwrap_err().code, crate::errors::INVALID_CONFIG);
    for region in ["eu-north-1", "eu-west-1"] {
        let one_key = CLOUD.replace(&format!("kms:{region}:000000000000:key/mrk-1"), &format!("kms:{region}:000000000000:key/mrk-0"));
        assert_ne!(one_key, CLOUD);
        assert_eq!(ResolvedConfig::decode(&one_key).unwrap_err().code, crate::errors::INVALID_DEPLOYMENT, "the log wraps under a key of its own");
    }
    let shared = CLOUD.replace("objects: {s3: {bucket: data", "objects: {s3: {bucket: keys");
    assert_eq!(ResolvedConfig::decode(&shared).unwrap_err().code, crate::errors::INVALID_DEPLOYMENT);
}

#[test]
fn bucket_refusals_report_the_first_conflict_in_role_order() {
    let document = CLOUD.replace("bucket: log-registers", "bucket: registers")
        .replace("primaryBucket: log-keys", "primaryBucket: ''");
    let shared = ResolvedConfig::decode(&document).unwrap_err();
    assert_eq!(shared.code, crate::errors::INVALID_DEPLOYMENT);
    assert_eq!(shared.message.as_deref(), Some("registers.bucket and log.registers.bucket both name the bucket registers. Each needs its own"));

    let empty = ResolvedConfig::decode(&document.replace("bucket: registers", "bucket: ''")).unwrap_err();
    assert_eq!(empty.code, crate::errors::INVALID_DEPLOYMENT);
    assert_eq!(empty.message.as_deref(), Some("registers.bucket names no bucket"));
}

#[test]
fn no_two_roles_of_a_cell_share_a_bucket() {
    let shipping = format!("    recoveryShipping: {{pool: recovery, class: standard, widthSeconds: 3600, windowSeconds: 14400, \
        shipperPeriodSeconds: 600, bucketPeriodSeconds: 300, servingBucket: serving, historyRoot: recovery, \
        poolSigners: {{app: {{present: '{SIGNER}'}}}}}}\n    metrics:");
    let document = CLOUD.replace("    metrics:", &shipping);
    ResolvedConfig::decode(&document).unwrap();
    let roles = [
        ("registers.bucket", "registers: {bucket: registers}", "registers"), ("keys.primaryBucket", "primaryBucket: keys", "keys"),
        ("log.registers.bucket", "registers: {bucket: log-registers}", "log-registers"),
        ("log.keys.primaryBucket", "primaryBucket: log-keys", "log-keys"), ("log.keys.replicaBucket", "replicaBucket: log-replica", "log-replica"),
        ("keys.replicaBucket", "replicaBucket: replica", "replica"), ("recoveryHistoryBucket", "recoveryHistoryBucket: history", "history"),
        ("objects.s3.bucket", "objects: {s3: {bucket: data", "data"), ("recoveryShipping.servingBucket", "servingBucket: serving", "serving"),
    ];
    for (at, (role, line, bucket)) in roles.iter().enumerate() {
        for (other, _, taken) in roles.iter().skip(at + 1) {
            let shared = document.replace(line, &line.replace(&format!(": {bucket}"), &format!(": {taken}")));
            assert_ne!(shared, document);
            let error = ResolvedConfig::decode(&shared).unwrap_err();
            assert_eq!(error.code, crate::errors::INVALID_DEPLOYMENT, "{role} and {other}");
            let message = error.message.unwrap_or_default();
            assert!(message.contains(role) && message.contains(other), "{message}");
        }
    }
}

#[test]
fn a_local_cell_lives_under_absolute_directories_on_loopback() {
    let config = ResolvedConfig::decode(&local(LOCAL_NODE)).unwrap();
    assert!(config.is_local());
    let Process::Node(node) = &config.process else { panic!("a node") };
    let ProcessSpec { role: Role::Node(sections), .. } = node.spec(&config.deployment, UNIX_EPOCH, sql_roles).unwrap() else {
        panic!("expected Role::Node");
    };
    assert!(sections.configuration.modules.is_empty());
    assert_eq!(sections.drain_within, Duration::from_secs(5));

    let relative = local(LOCAL_NODE).replace("keys: {directory: /var/lib/rtdb/keys}", "keys: {directory: keys}");
    assert_eq!(ResolvedConfig::decode(&relative).unwrap_err().code, crate::errors::INVALID_DEPLOYMENT);
    let wildcard = local(&LOCAL_NODE.replace("[::1]:3001", "[::]:3001"));
    assert_eq!(ResolvedConfig::decode(&wildcard).unwrap_err().code, crate::errors::INVALID_CONFIG);
    let advertised = local("  control: {operator: '[::1]:3006', peer: '[::1]:3005', legalErasureBound: P2D, advertiseHost: node.example}\n");
    assert_eq!(ResolvedConfig::decode(&advertised).unwrap_err().code, crate::errors::INVALID_CONFIG);
    let issued = local(LOCAL_NODE).replace(
        "identity: {certificate: /var/lib/rtdb/node.pem, privateKey: /var/lib/rtdb/node.key}",
        "identity: {issued: {url: 'https://issuer.example', caCertificate: pinned-ca}}",
    );
    assert_eq!(ResolvedConfig::decode(&issued).unwrap_err().code, crate::errors::INVALID_CONFIG, "a local cell holds a pre-issued identity");
}

const COMBINED_LOCAL: &str = "  local:
    controlIdentity: {certificate: /var/lib/rtdb/control.pem, privateKey: /var/lib/rtdb/control.key}
    control: {operator: '[::1]:3006', peer: '[::1]:3005', legalErasureBound: P2D}
    node: {peer: '[::1]:3001', cache: /var/lib/rtdb/cache, quotaBytes: 1024, maxRecordBytes: 64}
";

#[test]
fn process_local_builds_control_and_node_specs_under_one_local_deployment() {
    let config = ResolvedConfig::decode(&local(COMBINED_LOCAL)).unwrap();
    let Process::Local(process) = &config.process else { panic!("a combined local process") };
    assert_eq!(process.control_identity.certificate, PathBuf::from("/var/lib/rtdb/control.pem"));
    let (control, node) = process.specs(&config.deployment, UNIX_EPOCH, sql_roles).unwrap();
    let Role::Control(control) = control.role else { panic!("a control spec") };
    let Role::Node(node) = node.role else { panic!("a node spec") };
    assert_eq!(control.peer, "[::1]:3005".parse().unwrap());
    assert_eq!(node.peer, "[::1]:3001".parse().unwrap());
    assert_eq!(node.drain_within, Duration::from_secs(5));
}

#[test]
fn process_local_requires_loopback_listeners_an_absolute_control_identity_and_local_media() {
    for process in [
        COMBINED_LOCAL.replace("[::1]:3005", "[::]:3005"),
        COMBINED_LOCAL.replace("[::1]:3006", "[::]:3006"),
        COMBINED_LOCAL.replace("[::1]:3001", "[::]:3001"),
        COMBINED_LOCAL.replace("/var/lib/rtdb/control.key", "control.key"),
    ] {
        assert_eq!(ResolvedConfig::decode(&local(&process)).unwrap_err().code, crate::errors::INVALID_CONFIG);
    }
    let (cloud, _) = CLOUD.split_once("process:\n").unwrap();
    assert_eq!(ResolvedConfig::decode(&format!("{cloud}process:\n{COMBINED_LOCAL}")).unwrap_err().code, crate::errors::INVALID_CONFIG);
}

#[test]
fn a_local_node_serves_its_services_on_the_loopback_listener_it_names() {
    let spec = |node: &str| {
        let document = local(&LOCAL_NODE.replace("maxRecordBytes: 64", &format!("maxRecordBytes: 64{node}")));
        let ProcessSpec { role: Role::Node(sections), .. } = ResolvedConfig::decode(&document)?.spec(UNIX_EPOCH, sql_roles)? else { panic!("a node spec") };
        Ok::<_, Anomaly>(sections)
    };
    let sections = spec("").unwrap();
    assert_eq!(sections.local, None);
    assert!(sections.configuration.pgwire.is_some());
    assert!(sections.configuration.grpc.as_ref().is_some_and(|grpc| grpc.flight_sql.is_some()));

    let sections = spec(", local: {pgwire: '[::1]:5432', grpc: '127.0.0.1:0'}, engine: {flightSql: null}").unwrap();
    let listener = sections.local.unwrap();
    assert_eq!(listener.pgwire(), Some("[::1]:5432".parse().unwrap()));
    assert_eq!(listener.grpc(), Some("127.0.0.1:0".parse().unwrap()));
    assert!(sections.configuration.grpc.unwrap().flight_sql.is_none());

    let refused = |node: &str| spec(node).err().map(|error| error.code);
    assert_eq!(refused(", local: {pgwire: '[::]:5432'}"), Some(rtdb_host_config::errors::INVALID_NODE_CONFIG));
    assert_eq!(refused(", local: {grpc: '192.0.2.1:50051'}"), Some(rtdb_host_config::errors::INVALID_NODE_CONFIG));
    assert_eq!(refused(", local: {}"), Some(rtdb_host_config::errors::INVALID_NODE_CONFIG));
    assert_eq!(refused(", pgwire: off, local: {pgwire: '[::1]:5432'}"), Some(crate::errors::INVALID_CONFIG));
    assert_eq!(refused(", local: {pgwire: '[::1]:5432', tls: true}"), Some(crate::errors::INVALID_CONFIG));
    assert_eq!(refused(", engine: {server: {port: 5432}}"), Some(rtdb_host_config::errors::INVALID_NODE_CONFIG));
}

#[test]
fn only_a_local_deployment_node_serves_a_local_listener() {
    let document = CLOUD.replace("    maxNodes: 12\n", "    maxNodes: 12\n    local: {pgwire: '[::1]:5432'}\n");
    let refused = ResolvedConfig::decode(&document).and_then(|config| config.spec(UNIX_EPOCH, sql_roles)).err().map(|error| error.code);
    assert_eq!(refused, Some(crate::errors::INVALID_CONFIG));
}

#[test]
fn a_cell_process_configuration_refuses_ipv4_listeners_and_advertisements() {
    let code = rtdb_domain::errors::MEMBER_IPV4;
    for process in [
        "  node: {peer: '127.0.0.1:3001', cache: /var/lib/rtdb/cache, quotaBytes: 1024, maxRecordBytes: 64}\n",
        "  worker: {peer: '127.0.0.1:3002', cache: /var/lib/rtdb/cache}\n",
        "  follower: {peer: '[::ffff:127.0.0.1]:3001', cache: /var/lib/rtdb/cache}\n",
        "  ingress: {cell: test-cell, listen: '127.0.0.1:5432'}\n",
        "  control: {operator: '[::1]:3006', peer: '[::1]:3001', advertiseHost: 127.0.0.1, legalErasureBound: P2D}\n",
    ] {
        assert_eq!(ResolvedConfig::decode(&local(process)).unwrap_err().code, code);
    }
}

#[test]
fn a_pool_bounds_its_nodes_only_when_its_node_section_names_a_positive_maximum() {
    let sections = |extra: &str| {
        let config = ResolvedConfig::decode(&local(&LOCAL_NODE.replace("maxRecordBytes: 64", &format!("maxRecordBytes: 64{extra}"))))?;
        let ProcessSpec { role: Role::Node(sections), .. } = config.spec(UNIX_EPOCH, sql_roles)? else { panic!("expected Role::Node") };
        Ok::<_, Anomaly>(sections.max_nodes)
    };
    assert_eq!(sections("").unwrap(), None);
    assert_eq!(sections(", maxNodes: 4").unwrap(), std::num::NonZeroU32::new(4));
    assert!(sections(", maxNodes: 0").is_err(), "a pool of no nodes is no pool");
}

#[test]
fn a_node_uses_its_positive_follower_read_target() {
    let target = |extra: &str| {
        let config = ResolvedConfig::decode(&local(&LOCAL_NODE.replace("maxRecordBytes: 64", &format!("maxRecordBytes: 64{extra}"))))?;
        let ProcessSpec { role: Role::Node(sections), .. } = config.spec(UNIX_EPOCH, sql_roles)? else { panic!("expected Role::Node") };
        Ok::<_, Anomaly>(sections.follower_read_target)
    };
    assert_eq!(target("").unwrap(), None);
    assert_eq!(target(", followerReadTarget: 90").unwrap().unwrap().get(), 90);
    assert!(target(", followerReadTarget: 0").is_err());
}

#[test]
fn a_node_with_pgwire_off_runs_no_pgwire_service_and_names_no_engine_pgwire() {
    let configuration = |settings: &str| {
        let config = ResolvedConfig::decode(&CLOUD.replace("    engine:\n      pgwire: {maxConnections: 8}\n", settings))?;
        let ProcessSpec { role: Role::Node(sections), .. } = config.spec(UNIX_EPOCH, sql_roles)? else { panic!("expected Role::Node") };
        Ok::<_, Anomaly>(sections.configuration)
    };
    assert!(configuration("").unwrap().pgwire.is_some());
    assert_eq!(configuration("    pgwire: served\n    engine: {pgwire: {maxConnections: 8}}\n").unwrap().pgwire.unwrap().connections, 8);
    assert!(configuration("    pgwire: off\n").unwrap().pgwire.is_none());
    let invalid = |settings: &str| configuration(settings).err().map(|error| error.code);
    assert_eq!(invalid("    pgwire: off\n    engine: {pgwire: {maxConnections: 8}}\n"), Some(crate::errors::INVALID_CONFIG));
    assert_eq!(invalid("    pgwire: maybe\n"), Some(crate::errors::INVALID_CONFIG));
}

#[test]
fn a_worker_without_an_engine_cache_takes_its_sections_cache() {
    let config = ResolvedConfig::decode(&local("  worker: {peer: '[::1]:3002', cache: /var/lib/rtdb/worker}\n")).unwrap();
    let Process::Worker(worker) = &config.process else { panic!("a worker") };
    let cache = worker.configuration(UNIX_EPOCH, sql_roles).unwrap().disk_cache.unwrap();
    assert_eq!((cache.path.as_path(), cache.maximum_bytes), (std::path::Path::new("/var/lib/rtdb/worker"), Some(WORKER_CACHE_BYTES)));
    let ProcessSpec { role: Role::Worker(sections), .. } = config.spec(UNIX_EPOCH, sql_roles).unwrap() else { panic!("expected Role::Worker") };
    assert_eq!(sections.peer, "[::1]:3002".parse().unwrap());
    for retired in ["listen: '[::1]:3002'", "peer: '[::1]:3002', peerCachePort: 3003"] {
        assert!(ResolvedConfig::decode(&local(&format!("  worker: {{{retired}, cache: /var/lib/rtdb/worker}}\n"))).is_err(), "{retired}");
    }
}

#[test]
fn a_follower_config_produces_a_read_follower_spec_and_refuses_an_unknown_field() {
    let config = ResolvedConfig::decode(&local("  follower: {peer: '[::1]:3006', cache: /var/lib/rtdb/follower, maxFollowed: 8}\n")).unwrap();
    let ProcessSpec { role: Role::Follower(sections), .. } = config.spec(UNIX_EPOCH, sql_roles).unwrap() else { panic!("expected Role::Follower") };
    assert_eq!(sections.peer, "[::1]:3006".parse().unwrap());
    assert_eq!(sections.cache_dir, std::path::Path::new("/var/lib/rtdb/follower"));
    assert_eq!(sections.max_followed, 8);
    assert!(ResolvedConfig::decode(&local("  follower: {peer: '[::1]:3006', cache: /var/lib/rtdb/follower, nativeFollower: true}\n")).is_err());
}

#[test]
fn ingress_refuses_flight_listen_as_an_unknown_field() {
    let refused = ResolvedConfig::decode(&local("  ingress: {cell: test-cell, listen: '[::1]:5432', flightListen: '[::1]:50051'}\n")).unwrap_err();
    assert_eq!(refused.code, crate::errors::INVALID_CONFIG);
    assert!(refused.to_string().contains("unknown field `flightListen`"), "{refused}");
}

#[test]
fn ingress_and_control_configs_produce_their_role_specs() {
    let ingress = ResolvedConfig::decode(&local("  ingress: {cell: test-cell, listen: '[::1]:5432'}\n")).unwrap();
    let ProcessSpec { role: Role::Ingress(sections), .. } = ingress.spec(UNIX_EPOCH, sql_roles).unwrap() else { panic!("expected Role::Ingress") };
    assert_eq!(sections.cell.as_str(), "test-cell");
    assert_eq!(sections.listen, "[::1]:5432".parse().unwrap());

    let control = ResolvedConfig::decode(&local("  control: {operator: '[::1]:3006', peer: '[::1]:3005', legalErasureBound: P2D}\n")).unwrap();
    let ProcessSpec { role: Role::Control(sections), .. } = control.spec(UNIX_EPOCH, sql_roles).unwrap() else { panic!("expected Role::Control") };
    assert_eq!(sections.peer, "[::1]:3005".parse().unwrap());
    assert_eq!(sections.operator, "[::1]:3006".parse().unwrap());
    assert_eq!(sections.assignment_root, None);
    assert!(sections.genesis_databases.is_empty());
    assert_eq!(sections.legal_erasure_bound, std::time::Duration::from_secs(2 * 86_400), "the control process states the deployment's bound");
}

/// K11: a control process states the deployment's legal erasure bound or does not start; it inherits no default.
#[test]
fn a_control_config_without_a_legal_erasure_bound_refuses_to_start() {
    let missing = ResolvedConfig::decode(&local("  control: {operator: '[::1]:3006', peer: '[::1]:3005'}\n")).unwrap_err();
    assert_eq!(missing.code, crate::errors::INVALID_CONFIG);
    for refused in ["P", "PT", "30 days", "PT0S"] {
        let config = ResolvedConfig::decode(&local(&format!("  control: {{operator: '[::1]:3006', peer: '[::1]:3005', legalErasureBound: '{refused}'}}\n"))).unwrap();
        let Err(error) = config.spec(UNIX_EPOCH, sql_roles) else { panic!("accepted {refused}") };
        assert_eq!(error.code, crate::errors::INVALID_CONFIG, "{refused}");
    }
}

#[test]
fn a_control_config_takes_its_metric_modules_and_no_other_engine_setting() {
    let control = |engine: &str| ResolvedConfig::decode(&local(&format!(
        "  control:\n    peer: '[::1]:3005'\n    operator: '[::1]:3006'\n    legalErasureBound: P2D\n    engine:{engine}\n",
    ))).and_then(|config| config.spec(UNIX_EPOCH, sql_roles));
    let modules = |engine: &str| {
        let ProcessSpec { role: Role::Control(sections), .. } = control(engine).unwrap() else { panic!("expected Role::Control") };
        sections.modules
    };
    assert!(modules("").is_empty());
    let otlp = modules("\n      modules:\n        - !Otlp\n          endpoint: http://[::1]:9090/api/v1/otlp/v1/metrics\n          interval: PT1M");
    assert!(matches!(otlp.as_slice(), [rtdb_telemetry::settings::ModuleSettings::Otlp(_)]));
    assert!(format!("{otlp:?}").contains("http://[::1]:9090/api/v1/otlp/v1/metrics"));
    assert!(control(" {statementTimeout: PT1S}").is_err());
}

#[test]
fn a_control_config_carries_the_cells_configured_access_in_the_node_authn_shape() {
    let realm = rtdb_domain::names::CellName::try_from("local".to_owned()).unwrap();
    let node = |authn: &str| NodeConfiguration::from_engine(rtdb_host_config::config::yaml::parse_yaml(authn).unwrap(), UNIX_EPOCH).unwrap()
        .auth.policy_digest(&realm).unwrap();
    let omitted = ResolvedConfig::decode(&local("  control: {operator: '[::1]:3006', peer: '[::1]:3005', legalErasureBound: P2D}\n")).unwrap();
    let ProcessSpec { role: Role::Control(sections), .. } = omitted.spec(UNIX_EPOCH, sql_roles).unwrap() else { panic!("expected Role::Control") };
    assert_eq!(sections.configured_access.policy_digest(&realm).unwrap(), node("{}"), "omission is the default engine authn");

    let control = ResolvedConfig::decode(&local(concat!(
        "  control:\n",
        "    peer: '[::1]:3005'\n    operator: '[::1]:3006'\n",
        "    legalErasureBound: P2D\n",
        "    configuredAccess: !SingleRootUser {insecureLocal: true}\n",
    ))).unwrap();
    let ProcessSpec { role: Role::Control(sections), .. } = control.spec(UNIX_EPOCH, sql_roles).unwrap() else { panic!("expected Role::Control") };
    let digest = sections.configured_access.policy_digest(&realm).unwrap();
    assert_eq!(digest, node("authn: !SingleRootUser {password: node-secret}"), "secrets do not enter the recorded digest");
    assert_ne!(digest, node("{}"));

    let malformed = ResolvedConfig::decode(&local("  control: {operator: '[::1]:3006', peer: '[::1]:3005', legalErasureBound: P2D, configuredAccess: !Unknown {}}\n"))
        .and_then(|config| config.spec(UNIX_EPOCH, sql_roles));
    assert!(malformed.is_err());
}

#[test]
fn node_and_control_apply_the_same_membership_script() {
    let access = "!UserList {users: {alice: {incarnation: 00000000-0000-0000-0000-000000000001, password: !BCrypt encoded}}, roles: {reader: {db: {access: READ}}}, memberships: 'GRANT reader TO alice'}";
    let realm = rtdb_domain::names::CellName::try_from("local".to_owned()).unwrap();
    let control = local(&format!("  control:\n    peer: '[::1]:3005'\n    operator: '[::1]:3006'\n    legalErasureBound: P2D\n    configuredAccess: {access}\n"));
    let node = local(&format!("  node:\n    peer: '[::1]:3001'\n    cache: /var/lib/rtdb/cache\n    quotaBytes: 1024\n    maxRecordBytes: 64\n    engine:\n      authn: {access}\n"));
    let spec = |document: &str| ResolvedConfig::decode(document).unwrap().spec(UNIX_EPOCH, sql_roles);
    let Role::Control(cell) = spec(&control).unwrap().role else { panic!() };
    let Role::Node(server) = spec(&node).unwrap().role else { panic!() };
    assert_eq!(cell.configured_access.policy_digest(&realm).unwrap(), server.configuration.auth.policy_digest(&realm).unwrap());
    for document in [node, control] {
        assert!(spec(&document.replace("GRANT reader TO alice", "SELECT 1")).is_err());
    }
}

/// RFC 8032 test 1's Ed25519 public key as base64 DER SubjectPublicKeyInfo.
const ASSIGNMENT_KEY: &str = "MCowBQYDK2VwAyEA11qYAYKxCrfVS/7TyWQHOg7hcvPapiMlrwIaaPcHURo=";

#[test]
fn a_control_config_carries_the_cells_assignment_root_key_and_refuses_one_that_is_not_spki() {
    let control = ResolvedConfig::decode(&local(&format!("  control: {{operator: '[::1]:3006', peer: '[::1]:3005', legalErasureBound: P2D, assignmentRoot: '{ASSIGNMENT_KEY}'}}\n"))).unwrap();
    let ProcessSpec { role: Role::Control(sections), .. } = control.spec(UNIX_EPOCH, sql_roles).unwrap() else { panic!("expected Role::Control") };
    let root = sections.assignment_root.expect("the deployment's assignment root");
    assert_eq!(root, AssignmentRoot::try_from(ASSIGNMENT_KEY.to_owned()).unwrap());
    assert_eq!(sections.clock_bounds, rtdb_domain::lapse::ClockBounds::DEFAULT);
    for refused in ["not-base64!", "AAAA"] {
        assert!(ResolvedConfig::decode(&local(&format!("  control: {{operator: '[::1]:3006', peer: '[::1]:3005', legalErasureBound: P2D, assignmentRoot: '{refused}'}}\n"))).is_err(), "{refused}");
    }

    let wide_yaml = local("  control: {operator: '[::1]:3006', peer: '[::1]:3005', legalErasureBound: P2D}\n")
        .replace(
            "keepers: {zones: [euw1-az1], quietMs: 1000}",
            "keepers: {zones: [euw1-az1], quietMs: 1000, clockBounds: {maxBehindUs: 120000000, maxAheadUs: 120000000, maxRatePpm: 500}}",
        );
    let wide_control = ResolvedConfig::decode(&wide_yaml).unwrap();
    let ProcessSpec { role: Role::Control(wide_sections), .. } = wide_control.spec(UNIX_EPOCH, sql_roles).unwrap() else { panic!("expected Role::Control") };
    assert_eq!(
        wide_sections.clock_bounds,
        rtdb_domain::lapse::ClockBounds::new(120_000_000, 120_000_000, 500).unwrap(),
    );
}

#[test]
fn only_secret_engine_fields_accept_secret_refs_against_the_supplied_environment() {
    use std::collections::BTreeMap;
    use crate::secret::Environment;

    let secret_dir = tempfile::tempdir().unwrap();
    let pw_file = secret_dir.path().join("root.pw");
    std::fs::write(&pw_file, "file-secret\n").unwrap();

    let with_env_secret = CLOUD.replace(
        "      pgwire: {maxConnections: 8}\n",
        "      pgwire: {maxConnections: 8}\n      authn: !SingleRootUser {password: {env: ROOT_PW}}\n",
    );
    // Default ResolvedConfig::decode passes an empty environment map, refusing SecretRef::Env.
    assert_eq!(ResolvedConfig::decode(&with_env_secret).unwrap_err().code, rtdb_deploy_config::secret::INVALID_SECRET_REF);

    let env = Environment::from_map(BTreeMap::from([("ROOT_PW".into(), "env-secret".into())]));
    let decoded = ResolvedConfig::decode_with_environment(&with_env_secret, &env).unwrap();
    let Process::Node(node) = &decoded.process else { panic!("expected node") };
    let Yaml::Tagged(authn) = node.engine.get("authn").unwrap() else { panic!("expected tagged authn") };
    assert_eq!(authn.value.get("password").and_then(Yaml::as_str), Some("env-secret"));
    assert!(decoded.spec(UNIX_EPOCH, sql_roles).is_ok());

    let with_file_secret = CLOUD.replace(
        "      pgwire: {maxConnections: 8}\n",
        &format!("      pgwire: {{maxConnections: 8}}\n      authn: !SingleRootUser {{password: {{file: {}}}}}\n", pw_file.display()),
    );
    let decoded = ResolvedConfig::decode(&with_file_secret).unwrap();
    let Process::Node(node) = &decoded.process else { panic!("expected node") };
    let Yaml::Tagged(authn) = node.engine.get("authn").unwrap() else { panic!("expected tagged authn") };
    assert_eq!(authn.value.get("password").and_then(Yaml::as_str), Some("file-secret"));
    assert!(decoded.spec(UNIX_EPOCH, sql_roles).is_ok());

    // Non-secret fields refuse !Env and !File even when the variable exists in the environment map.
    let non_secret = CLOUD.replace(
        "      pgwire: {maxConnections: 8}\n",
        "      pgwire: {maxConnections: !Env CONNECTIONS}\n",
    );
    let env_with_host = Environment::from_map(BTreeMap::from([("CONNECTIONS".into(), "8".into())]));
    assert_eq!(ResolvedConfig::decode_with_environment(&non_secret, &env_with_host).unwrap_err().code, rtdb_deploy_config::secret::INVALID_SECRET_REF);
}

#[test]
fn cloud_objects_bind_azure_and_gcs_without_changing_key_media() {
    for location in ["azure: {storageAccount: account, container: data", "gcs: {projectId: project, bucket: data"] {
        let document = CLOUD.replace("s3: {bucket: data, prefix: cells/one", &format!("{location}, tokenFile: /run/token, caCertificate: pinned-ca"));
        let config = ResolvedConfig::decode(&document).unwrap();
        let Deployment::Cloud(cloud) = config.deployment else { panic!() };
        assert_eq!(cloud.keys.primary_bucket, "keys");
        assert!(ResolvedConfig::decode(&document.replace("/run/token", "relative")).is_err());
    }
}
