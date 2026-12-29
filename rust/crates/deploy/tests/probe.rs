use std::time::UNIX_EPOCH;
use rtdb_host_config::config::sql_roles;

use rtdb_deploy::config::{LocalSpec, ResolvedConfig};
use rtdb_deploy_config::Process;

fn local(process: &str) -> String {
    format!("deployment:
  local:
    directory: /var/lib/rtdb
    trust: /var/lib/rtdb/trust.pem
    identity: {{certificate: /var/lib/rtdb/node.pem, privateKey: /var/lib/rtdb/node.key}}
    keepers: {{zones: [euw1-az1], quietMs: 1000}}
    domain: local
    keys: {{directory: /var/lib/rtdb/keys}}
process:
  {process}
")
}

const NODE: &str = "peer: '[::1]:3001', cache: /var/lib/rtdb/cache, quotaBytes: 1024, maxRecordBytes: 64";
const CONTROL: &str = "peer: '[::1]:3005', operator: '[::1]:3006', legalErasureBound: P2D";

#[test]
fn each_role_accepts_one_optional_process_probe() {
    for (role, fields) in [
        ("node", NODE),
        ("worker", "peer: '[::1]:3002', cache: /var/lib/rtdb/worker"),
        ("follower", "peer: '[::1]:3006', cache: /var/lib/rtdb/follower"),
        ("control", CONTROL),
        ("ingress", "cell: test-cell, listen: '[::1]:6432'"),
    ] {
        let config = |extra: &str| ResolvedConfig::decode(&local(&format!("{role}: {{{fields}{extra}}}")));
        assert!(config("").unwrap().spec(UNIX_EPOCH, sql_roles).unwrap().probe.is_none());
        let spec = config(", probe: '[::1]:8080'").unwrap().spec(UNIX_EPOCH, sql_roles).unwrap();
        assert_eq!(spec.probe, Some("[::1]:8080".parse().unwrap()), "{role}");
        for invalid in ["'[::]:8080'", "'[::1]:65536'", "{port: 8080}", "['[::1]:8080', '[::1]:8081']"] {
            assert!(config(&format!(", probe: {invalid}")).is_err(), "{role} {invalid}");
        }
    }
}

#[test]
fn combined_local_process_owns_one_probe_on_its_node() {
    let document = local(&format!("local:
    probe: '[::1]:0'
    controlIdentity: {{certificate: /var/lib/rtdb/control.pem, privateKey: /var/lib/rtdb/control.key}}
    control: {{{CONTROL}}}
    node: {{{NODE}}}"));
    let config = ResolvedConfig::decode(&document).unwrap();
    let Process::Local(process) = config.process else { panic!("expected local process") };
    let (control, node) = process.specs(&config.deployment, UNIX_EPOCH, sql_roles).unwrap();
    assert!(control.probe.is_none());
    assert_eq!(node.probe, Some("[::1]:0".parse().unwrap()));
    for fields in [NODE, CONTROL] {
        assert!(ResolvedConfig::decode(&document.replace(fields, &format!("{fields}, probe: '[::1]:8081'"))).is_err());
    }
}

#[test]
fn hosted_engine_refuses_listener_keys() {
    for field in ["healthz: null", "healthz: {port: 0}", "probe: '[::1]:8081'"] {
        let document = local(&format!("node: {{{NODE}, engine: {{{field}}}}}"));
        assert!(ResolvedConfig::decode(&document).and_then(|config| config.spec(UNIX_EPOCH, sql_roles)).is_err(), "{field}");
    }
}

#[test]
fn control_requires_separate_peer_and_operator_listeners() {
    for listeners in [
        "listen: '[::1]:3005'",
        "peer: '[::1]:3005'",
        "operator: '[::1]:3006'",
        "peer: '[::1]:3005', operator: '[::1]:3005'",
        "peer: '[::1]:3005', operator: '[::]:3006'",
        "peer: '[::1]:3005', operator: '127.0.0.1:3006'",
    ] {
        let document = local(&format!("control: {{{listeners}, legalErasureBound: P2D}}"));
        assert!(ResolvedConfig::decode(&document).is_err(), "{listeners}");
    }
}
