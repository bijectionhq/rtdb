use rtdb_keys::{pool_keys::POOL_SIGNER, names::directory, session_state::SESSION_STATE};
use rtdb_storage_encoding::ordered_hex::hex_bytes;
use serde_json::Value;

use super::super::{Policy, Root, concrete, tests::{covers, facts, statement, strings}};

fn section(pool: Option<&str>, name: &str) -> Vec<Value> {
    let root = if pool.is_some() { Root::Pool } else { Root::Cell };
    concrete(Policy::KeyHome(root), &facts(pool)).unwrap()[name].as_array().unwrap_or_else(|| panic!("no section {name} in {root:?}")).clone()
}

/// An object of the storage domain `d1` in RTDB's first bucket.
fn rtdb(path: &str) -> String { format!("arn:aws:s3:::cell-keys/keys/d1/{path}") }

fn names(statement: &Value, action: &str, resource: &str) -> bool {
    let reaches = |field: &str| strings(&statement[field]).iter().any(|pattern| covers(pattern, resource));
    strings(&statement["Action"]).iter().any(|pattern| pattern == action)
        && if statement.get("NotResource").is_some() { !reaches("NotResource") } else { reaches("Resource") }
}

/// The names of the statements that let the act pass, or none if one of them refuses it.
fn allowed(statements: &[Value], action: &str, resource: &str) -> Vec<String> {
    let named = statements.iter().filter(|statement| names(statement, action, resource)).collect::<Vec<_>>();
    if named.iter().any(|statement| statement["Effect"] == "Deny") { return Vec::new(); }
    named.iter().map(|statement| statement["Sid"].as_str().unwrap().to_owned()).collect()
}

/// One key of each kind in RTDB's home and an opaque object in the log's.
fn keys() -> [(&'static str, String); 9] {
    let (lineage, tokens) = ("a".repeat(32), "b".repeat(64));
    [
        ("lineage", rtdb(&format!("{}/{lineage}", directory::LINEAGES))),
        ("custody", rtdb(&format!("{}/{lineage}/{}/o/g", directory::LINEAGES, directory::CUSTODY))),
        ("keyring", rtdb(&format!("{}/{lineage}/r", directory::KEYRINGS))),
        ("lineage KEK", rtdb(&format!("{}/c1/p1", directory::LINEAGE_KEKS))),
        ("tokens", rtdb(&format!("{tokens}/00000000000000000001"))),
        ("recovery", rtdb(&format!("{}/{tokens}/00000000000000000001", directory::RECOVERY_KEYS))),
        ("due signing", rtdb(&format!("{}/1", POOL_SIGNER.directory("c1", "p1")))),
        ("session state", rtdb(&format!("{}/1", SESSION_STATE.directory("c1", "p1")))),
        ("log object", "arn:aws:s3:::cell-log-keys/opaque".to_owned()),
    ]
}

fn reached(statements: &[Value], action: &str) -> Vec<&'static str> {
    keys().into_iter().filter(|(_, key)| !allowed(statements, action, key).is_empty()).map(|(kind, _)| kind).collect()
}

#[test]
fn each_role_reads_and_writes_the_keys_of_its_work_alone() {
    let of = |name| section(None, name);
    let node = [of("node"), of("node_retirement"), section(Some("p1"), "node")].concat();
    let follower = [of("follower"), section(Some("p1"), "follower")].concat();
    let every = ["lineage", "custody", "keyring", "lineage KEK", "tokens", "recovery", "due signing", "session state"];
    assert_eq!(reached(&node, "s3:GetObject"), every);
    assert_eq!(reached(&node, "s3:PutObject"), every.into_iter().filter(|kind| *kind != "due signing").collect::<Vec<_>>());
    assert_eq!(reached(&follower, "s3:GetObject"), every);
    assert!(reached(&follower, "s3:PutObject").is_empty());
    assert_eq!(reached(&of("worker"), "s3:GetObject"), ["lineage", "keyring", "lineage KEK", "tokens"]);
    assert_eq!(reached(&of("worker"), "s3:PutObject"), ["keyring"]);
    assert_eq!(reached(&of("control"), "s3:GetObject"), ["due signing"]);
    assert_eq!(reached(&of("control"), "s3:PutObject"), ["due signing"]);
    assert_eq!(reached(&of("recovery_source"), "s3:GetObject"), ["lineage", "custody", "recovery"]);
    for statements in [node, follower, of("worker"), of("control")] {
        assert!(reached(&statements, "s3:DeleteObject").is_empty());
    }
}

#[test]
fn a_node_replaces_only_keyrings_and_the_keys_that_it_retires() {
    let node = [section(None, "node"), section(None, "node_retirement"), section(Some("p1"), "node")].concat();
    let replacements = node.iter().filter(|statement| statement["Condition"]["Null"]["s3:if-match"] == "false").cloned().collect::<Vec<_>>();
    assert_eq!(reached(&replacements, "s3:PutObject"), ["lineage", "custody", "keyring", "tokens", "recovery"]);
}

#[test]
fn the_logs_buckets_answer_a_node_and_a_follower_two_questions_and_no_worker() {
    let bucket = "arn:aws:s3:::cell-log-keys";
    for name in ["node_open", "follower", "member_node", "member_follower"] {
        let asked = section(None, name).into_iter()
            .filter(|statement| statement["Effect"] == "Allow" && strings(&statement["Resource"]).iter().any(|resource| resource == bucket))
            .flat_map(|statement| strings(&statement["Action"])).collect::<Vec<_>>();
        assert_eq!(asked, ["s3:GetReplicationConfiguration", "s3:GetBucketObjectLockConfiguration"], "{name}");
    }
    for name in ["worker", "member_worker"] {
        assert!(section(None, name).iter().all(|rule| !strings(&rule["Resource"]).iter().any(|resource| resource == bucket)));
    }
}

#[test]
fn node_deletes_and_worker_reads_are_denied_across_both_log_key_buckets() {
    let homes = facts(None).key_home;
    for (name, sid, actions, path) in [
        ("node_retirement", "KeyHomesNeverDelete", ["s3:DeleteObject", "s3:DeleteObjectVersion"], "*"),
        ("worker", "WorkersReadNoLogOrCustodyKeys", ["s3:GetObject", "s3:GetObjectVersion"], "lineage/*/custody/*"),
        ("member_worker", "WorkersReadNoLogOrCustodyKeys", ["s3:GetObject", "s3:GetObjectVersion"], "lineage/*/custody/*"),
    ] {
        let denial = statement(&section(None, name), sid);
        assert_eq!(denial["Effect"], "Deny");
        assert_eq!(strings(&denial["Action"]), actions);
        let expected = homes.key_buckets.iter().map(|bucket| format!("{bucket}/keys/d1/{path}"))
            .chain(homes.log_key_buckets.iter().map(|bucket| format!("{bucket}/*"))).collect::<Vec<_>>();
        assert_eq!(strings(&denial["Resource"]), expected, "{name}");
        assert!(denial.get("Condition").is_none());
    }
}

#[test]
fn every_put_that_a_role_may_send_creates_or_replaces_what_it_read() {
    for (root, pool) in [(Root::Cell, None), (Root::Pool, Some("p1"))] {
        let sections = concrete(Policy::KeyHome(root), &facts(pool)).unwrap();
        for statement in sections.as_object().unwrap().values().flat_map(|statements| statements.as_array().unwrap()) {
            if statement["Effect"] == "Allow" && strings(&statement["Action"]).iter().any(|action| action == "s3:PutObject") {
                let condition = &statement["Condition"];
                assert!(condition["StringEquals"]["s3:if-none-match"] == "*" || condition["Null"]["s3:if-match"] == "false", "{statement}");
            }
        }
    }
}

#[test]
fn a_pools_own_keys_are_those_of_no_other_pool() {
    for statement in [section(Some("p1"), "node"), section(Some("p1"), "follower")].concat() {
        for pattern in strings(&statement["Resource"]) {
            for foreign in ["p2", "p12"] {
                assert!(!covers(&pattern, &rtdb(&format!("{}/1", POOL_SIGNER.directory("c1", foreign)))), "{statement}");
                assert!(!covers(&pattern, &rtdb(&format!("{}/1", SESSION_STATE.directory("c1", foreign)))), "{statement}");
            }
        }
    }
}

#[test]
fn control_wraps_due_signing_keys_and_no_other_key() {
    let wrap = statement(&section(None, "control"), "WrapDueSigningKeys");
    let pattern = wrap["Condition"]["StringLike"][format!("kms:EncryptionContext:{}", rtdb_keys::custody::WRAPPING_CONTEXT)].as_str().unwrap().to_owned();
    let context = |start: &[u8], path: &str| hex_bytes(&[start, path.as_bytes()].concat());
    assert!(covers(&pattern, &context(POOL_SIGNER.context_start(), "keys/d1/due-signing/v1/c1/p1/1")));
    assert!(!covers(&pattern, &context(SESSION_STATE.context_start(), "keys/d1/session-state/v1/c1/p1/1")));
    assert_eq!(wrap["Condition"]["StringEquals"]["kms:EncryptionContext:scope"], "d1");
}

#[test]
fn the_key_buckets_refuse_a_worker_and_control_what_they_do_not_write() {
    let boundary = section(None, "put_boundary");
    let refused = |sid| {
        let denial = statement(&boundary, sid);
        assert_eq!((&denial["Effect"], &denial["Principal"]), (&Value::from("Deny"), &Value::from("*")));
        keys().into_iter().filter(|(_, key)| !names(&denial, "s3:PutObject", key)).map(|(kind, _)| kind).collect::<Vec<_>>()
    };
    assert_eq!(refused("DenyWorkerPutOutsideKeyrings"), ["keyring"]);
    assert_eq!(refused("DenyControlPutOutsideDueSigning"), ["due signing"]);
}

#[test]
fn a_member_role_holds_what_the_home_role_of_its_kind_holds() {
    for (member, home, pool) in [
        ("member_node", ["node", "node_retirement"].as_slice(), Some("node")),
        ("member_worker", ["worker"].as_slice(), None),
        ("member_follower", ["follower"].as_slice(), Some("follower")),
    ] {
        let mut home = home.iter().flat_map(|name| section(None, name)).collect::<Vec<_>>();
        home.extend(pool.into_iter().flat_map(|name| section(Some("p1"), name)));
        let member = serde_json::to_string(&section(None, member)).unwrap().replace(super::super::MEMBER_POOL, "p1");
        let member = serde_json::from_str::<Vec<Value>>(&member).unwrap();
        for action in ["s3:GetObject", "s3:PutObject"] {
            assert_eq!(reached(&member, action), reached(&home, action), "{action}");
        }
    }
}

#[test]
fn a_partner_unwraps_with_the_lost_cells_key_and_wraps_nothing() {
    for statement in [section(None, "recovery_source"), section(None, "partner_key")].concat() {
        let uses = strings(&statement["Action"]).into_iter().filter(|action| action.starts_with("kms:")).collect::<Vec<_>>();
        assert!(uses.is_empty() || uses == ["kms:Decrypt"], "{statement}");
    }
    let outside = statement(&section(None, "partner_bucket"), "DenyRecoveryPartnersOutsideSourceKeys");
    let open = keys().into_iter().filter(|(_, key)| !names(&outside, "s3:GetObject", key)).map(|(kind, _)| kind).collect::<Vec<_>>();
    assert_eq!(open, ["lineage", "custody", "recovery"]);
}
