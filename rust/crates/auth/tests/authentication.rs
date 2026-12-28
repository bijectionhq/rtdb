use std::collections::BTreeMap;
use std::sync::Arc;

use rtdb_auth::*;
use rtdb_budget::memory::MemoryBudget;
use rtdb_value::timestamp::Timestamp;

async fn open(config: AuthConfig) -> Arc<Authenticator> {
    Authenticator::open(config, MemoryBudget::new(128 << 20), rtdb_effects::system::monotonic(), None).await.unwrap()
}

#[test]
fn routing_preserves_unknown_address_rejection_before_a_looser_rule() {
    let rules = vec![MethodRule { method: Method::Password, user: Some("alice".into()), remote_address: Some(AddressBlock::parse("127.0.0.1").unwrap()) }, MethodRule::any(Method::Trust)];
    assert_eq!(method_for(&rules, Some("alice"), None), None);
    assert_eq!(method_for(&rules, Some("bob"), None), Some(Method::Trust));
    assert_eq!(method_for(&rules, Some("alice"), Some("127.0.0.1")), Some(Method::Password));
    assert_eq!(method_for(&rules, Some("alice"), Some("192.0.2.1")), Some(Method::Trust));
    assert_eq!(method_for(&[], None, None), None);
}

fn rule(method: Method, address: &str) -> MethodRule { MethodRule { method, user: None, remote_address: Some(AddressBlock::parse(address).unwrap()) } }

#[test]
fn a_rule_naming_a_cidr_block_matches_every_caller_inside_it() {
    let rules = [rule(Method::Trust, "10.0.0.0/8"), rule(Method::Trust, "172.16.0.0/12"), MethodRule::any(Method::Password)];
    assert_eq!(method_for(&rules, Some("alice"), Some("10.1.2.3")), Some(Method::Trust));
    assert_eq!(method_for(&rules, Some("alice"), Some("11.0.0.1")), Some(Method::Password));
    assert_eq!(method_for(&rules, Some("alice"), Some("172.31.255.255")), Some(Method::Trust));
    assert_eq!(method_for(&rules, Some("alice"), Some("172.32.0.0")), Some(Method::Password));
    assert_eq!(method_for(&[rule(Method::Trust, "0.0.0.0/0"), MethodRule::any(Method::Password)], None, Some("203.0.113.9")), Some(Method::Trust));
}

#[test]
fn decimal_prefixes_preserve_place_value_and_leading_zeroes() {
    let local = AddressBlock::parse("192.0.2.0/024").unwrap();
    assert!(local.contains("192.0.2.255".parse().unwrap()));
    assert!(!local.contains("192.0.3.0".parse().unwrap()));
    let pair = AddressBlock::parse("2001:db8::/127").unwrap();
    assert!(pair.contains("2001:db8::1".parse().unwrap()));
    assert!(!pair.contains("2001:db8::2".parse().unwrap()));
    assert!(AddressBlock::parse("::/0012").is_err());
}

#[test]
fn ipv6_rules_match_the_callers_address_whichever_form_either_is_written_in() {
    let fallback = MethodRule::any(Method::Password);
    for (address, caller) in [("::1", "0:0:0:0:0:0:0:1"), ("0:0:0:0:0:0:0:1", "::1"), ("2001:db8::/32", "2001:0db8:ffff::1"), ("fe80::/10", "febf::1")] {
        assert_eq!(method_for(&[rule(Method::Trust, address), fallback.clone()], None, Some(caller)), Some(Method::Trust), "{address} against {caller}");
    }
    assert_eq!(method_for(&[rule(Method::Trust, "2001:db8::/32"), fallback.clone()], None, Some("2001:db9::1")), Some(Method::Password));
}

#[test]
fn an_ipv4_rule_matches_an_ipv4_mapped_caller_and_never_another_ipv6_one() {
    let rules = [rule(Method::Trust, "10.0.0.0/8"), MethodRule::any(Method::Password)];
    assert_eq!(method_for(&rules, None, Some("::ffff:10.1.2.3")), Some(Method::Trust));
    assert_eq!(method_for(&rules, None, Some("::a01:203")), Some(Method::Password));
    assert_eq!(method_for(&[rule(Method::Trust, "::ffff:10.0.0.0/8"), MethodRule::any(Method::Password)], None, Some("10.1.2.3")), Some(Method::Trust));
}

#[test]
fn a_caller_address_that_is_not_an_ip_literal_stops_at_the_first_address_rule() {
    let rules = [rule(Method::Password, "10.0.0.0/8"), MethodRule::any(Method::Trust)];
    assert_eq!(method_for(&rules, None, Some("localhost")), None);
}

#[test]
fn a_malformed_remote_address_is_rejected_rather_than_never_matching() {
    for address in ["10.0.0.0/33", "::/129", "10.0.0.0/-0", "10.0.0.0/+8", "10.0.0.0/", "10.0.0/8", "fe80::1%eth0", "localhost", "x:1", "::ffff:0:0/96", ""] {
        let error = AddressBlock::parse(address).unwrap_err();
        assert_eq!(error.code.name, "rtdb.auth/invalid-remote-address", "{address}");
    }
}

#[tokio::test]
async fn root_password_changes_method_without_granting_another_user_root() {
    let auth = open(AuthConfig::SingleRootUser { password: Secret::new("root-password") }).await;
    assert_eq!(auth.method_for(Some("anyone"), None), Some(Method::Password));
    assert!(auth.verify_password("alice", "root-password").await.is_err());
    assert!(auth.verify_password("rtdb", "wrong").await.is_err());
    let principal = auth.verify_password("rtdb", "root-password").await.unwrap();
    assert_eq!(principal.user_id(), Some("rtdb"));
    principal.revalidate(Timestamp(i64::MAX)).await.unwrap();
    let trust = open(AuthConfig::InsecureLocalRoot).await;
    assert!(trust.verify_password("rtdb", "").await.is_err());
    let MethodOutcome::Named(name) = trust.trust_outcome(None, Some("127.0.0.1")).unwrap() else {
        panic!("trust must name the configured root account");
    };
    let named = trust.configured_named(name.who().clone()).unwrap();
    assert_eq!(named.configured_account(), principal.configured_account());
    assert_eq!(named.rights_on("rtdb"), principal.rights_on("rtdb"));
    assert!(named.proved_account().is_none());
    assert!(named.tenant_member().is_none());
    let owner = trust.authenticate_default_trust().unwrap();
    assert!(owner.proved_account().is_none());
    assert!(matches!(owner.tenant_member(), Some(rtdb_domain::tenant::TenantMember::Local { subject: "rtdb", incarnation: rtdb_domain::tenant::AccountIncarnation::ROOT })));
    assert!(principal.proved_account().is_some());
    assert!(named.authorize_control("rtdb").is_ok());
    assert!(principal.authorize_control("rtdb").is_ok());
    assert!(trust.is_superuser("rtdb"));
    assert_eq!(trust.known_users(), ["rtdb"]);
    assert!(auth.authenticate_default_trust().is_err());
}

#[tokio::test]
async fn insecure_local_root_matches_only_loopback_peers() {
    let trust = open(AuthConfig::InsecureLocalRoot).await;
    for peer in [None, Some("localhost"), Some("192.0.2.1"), Some("::ffff:192.0.2.1")] {
        assert!(matches!(trust.trust_outcome(Some("rtdb"), peer).unwrap(), MethodOutcome::NoRule));
    }
    for peer in ["127.0.0.1", "::1", "::ffff:127.0.0.1"] {
        assert_eq!(trust.method_for(Some("rtdb"), Some(peer)), Some(Method::Trust));
    }
    let disabled = open(AuthConfig::Disabled).await;
    assert_eq!(disabled.method_for(Some("rtdb"), Some("127.0.0.1")), None);
    assert!(disabled.authenticate_default_trust().is_err());
    assert!(disabled.known_users().is_empty());
}

#[test]
fn stored_hashes_round_trip_reject_malformed_and_keep_the_algorithm_tag() {
    let memory = MemoryBudget::new(128 << 20);
    for hash in [PasswordHash::argon2id("hunter2", &memory, rtdb_effects::system::entropy().as_ref(), rtdb_auth::PasswordCost::Production).unwrap(), PasswordHash::bcrypt("hunter2", rtdb_effects::system::entropy().as_ref()).unwrap()] {
        assert!(hash.verify("hunter2", &memory).unwrap());
        assert!(!hash.verify("wrong", &memory).unwrap());
        assert!(!format!("{hash:?}").contains(hash.encoded()));
    }
    assert!(!PasswordHash::Argon2id("not-a-real-hash".into()).verify("hunter2", &memory).unwrap());
    assert!(!PasswordHash::BCrypt("not-a-real-hash".into()).verify("hunter2", &memory).unwrap());
    let bcrypt = PasswordHash::bcrypt("hunter2", rtdb_effects::system::entropy().as_ref()).unwrap();
    assert!(!PasswordHash::Argon2id(bcrypt.encoded().into()).verify("hunter2", &memory).unwrap());
    let first = PasswordHash::argon2id("hunter2", &memory, rtdb_effects::system::entropy().as_ref(), rtdb_auth::PasswordCost::Production).unwrap();
    let second = PasswordHash::argon2id("hunter2", &memory, rtdb_effects::system::entropy().as_ref(), rtdb_auth::PasswordCost::Production).unwrap();
    assert_ne!(first.encoded(), second.encoded());
    assert_eq!(memory.used_bytes(), 0);
}

#[tokio::test]
async fn concurrent_argon2_logins_leave_the_query_budget_alone() {
    let hash = PasswordHash::argon2id("secret", &MemoryBudget::new(64 << 20), rtdb_effects::system::entropy().as_ref(), rtdb_auth::PasswordCost::Production).unwrap();
    let memory = MemoryBudget::new(1 << 20);
    let config = AuthConfig::UserList { users: BTreeMap::from([("alice".into(), LocalAccount::new(hash, AccountIncarnation::new([1; 16]).unwrap()))]), rules: vec![MethodRule::any(Method::Password)], grants: Default::default() };
    let auth = Authenticator::open(config, Arc::clone(&memory), rtdb_effects::system::monotonic(), None).await.unwrap();
    let (first, second, wrong) = tokio::join!(auth.verify_password("alice", "secret"), auth.verify_password("alice", "secret"), auth.verify_password("alice", "wrong"));
    assert_eq!(first.unwrap().user_id(), Some("alice"));
    assert_eq!(second.unwrap().user_id(), Some("alice"));
    assert_eq!(wrong.err().unwrap().code.name, "rtdb.auth/failed");
    assert!(memory.peak_bytes() < 1 << 20);
}

#[tokio::test]
async fn configured_users_require_proof_and_reject_unsupported_oauth() {
    let auth = open(AuthConfig::UserList { users: BTreeMap::from([("alice".into(), LocalAccount::new(PasswordHash::bcrypt("secret", rtdb_effects::system::entropy().as_ref()).unwrap(), AccountIncarnation::new([1; 16]).unwrap()))]), rules: vec![MethodRule::any(Method::Password)], grants: Default::default() }).await;
    assert_eq!(auth.known_users(), vec!["alice"]);
    let alice = auth.verify_password("alice", "secret").await.unwrap();
    assert_eq!(alice.user_id(), Some("alice"));
    for database in [rtdb_domain::names::DEFAULT_DATABASE, "tenant"] {
        assert_eq!(alice.rights_on(database), rtdb_trust::rights::RightSet::NONE);
    }
    let wrong = auth.verify_password("alice", "wrong").await.err().unwrap();
    let absent = auth.verify_password("unknown", "wrong").await.err().unwrap();
    assert_eq!(wrong.category(), absent.category());
    assert_eq!(wrong.code, absent.code);
    assert!(auth.authenticate_default_trust().is_err());
    assert_eq!(auth.verify_client_credentials("id", "secret").await.err().unwrap().code.name, "rtdb.auth/client-credentials-unsupported");
    assert_eq!(auth.start_device_auth("alice", None).await.err().unwrap().code.name, "rtdb.auth/device-auth-unsupported");
}

#[tokio::test]
async fn trust_names_only_when_a_rule_matches() {
    let rules = vec![MethodRule {
        method: Method::Trust,
        user: Some("reader".into()),
        remote_address: Some(AddressBlock::parse("127.0.0.1").unwrap()),
    }];
    let auth = open(AuthConfig::UserList { users: BTreeMap::new(), rules, grants: Grants::new() }).await;
    assert!(matches!(auth.trust_outcome(Some("reader"), Some("127.0.0.2")).unwrap(), MethodOutcome::NoRule));
    assert!(matches!(auth.trust_outcome(Some("reader"), Some("127.0.0.1")).unwrap(),
        MethodOutcome::Named(name) if name.who().as_str() == "reader"));
    assert!(matches!(auth.trust_outcome(None, Some("127.0.0.1")).unwrap(), MethodOutcome::NoRule));
    let reader = auth.admit_configured(auth.trust_outcome(Some("reader"), Some("127.0.0.1")).unwrap()).unwrap();
    assert!(auth.admits_from(&reader, Some("127.0.0.1")).is_ok());
    for elsewhere in [Some("127.0.0.2"), None] {
        assert!(auth.admits_from(&reader, elsewhere).is_err(), "a session is taken up only from where its login is let in");
    }
}
