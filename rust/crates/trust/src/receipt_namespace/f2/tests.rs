use {rtdb_domain::scope::ScopeGrant, rtdb_value::ordered_hex::hex_bytes};

use super::*;

fn realm() -> CellName { CellName::try_from("cell-one".to_owned()).unwrap() }

fn pool() -> PoolName { PoolName::try_from("pool".to_owned()).unwrap() }

#[test]
fn configured_candidate_binds_authority_and_original_birth() {
    let realm = realm();
    let pool = pool();
    let epoch = NonZeroU64::new(2).unwrap();
    let f2 = |source, epoch, database, key| candidate_for_configured(
        Account::Local { realm: &realm, subject: "alice", incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) }, source, &LabelCoverage::All, epoch,
        ExactBirth { cell: &realm, pool: &pool, database, key },
    );
    let first = f2(ConfiguredSource::Grant([3; 32]), epoch, [1; 16], &[0xff, 0]).unwrap();
    assert_eq!(hex_bytes(first.as_bytes()), "da6fa9940849c3a24b62144b42ad9bb111b6b2c7665bba7a935af8f33dfdba51");
    assert_ne!(first, f2(ConfiguredSource::Grant([4; 32]), epoch, [1; 16], &[0xff, 0]).unwrap());
    assert_ne!(first, f2(ConfiguredSource::DevelopmentRule([3; 32]), epoch, [1; 16], &[0xff, 0]).unwrap());
    assert_ne!(first, f2(ConfiguredSource::Grant([3; 32]), NonZeroU64::new(3).unwrap(), [1; 16], &[0xff, 0]).unwrap());
    assert_ne!(first, f2(ConfiguredSource::Grant([3; 32]), epoch, [1; 16], &[0xff]).unwrap());
    assert_ne!(first, f2(ConfiguredSource::Grant([3; 32]), epoch, [2; 16], &[0xff, 0]).unwrap());
    assert!(f2(ConfiguredSource::Grant([3; 32]), epoch, [0; 16], &[0xff, 0]).is_err());
    assert!(f2(ConfiguredSource::Grant([3; 32]), epoch, [1; 16], &[]).is_err());
}

#[test]
fn exact_qualified_actor_and_raw_write_labels_choose_the_candidate() {
    let realm = realm();
    let pool = pool();
    let foreign = CellName::try_from("cell-two".to_owned()).unwrap();
    let f2 = |actor, labels: &LabelCoverage| candidate_for_configured(
        actor, ConfiguredSource::Grant([3; 32]), labels, NonZeroU64::new(2).unwrap(),
        ExactBirth { cell: &realm, pool: &pool, database: [1; 16], key: &[0xff, 0] },
    );
    let a = LabelCoverage::Only(ScopeGrant { read: Default::default(), write: [b"a".to_vec()].into() });
    let ab = LabelCoverage::Only(ScopeGrant { read: Default::default(), write: [b"b".to_vec(), b"a".to_vec()].into() });
    let oidc = |issuer| Account::Oidc { issuer, subject: "alice" };
    let first = f2(oidc("https://issuer.example/"), &a).unwrap();
    assert_ne!(first, f2(oidc("https://issuer.example/"), &ab).unwrap());
    assert_ne!(first, f2(oidc("https://issuer.example"), &a).unwrap());
    assert_ne!(first, f2(Account::Local { realm: &realm, subject: "alice", incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) }, &a).unwrap());
    let holder = |incarnation| f2(Account::Local {
        realm: &realm, subject: "alice", incarnation: AccountIncarnation::from_bytes([incarnation; 16]),
    }, &a).unwrap();
    assert_ne!(holder(1), holder(2), "a reassigned name chooses another candidate");
    assert!(f2(Account::Local { realm: &foreign, subject: "alice", incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) }, &a).is_err());
}
