#![allow(dead_code)]

use std::{collections::BTreeMap, sync::Arc};

use rtdb_auth::{AuthConfig, Authenticator, Method, MethodRule, PasswordHash, PolicyGrant, Principal, Right, RightSet};
use rtdb_budget::memory::MemoryBudget;

pub const CATALOG_PASSWORD: &str = "catalog-test";

const CATALOG_WRITER: RightSet = RightSet::only(Right::Read).with(Right::Write).with(Right::ReadProtected);

pub async fn catalog_principal(memory: &Arc<MemoryBudget>) -> Arc<Principal> {
    configured_principal("rtdb", [("*".to_owned(), PolicyGrant::rights(CATALOG_WRITER))].into(), memory).await
}

pub async fn configured_principal(user: &str, mut grants: BTreeMap<String, PolicyGrant>, memory: &Arc<MemoryBudget>) -> Arc<Principal> {
    grants.entry("*".to_owned()).or_insert_with(|| PolicyGrant::rights(RightSet::NONE));
    let auth = Authenticator::open(AuthConfig::UserList {
        users: [(user.to_owned(), rtdb_auth::LocalAccount::new(PasswordHash::BCrypt("$2y$04$bZE2x3EFl5/PyaiWqtN86.5/DQFsDWoUnWAyEPpiT6oJDUpWxzhq.".into()), rtdb_auth::AccountIncarnation::new([1; 16]).unwrap()))].into(),
        rules: vec![MethodRule::any(Method::Password)],
        grants: [(user.to_owned(), grants)].into(),
    }, Arc::clone(memory), rtdb_effects::system::monotonic(), None).await.unwrap();
    auth.verify_password(user, "fixture-password").await.unwrap()
}

pub fn catalog_authentication() -> AuthConfig {
    AuthConfig::UserList {
        users: [("rtdb".into(), rtdb_auth::LocalAccount::new(PasswordHash::bcrypt(CATALOG_PASSWORD).unwrap(), rtdb_auth::AccountIncarnation::new([1; 16]).unwrap()))].into(),
        rules: vec![MethodRule::any(Method::Password)],
        grants: [("rtdb".into(), [("rtdb".into(), PolicyGrant::rights(CATALOG_WRITER))].into())].into(),
    }
}
