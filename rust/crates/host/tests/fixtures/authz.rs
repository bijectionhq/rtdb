#![allow(dead_code)]

use std::sync::Arc;

use rtdb_auth::{AccessPolicy, AccountIdentity, AuthConfig, Method, MethodRule, PasswordHash, PolicyGrant, Principal, Right, RightSet, UserName};
use rtdb_budget::memory::MemoryBudget;

pub const CATALOG_PASSWORD: &str = "catalog-test";

const CATALOG_WRITER: RightSet = RightSet::only(Right::Read).with(Right::Write).with(Right::ReadProtected);

pub fn catalog_principal(memory: &Arc<MemoryBudget>) -> Arc<Principal> {
    Principal::configured(
        AccountIdentity::Local(UserName::new("rtdb").unwrap()),
        AccessPolicy::new(CATALOG_WRITER, Default::default()),
        memory,
    ).unwrap()
}

pub fn catalog_authentication() -> AuthConfig {
    AuthConfig::UserList {
        users: [("rtdb".into(), PasswordHash::bcrypt(CATALOG_PASSWORD).unwrap())].into(),
        rules: vec![MethodRule::any(Method::Password)],
        grants: [("rtdb".into(), [("rtdb".into(), PolicyGrant::rights(CATALOG_WRITER))].into())].into(),
    }
}
