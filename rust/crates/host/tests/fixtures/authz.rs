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
    // Only the fixed local fixture account has a process-wide password proof.
    // Open admission on every seed for its entropy draw and apply the caller's own grants and budget.
    if user == "rtdb" && rtdb_effects::entropy::is_deterministic_thread() {
        static PROOF: std::sync::OnceLock<rtdb_auth::ProvedAccount> = std::sync::OnceLock::new();
        // Concurrent cold misses run independently. A cache miss must neither wait on
        // another paused runtime nor consume a cooperative turn from this seed.
        let proof = match PROOF.get() {
            Some(proof) => proof,
            None => {
                let proof = tokio::task::unconstrained(auth.prove_password(user, "fixture-password")).await.unwrap();
                PROOF.get_or_init(|| proof)
            }
        };
        auth.configured(proof.clone()).unwrap()
    } else {
        auth.verify_password(user, "fixture-password").await.unwrap()
    }
}

pub fn catalog_authentication() -> AuthConfig {
    AuthConfig::UserList {
        users: [("rtdb".into(), rtdb_auth::LocalAccount::new(PasswordHash::bcrypt(CATALOG_PASSWORD).unwrap(), rtdb_auth::AccountIncarnation::new([1; 16]).unwrap()))].into(),
        rules: vec![MethodRule::any(Method::Password)],
        grants: [("rtdb".into(), [("rtdb".into(), PolicyGrant::rights(CATALOG_WRITER))].into())].into(),
    }
}
