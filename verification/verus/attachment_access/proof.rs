#![feature(proc_macro_hygiene)]

extern crate self as rtdb_domain;
extern crate self as rtdb_history;

/// The identities of a tenant and what is asked of them. That the real sets answer is assumed; the checked functions
/// only pass their answers on.
mod carried {
    use vstd::prelude::*;

    verus! {
    pub struct CellName(pub u64);
    pub struct KeyGrants(pub Vec<u8>);
    pub struct DatabaseAudience(pub u64);
    pub struct TenantMember<'a>(pub &'a u64);

    pub enum Audience<'a> {
        Closed,
        Open,
        Restricted { identities: &'a DatabaseAudience, ceilings: &'a KeyGrants },
    }

    impl DatabaseAudience {
        pub open spec fn holds_all(self, audience: DatabaseAudience) -> bool { audience.0 <= self.0 }
        pub open spec fn holds(self, realm: CellName, member: TenantMember<'_>) -> bool {
            realm.0 <= self.0 && *member.0 <= self.0
        }
        pub fn contains_audience(&self, audience: &DatabaseAudience) -> (out: bool) ensures out == self.holds_all(*audience) {
            audience.0 <= self.0
        }
        pub fn admits(&self, realm: &CellName, member: TenantMember<'_>) -> (out: bool) ensures out == self.holds(*realm, member) {
            realm.0 <= self.0 && *member.0 <= self.0
        }
    }
    }
}
#[path = "../../../rust/crates/domain/src/audience_step.rs"]
pub mod audience_step;
pub mod names { pub use crate::carried::CellName; }
pub mod tenant { pub use crate::carried::{KeyGrants, TenantMember, DatabaseAudience}; }
pub mod lineage { pub use crate::carried::Audience; }

#[path = "../../../rust/crates/history/src/attachment/tenant_access.rs"]
pub mod tenant_access;
pub mod attachment { pub use crate::tenant_access; }
#[path = "../../../rust/crates/history/src/attachment/access.rs"]
mod access;
#[path = "../../../rust/crates/database/src/serving/role.rs"]
mod role;

mod laws;

fn main() {}
