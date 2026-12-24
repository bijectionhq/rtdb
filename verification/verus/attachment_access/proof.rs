#![feature(proc_macro_hygiene)]

extern crate self as rtdb_domain;
extern crate self as rtdb_history;

/// The identities of a tenant and what is asked of them. That the real sets answer is assumed; the checked functions
/// only pass their answers on.
mod carried {
    use vstd::prelude::*;

    verus! {
    pub struct CellName(pub u64);
    pub struct ExplicitCeilings(pub Vec<u8>);
    pub struct TenantSelectors(pub u64);
    pub struct TenantMember<'a>(pub &'a u64);

    pub enum Audience<'a> {
        Closed,
        Open,
        Restricted { identities: &'a TenantSelectors, ceilings: &'a ExplicitCeilings },
    }

    impl TenantSelectors {
        pub open spec fn holds_all(self, audience: TenantSelectors) -> bool { audience.0 <= self.0 }
        pub open spec fn holds(self, realm: CellName, member: TenantMember<'_>) -> bool {
            realm.0 <= self.0 && *member.0 <= self.0
        }
        pub fn contains_audience(&self, audience: &TenantSelectors) -> (out: bool) ensures out == self.holds_all(*audience) {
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
pub mod tenant { pub use crate::carried::{ExplicitCeilings, TenantMember, TenantSelectors}; }
pub mod lineage { pub use crate::carried::Audience; }

#[path = "../../../rust/crates/database/src/attached/tenant_access.rs"]
mod tenant_access;
mod attached { pub use crate::tenant_access::TenantAccess; }
#[path = "../../../rust/crates/database/src/serving/access.rs"]
mod access;
#[path = "../../../rust/crates/database/src/serving/role.rs"]
mod role;

mod laws;

fn main() {}
