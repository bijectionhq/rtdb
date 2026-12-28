//! Declarations and addresses of typed register families.
use std::fmt;
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};

macro_rules! scope_component {
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
        #[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(pub String);

        impl $name {
            pub fn new(value: impl Into<String>) -> Self { Self(value.into()) }
            pub fn as_str(&self) -> &str { &self.0 }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str(&self.0) }
        }
    };
}

scope_component!(
    /// A pool: the unit of compute isolation and the scope of every [`ScopeKind::Pool`] register key.
    Pool
);
scope_component!(
    /// A cell: the scope of every [`ScopeKind::Cell`] register key.
    Cell
);
scope_component!(
    /// A storage domain: the unit of object and key isolation, and the scope of every [`ScopeKind::Domain`] key.
    Domain
);
scope_component!(
    /// A node id, as named by the node's certificate. Members are keyed by it, never by a key digest.
    NodeId
);

/// A database id: one history, never reused, written as simple hex in register keys.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
#[serde(transparent)]
pub struct Db(pub uuid::Uuid);

/// One database served under one writer epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
#[serde(deny_unknown_fields)]
pub struct ScopeRef {
    pub database_id: Db,
    pub writer_epoch: u64,
}

impl fmt::Display for Db {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { write!(f, "{}", self.0.simple()) }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod family;
#[cfg(all(verus_keep_ghost, feature = "verus"))]
pub use family::creates_only;
pub use family::{GrantClass, Owner, RegisterFamily, RegisterNamespace, ScopeKind};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod key_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod write_discipline;
pub use key_step::MAX_REGISTER_KEY_BYTES;
pub use write_discipline::WriteDiscipline;

impl fmt::Display for Owner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.segment)
    }
}

/// Declares the crate name as the durable owner segment for a register family.
#[macro_export]
macro_rules! register_owner {
    () => {
        $crate::register::Owner::__from_macro_segment(env!("CARGO_PKG_NAME"))
    };
}

impl fmt::Display for ScopeKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl fmt::Display for GrantClass {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl RegisterFamily {
    /// Builds one validated register key under this family:
    /// `rtdb/<scope-kind>/<scope>/<class>/<owner>/<family>[/<suffix>...]`.
    pub fn key(self, scope: &str, suffix: &[&str]) -> Result<RegisterKey> {
        let built = self.path(scope, suffix)?;
        check_key_bounds(&built)?;
        Ok(RegisterKey(built, self))
    }

    /// Builds a validated listing prefix ending in `/`:
    /// `rtdb/<scope-kind>/<scope>/<class>/<owner>/<family>/[<suffix>/...]`.
    pub fn prefix(self, scope: &str, suffix: &[&str]) -> Result<RegisterPrefix> {
        let mut built = self.path(scope, suffix)?;
        built.push('/');
        check_key_bounds(&built)?;
        Ok(RegisterPrefix(built, self))
    }

    /// Whether `key` stands under this family, in some scope.
    pub fn names(self, key: &str) -> bool {
        let (before_scope, after_scope) = RegisterNamespace::Family(self).path_parts();
        key_step::lies_in_family(key.as_bytes(), before_scope.as_bytes(), after_scope.as_bytes())
    }

    fn path(self, scope: &str, suffix: &[&str]) -> Result<String> {
        let mut built = self.base(scope)?;
        built.extend(suffix.iter().map(|word| segment(word)).collect::<Result<Vec<String>>>()?);
        Ok(built)
    }

    fn base(self, scope: &str) -> Result<String> {
        check_component(scope)?;
        check_component(self.owner.as_str())?;
        check_component(self.family)?;
        let (before_scope, after_scope) = RegisterNamespace::Family(self).path_parts();
        let base = format!("{before_scope}{scope}{after_scope}");
        check_key_bounds(&base)?;
        Ok(base)
    }
}

/// The first word of every register key.
const ROOT: &str = "rtdb";

impl RegisterNamespace {
    pub const ROOT: &'static str = ROOT;

    /// Literal text before and after the validated scope name, excluding the provider mount.
    pub fn path_parts(self) -> (String, String) {
        let head = format!("{ROOT}/{}/", self.scope_kind());
        let mut tail = String::new();
        tail.extend(self.grant_class().map(|class| format!("/{class}")));
        tail.extend(self.family().map(|family| format!("/{}/{}", family.owner(), family.family())));
        (head, tail)
    }
}

/// One validated key produced by [`RegisterFamily::key`].
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RegisterKey(String, RegisterFamily);

impl RegisterKey {
    /// Recover an address from a provider listing or a tag, checking both the family and every segment.
    pub fn parse(family: RegisterFamily, key: &str) -> Result<Self> {
        check_key_bounds(key)?;
        key_step::admitted(family.names(key)).ok_or_else(|| invalid_key(key))?;
        key_step::admitted(key_step::is_address(key.as_bytes())).ok_or_else(|| invalid_key(key))?;
        Ok(Self(key.to_owned(), family))
    }

    pub fn as_str(&self) -> &str { &self.0 }
    pub const fn family(&self) -> RegisterFamily { self.1 }
    pub fn into_string(self) -> String { self.0 }
}

impl AsRef<str> for RegisterKey {
    fn as_ref(&self) -> &str { self.as_str() }
}

impl fmt::Display for RegisterKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str(&self.0) }
}

/// One validated listing prefix produced by [`RegisterFamily::prefix`].
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RegisterPrefix(String, RegisterFamily);

impl RegisterPrefix {
    pub fn as_str(&self) -> &str { &self.0 }
    pub const fn family(&self) -> RegisterFamily { self.1 }
    pub fn into_string(self) -> String { self.0 }
}

impl AsRef<str> for RegisterPrefix {
    fn as_ref(&self) -> &str { self.as_str() }
}

impl fmt::Display for RegisterPrefix {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str(&self.0) }
}

/// Checks one path component for register key safety.
pub fn check_component(component: &str) -> Result<()> {
    key_step::admitted(valid_component(component)).ok_or_else(|| invalid_key(component))
}

pub fn valid_component(component: &str) -> bool { key_step::is_component(component.as_bytes()) }

pub fn check_key_bounds(key: &str) -> Result<()> {
    key_step::admitted(key_step::fits(key.len())).ok_or_else(|| invalid_key(key))
}

/// One checked component behind the slash that parts it from the text before it.
fn segment(component: &str) -> Result<String> {
    check_component(component)?;
    Ok(format!("/{component}"))
}

fn invalid_key(key: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::KEY, format!("Not a register key: {key:?}"))
}

#[test]
fn observed_addresses_preserve_the_declared_family_and_refuse_invalid_segments() {
    let family = |name| RegisterFamily::new(GrantClass::PoolMutable, WriteDiscipline::Cas, register_owner!(), name, 1);
    let records = family("records");
    let key = records.key("p", &["entry"]).unwrap();
    assert_eq!(RegisterKey::parse(records, key.as_str()).unwrap(), key);
    assert!(RegisterKey::parse(family("record"), key.as_str()).is_err());
    for tail in ["", ".hidden", "../escape", "a//b"] {
        assert!(RegisterKey::parse(records, &format!("{key}/{tail}")).is_err());
    }
}
