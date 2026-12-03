//! What a node certificate names: `{node, cell, pool}`, who is speaking, never what they may do (IDEAL L7).
//!
//! The names travel as URI SANs, exactly one of each: `urn:logkeeper:node:<uuid>`, `urn:logkeeper:cell:<cell>` and
//! `urn:logkeeper:pool:<pool>`. Authorization is the receiver's: keepers check the writer key and the segment's
//! `{cell, pool}` scope, IAM confines storage and the registers, and a node acts only for its own pool.
//!
//! Every certificate also carries `urn:logkeeper:role:node`, the same on every certificate, because Logkeeper's keepers
//! refuse a certificate without a role URI. It distinguishes nothing, and [`Subject::from_uris`] refuses any other role.

use std::{fmt, time::SystemTime};

use rtdb_types::{Anomaly, AnomalyCategory, Result};
use uuid::Uuid;

const PREFIX: &str = "urn:logkeeper:";
const NODE: &str = "urn:logkeeper:node:";
const CELL: &str = "urn:logkeeper:cell:";
const POOL: &str = "urn:logkeeper:pool:";
const ROLE: &str = "urn:logkeeper:role:";

/// The one role URI every certificate carries, for Logkeeper's keepers only.
pub const KEEPER_ROLE_URI: &str = "urn:logkeeper:role:node";

/// The pool of a cell's control plane: the only writer of `route/<cell>/`, and the only sender of lifecycle acts and
/// operator requests to a pool's nodes. No database lives in it.
pub const CONTROL_POOL: &str = "control";

/// The pool name Logkeeper reserves for its keepers. Keepers obtain no certificate from RTDB's issuance function
/// (their role, `rtdb.<cell>.keeper`, is not an RTDB task role), so no RTDB certificate may name it.
pub const KEEPERS_POOL: &str = "keepers";

/// SHA-256 of a certificate's SubjectPublicKeyInfo DER. Keepers record it as
/// the tenure key (OD-SP1).
pub type KeyDigest = [u8; 32];

/// One process for its life. ECS task ids become node ids, so the caller
/// never chooses its own.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, serde::Serialize, serde::Deserialize)]
pub struct NodeId(pub Uuid);

impl fmt::Display for NodeId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

/// An isolation scope: one pool of one cell. A certificate is inside a scope when it names the same cell and pool.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, serde::Serialize, serde::Deserialize)]
pub struct Scope {
    pub cell: String,
    pub pool: String,
}

impl Scope {
    pub fn new(cell: impl Into<String>, pool: impl Into<String>) -> Result<Self> {
        let scope = Self {
            cell: cell.into(),
            pool: pool.into(),
        };
        if valid_name(&scope.cell) && valid_name(&scope.pool) {
            Ok(scope)
        } else {
            Err(invalid("A cell or pool name is 1 to 63 bytes of [a-z0-9-]"))
        }
    }

    /// The cell's control plane.
    pub fn control(cell: impl Into<String>) -> Result<Self> {
        Self::new(cell, CONTROL_POOL)
    }

    pub fn pool(&self) -> &str {
        &self.pool
    }

    pub fn is_control(&self) -> bool {
        self.pool == CONTROL_POOL
    }

    /// Whether `other` is a process of this same pool.
    pub fn same_pool(&self, other: &Scope) -> bool {
        self == other
    }
}

impl fmt::Display for Scope {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}/{}", self.cell, self.pool)
    }
}

/// Cell and pool names are also IAM role-name segments and URN segments.
pub fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 63
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
}

/// The names a certificate carries.
#[derive(Clone, Debug, Eq, Hash, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Subject {
    pub node: NodeId,
    pub scope: Scope,
}

impl Subject {
    pub fn uris(&self) -> [String; 4] {
        [
            format!("{NODE}{}", self.node.0.hyphenated()),
            format!("{CELL}{}", self.scope.cell),
            format!("{POOL}{}", self.scope.pool),
            KEEPER_ROLE_URI.to_owned(),
        ]
    }

    /// Exactly one node, cell and pool URI, at most the one keeper role URI, and no other `urn:logkeeper:` URI.
    pub fn from_uris<'a>(uris: impl IntoIterator<Item = &'a str>) -> Result<Self> {
        let (mut node, mut cell, mut pool, mut role) = (None, None, None, None);
        for uri in uris {
            let Some(_) = uri.strip_prefix(PREFIX) else {
                continue;
            };
            let repeated = if let Some(value) = uri.strip_prefix(NODE) {
                let id = Uuid::parse_str(value)
                    .ok()
                    .filter(|id| !id.is_nil() && id.hyphenated().to_string() == value)
                    .ok_or_else(|| invalid("A node URI needs a canonical nonzero UUID"))?;
                node.replace(NodeId(id)).is_some()
            } else if let Some(value) = uri.strip_prefix(CELL) {
                cell.replace(value.to_owned()).is_some()
            } else if let Some(value) = uri.strip_prefix(POOL) {
                pool.replace(value.to_owned()).is_some()
            } else if uri.starts_with(ROLE) {
                if uri != KEEPER_ROLE_URI {
                    return Err(invalid("A certificate names who is speaking, never a role"));
                }
                role.replace(()).is_some()
            } else {
                return Err(invalid("The certificate carries an unknown Logkeeper URI"));
            };
            if repeated {
                return Err(invalid("The certificate repeats a URI kind"));
            }
        }
        match (node, cell, pool) {
            (Some(node), Some(cell), Some(pool)) => Ok(Self { node, scope: Scope::new(cell, pool)? }),
            _ => Err(invalid("The certificate lacks a node, cell or pool URI")),
        }
    }
}

/// What `verify` establishes about a peer (SPEC P6).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Certified {
    pub node: NodeId,
    pub scope: Scope,
    pub not_after: SystemTime,
    /// The peer's key digest: the tenure key keepers record.
    pub key: KeyDigest,
}

impl Certified {
    pub fn subject(&self) -> Subject {
        Subject {
            node: self.node,
            scope: self.scope.clone(),
        }
    }
}

pub(crate) fn invalid(message: &str) -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Forbidden,
        "rtdb.identity/invalid-certificate",
        message.to_owned(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn subject(pool: &str) -> Subject {
        Subject { node: NodeId(Uuid::from_u128(1)), scope: Scope::new("cell-a", pool).unwrap() }
    }

    #[test]
    fn a_certificate_names_node_cell_and_pool_only() {
        let subject = subject("pool-a");
        let uris = subject.uris();
        assert_eq!(uris.iter().filter(|uri| uri.starts_with(ROLE)).collect::<Vec<_>>(), vec![KEEPER_ROLE_URI]);
        assert_eq!(Subject::from_uris(uris.iter().map(String::as_str)).unwrap(), subject);
        // The keeper role URI is optional: without it the same subject parses.
        assert_eq!(Subject::from_uris(uris[..3].iter().map(String::as_str)).unwrap(), subject);
    }

    #[test]
    fn no_certificate_has_a_role() {
        for role in ["worker", "ingress", "control", "steward", "keeper"] {
            let mut uris = subject("pool-a").uris().to_vec();
            uris[3] = format!("{ROLE}{role}");
            assert!(Subject::from_uris(uris.iter().map(String::as_str)).is_err(), "{role}");
        }
        let mut uris = subject("pool-a").uris().to_vec();
        uris.push(KEEPER_ROLE_URI.to_owned());
        assert!(Subject::from_uris(uris.iter().map(String::as_str)).is_err(), "a repeated role URI");
    }

    #[test]
    fn there_is_no_cell_wide_pool() {
        assert!(Scope::new("cell-a", "*").is_err());
        let mut uris = subject("pool-a").uris().to_vec();
        uris[2] = format!("{POOL}*");
        assert!(Subject::from_uris(uris.iter().map(String::as_str)).is_err());
    }

    #[test]
    fn a_scope_is_one_pool() {
        let a = Scope::new("cell-a", "pool-a").unwrap();
        assert!(a.same_pool(&Scope::new("cell-a", "pool-a").unwrap()));
        assert!(!a.same_pool(&Scope::new("cell-a", "pool-b").unwrap()));
        assert!(!a.same_pool(&Scope::new("cell-b", "pool-a").unwrap()));
        assert!(Scope::control("cell-a").unwrap().is_control());
        assert!(!a.is_control());
    }
}
