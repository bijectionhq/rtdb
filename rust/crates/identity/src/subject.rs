//! What a node certificate names: `{node, cell, pool, role}`, never a database.
//!
//! The names travel as four URI SANs, exactly one of each, which keepers read
//! too (Logkeeper `docs/endgame/IMPLEMENTATION.md` §2.5):
//! `urn:logkeeper:node:<uuid>`, `urn:logkeeper:cell:<cell>`,
//! `urn:logkeeper:pool:<pool>`, `urn:logkeeper:role:<role>`.

use std::{fmt, time::SystemTime};

use rtdb_types::{Anomaly, AnomalyCategory, Result};
use uuid::Uuid;

const PREFIX: &str = "urn:logkeeper:";
const NODE: &str = "urn:logkeeper:node:";
const CELL: &str = "urn:logkeeper:cell:";
const POOL: &str = "urn:logkeeper:pool:";
const ROLE: &str = "urn:logkeeper:role:";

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

/// The certificate roles of RTDB processes. `Steward` admits `Custody`
/// claims only (OD-SP11).
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Role {
    Node,
    Worker,
    Ingress,
    Reconcile,
    Steward,
}

impl Role {
    pub const ALL: [Role; 5] = [
        Role::Node,
        Role::Worker,
        Role::Ingress,
        Role::Reconcile,
        Role::Steward,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Role::Node => "node",
            Role::Worker => "worker",
            Role::Ingress => "ingress",
            Role::Reconcile => "reconcile",
            Role::Steward => "steward",
        }
    }

    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|role| role.as_str() == name)
    }
}

impl fmt::Display for Role {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// An isolation scope: a cell and a pool within it. A certificate is inside
/// a scope when it names the same cell and pool.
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
    pub role: Role,
}

impl Subject {
    pub fn uris(&self) -> [String; 4] {
        [
            format!("{NODE}{}", self.node.0.hyphenated()),
            format!("{CELL}{}", self.scope.cell),
            format!("{POOL}{}", self.scope.pool),
            format!("{ROLE}{}", self.role),
        ]
    }

    /// Exactly one URI of each kind and no other `urn:logkeeper:` URI.
    pub fn from_uris<'a>(uris: impl IntoIterator<Item = &'a str>) -> Result<Self> {
        let (mut node, mut cell, mut pool, mut role) = (None, None, None, None);
        for uri in uris {
            let Some(_) = uri.strip_prefix(PREFIX) else {
                continue;
            };
            let slot = if let Some(value) = uri.strip_prefix(NODE) {
                let id = Uuid::parse_str(value)
                    .ok()
                    .filter(|id| !id.is_nil() && id.hyphenated().to_string() == value)
                    .ok_or_else(|| invalid("A node URI needs a canonical nonzero UUID"))?;
                node.replace(NodeId(id)).is_some()
            } else if let Some(value) = uri.strip_prefix(CELL) {
                cell.replace(value.to_owned()).is_some()
            } else if let Some(value) = uri.strip_prefix(POOL) {
                pool.replace(value.to_owned()).is_some()
            } else if let Some(value) = uri.strip_prefix(ROLE) {
                let parsed = Role::parse(value)
                    .ok_or_else(|| invalid("The certificate names an unknown role"))?;
                role.replace(parsed).is_some()
            } else {
                return Err(invalid("The certificate carries an unknown Logkeeper URI"));
            };
            if slot {
                return Err(invalid("The certificate repeats a URI kind"));
            }
        }
        match (node, cell, pool, role) {
            (Some(node), Some(cell), Some(pool), Some(role)) => Ok(Self {
                node,
                scope: Scope::new(cell, pool)?,
                role,
            }),
            _ => Err(invalid("The certificate lacks a node, cell, pool or role URI")),
        }
    }
}

/// What `verify` establishes about a peer (SPEC P6).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Certified {
    pub node: NodeId,
    pub scope: Scope,
    pub role: Role,
    pub not_after: SystemTime,
    /// The peer's key digest: the tenure key keepers record.
    pub key: KeyDigest,
}

impl Certified {
    pub fn subject(&self) -> Subject {
        Subject {
            node: self.node,
            scope: self.scope.clone(),
            role: self.role,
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
