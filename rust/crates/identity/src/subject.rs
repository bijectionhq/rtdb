//! The node name and isolation address established by a node certificate.

use std::{fmt, time::SystemTime};

use rtdb_crypto::KeyDigest;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use uuid::Uuid;

/// The pool of a cell's control plane: the only writer of `route/<cell>/`, and the only sender of lifecycle acts and
/// operator requests to a pool's nodes. No database lives in it.
pub const CONTROL_POOL: &str = "control";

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
pub struct NodeSubject {
    pub node: NodeId,
    pub scope: Scope,
}

pub trait SubjectCodec: Send + Sync {
    fn encode(&self, subject: &NodeSubject) -> [String; 3];
    fn decode<'a>(&self, names: &mut dyn Iterator<Item = &'a str>) -> Result<NodeSubject>;
}

pub struct UrnSubjectCodec {
    prefix: &'static str,
}

impl UrnSubjectCodec {
    pub const fn new(prefix: &'static str) -> Self {
        Self { prefix }
    }

    pub const fn rtdb() -> Self {
        Self::new("urn:rtdb:")
    }
}

impl SubjectCodec for UrnSubjectCodec {
    fn encode(&self, subject: &NodeSubject) -> [String; 3] {
        let prefix = self.prefix;
        [
            format!("{prefix}node:{}", subject.node.0.hyphenated()),
            format!("{prefix}cell:{}", subject.scope.cell),
            format!("{prefix}pool:{}", subject.scope.pool),
        ]
    }

    fn decode<'a>(&self, names: &mut dyn Iterator<Item = &'a str>) -> Result<NodeSubject> {
        let (mut node, mut cell, mut pool) = (None, None, None);
        for name in names {
            let Some(name) = name.strip_prefix(self.prefix) else { continue; };
            let repeated = if let Some(value) = name.strip_prefix("node:") {
                let id = Uuid::parse_str(value)
                    .ok()
                    .filter(|id| !id.is_nil() && id.hyphenated().to_string() == value)
                    .ok_or_else(|| invalid("A node URI needs a canonical nonzero UUID"))?;
                node.replace(NodeId(id)).is_some()
            } else if let Some(value) = name.strip_prefix("cell:") {
                cell.replace(value).is_some()
            } else if let Some(value) = name.strip_prefix("pool:") {
                pool.replace(value).is_some()
            } else {
                return Err(invalid("The certificate carries an unknown subject URI"));
            };
            if repeated {
                return Err(invalid("The certificate repeats a URI kind"));
            }
        }
        match (node, cell, pool) {
            (Some(node), Some(cell), Some(pool)) => Ok(NodeSubject { node, scope: Scope::new(cell, pool)? }),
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
    /// The peer's key digest: the identity key keepers record.
    pub key: KeyDigest,
}

impl Certified {
    pub fn subject(&self) -> NodeSubject {
        NodeSubject {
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

    fn subject(pool: &str) -> NodeSubject {
        NodeSubject { node: NodeId(Uuid::from_u128(1)), scope: Scope::new("cell-a", pool).unwrap() }
    }

    #[test]
    fn the_rtdb_codec_names_node_cell_and_pool_in_its_selected_namespace() {
        let codec = UrnSubjectCodec::rtdb();
        let subject = subject("pool-a");
        let uris = codec.encode(&subject);
        assert!(uris.iter().all(|uri| uri.starts_with("urn:rtdb:")));
        assert_eq!(codec.decode(&mut uris.iter().map(String::as_str)).unwrap(), subject);
        let another = UrnSubjectCodec::new("urn:other:");
        assert!(codec.decode(&mut another.encode(&subject).iter().map(String::as_str)).is_err());

        let mut duplicate = uris.to_vec();
        duplicate.push(uris[1].clone());
        assert!(codec.decode(&mut duplicate.iter().map(String::as_str)).is_err());
    }

    #[test]
    fn there_is_no_cell_wide_pool() {
        let codec = UrnSubjectCodec::rtdb();
        assert!(Scope::new("cell-a", "*").is_err());
        let mut uris = codec.encode(&subject("pool-a"));
        uris[2] = "urn:rtdb:pool:*".into();
        assert!(codec.decode(&mut uris.iter().map(String::as_str)).is_err());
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
