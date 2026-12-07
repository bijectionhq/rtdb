//! The node name and isolation address established by a node certificate.

use std::{fmt, ops::Deref, time::SystemTime};

use rtdb_crypto::KeyDigest;
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, names::{CellName, PoolName}};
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

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "String", into = "String")]
pub enum NodePool {
    Control,
    Data(PoolName),
}

impl NodePool {
    pub fn as_str(&self) -> &str {
        match self {
            Self::Control => CONTROL_POOL,
            Self::Data(name) => name.as_str(),
        }
    }
}

impl TryFrom<String> for NodePool {
    type Error = Anomaly;

    fn try_from(name: String) -> Result<Self> {
        if name == CONTROL_POOL { return Ok(Self::Control); }
        PoolName::try_from(name).map(Self::Data)
    }
}

impl From<NodePool> for String {
    fn from(pool: NodePool) -> Self {
        match pool {
            NodePool::Control => CONTROL_POOL.into(),
            NodePool::Data(name) => name.into(),
        }
    }
}

impl Deref for NodePool {
    type Target = str;

    fn deref(&self) -> &str { self.as_str() }
}

impl fmt::Display for NodePool {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result { self.as_str().fmt(formatter) }
}

/// The isolation address named by a node certificate.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, serde::Serialize, serde::Deserialize)]
pub struct PoolAddress {
    pub cell: CellName,
    pub pool: NodePool,
}

impl PoolAddress {
    pub fn new(cell: impl Into<String>, pool: impl Into<String>) -> Result<Self> {
        let cell = CellName::try_from(cell.into()).map_err(|_| invalid("Invalid cell URI"))?;
        let pool = NodePool::try_from(pool.into()).map_err(|_| invalid("Invalid pool URI"))?;
        Ok(Self { cell, pool })
    }

    pub fn control(cell: impl Into<String>) -> Result<Self> {
        Self::new(cell, CONTROL_POOL)
    }

    pub fn pool(&self) -> &str { self.pool.as_str() }

    pub fn is_control(&self) -> bool { self.pool == NodePool::Control }

    pub fn same_pool(&self, other: &Self) -> bool { self == other }
}

impl fmt::Display for PoolAddress {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}/{}", self.cell, self.pool)
    }
}

/// The names a certificate carries.
#[derive(Clone, Debug, Eq, Hash, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct NodeSubject {
    pub node: NodeId,
    pub scope: PoolAddress,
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
            (Some(node), Some(cell), Some(pool)) => Ok(NodeSubject { node, scope: PoolAddress::new(cell, pool)? }),
            _ => Err(invalid("The certificate lacks a node, cell or pool URI")),
        }
    }
}

/// What `verify` establishes about a peer (SPEC P6).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Certified {
    pub node: NodeId,
    pub scope: PoolAddress,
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
        NodeSubject { node: NodeId(Uuid::from_u128(1)), scope: PoolAddress::new("cell-a", pool).unwrap() }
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
        assert!(PoolAddress::new("cell-a", "*").is_err());
        let mut uris = codec.encode(&subject("pool-a"));
        uris[2] = "urn:rtdb:pool:*".into();
        assert!(codec.decode(&mut uris.iter().map(String::as_str)).is_err());
    }

    #[test]
    fn a_scope_is_one_pool() {
        let a = PoolAddress::new("cell-a", "pool-a").unwrap();
        assert!(a.same_pool(&PoolAddress::new("cell-a", "pool-a").unwrap()));
        assert!(!a.same_pool(&PoolAddress::new("cell-a", "pool-b").unwrap()));
        assert!(!a.same_pool(&PoolAddress::new("cell-b", "pool-a").unwrap()));
        assert!(PoolAddress::control("cell-a").unwrap().is_control());
        assert!(!a.is_control());
    }
}
