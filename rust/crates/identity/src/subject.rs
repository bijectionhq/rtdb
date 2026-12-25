//! The node name and isolation address established by a node certificate.

use std::{fmt, ops::Deref, time::SystemTime};

use rtdb_crypto::KeyDigest;
use rtdb_value::{error::{Anomaly, Result}};
use rtdb_domain::{names::{AvailabilityZoneId, CellName, DomainName, NodeId, PoolName}};
use uuid::Uuid;

use crate::pool_role::{self, Access, PoolKind, PoolRole, StatedAccess};

/// The pool of a cell's control plane: the only writer of `route/<cell>/`, and the only sender of lifecycle acts and
/// operator requests to a pool's nodes. No database lives in it.
pub const CONTROL_POOL: &str = "control";
/// The cell's HTTPS ingress relay, with no database or storage domain.
pub const INGRESS_POOL: &str = "ingress";
/// The cell's Logkeeper processes.
pub const KEEPERS_POOL: &str = "keepers";

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "String", into = "String")]
pub enum NodePool {
    Control,
    Ingress,
    Keeper,
    Data(PoolName),
}

impl NodePool {
    /// What the pool's processes are.
    const fn kind(&self) -> PoolKind {
        match self {
            Self::Data(_) => PoolKind::Data,
            Self::Control => PoolKind::Control,
            Self::Ingress => PoolKind::Ingress,
            Self::Keeper => PoolKind::Keeper,
        }
    }

    pub fn as_str(&self) -> &str {
        match self {
            Self::Control => CONTROL_POOL,
            Self::Ingress => INGRESS_POOL,
            Self::Keeper => KEEPERS_POOL,
            Self::Data(name) => name.as_str(),
        }
    }
}

impl TryFrom<String> for NodePool {
    type Error = Anomaly;

    fn try_from(name: String) -> Result<Self> {
        match name.as_str() {
            CONTROL_POOL => Ok(Self::Control),
            INGRESS_POOL => Ok(Self::Ingress),
            KEEPERS_POOL => Ok(Self::Keeper),
            _ => PoolName::try_from(name).map(Self::Data),
        }
    }
}

impl From<NodePool> for String {
    fn from(pool: NodePool) -> Self {
        match pool {
            NodePool::Control => CONTROL_POOL.into(),
            NodePool::Ingress => INGRESS_POOL.into(),
            NodePool::Keeper => KEEPERS_POOL.into(),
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

    pub fn is_ingress(&self) -> bool { self.pool == NodePool::Ingress }

    pub fn is_data(&self) -> bool {
        matches!(&self.pool, NodePool::Data(_))
    }

    pub fn same_pool(&self, other: &Self) -> bool { self == other }
}

impl fmt::Display for PoolAddress {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}/{}", self.cell, self.pool)
    }
}

/// The DNS domain a cell's pools serve clients under: a client names pool `p` as `p.<domain>`, the edge routes on that
/// first label, and the pool's nodes present a certificate naming it. The cell's issuance function writes the name
/// into every node and worker certificate of a data pool, so the identity a node holds by its tenure is also what it
/// presents to clients, renewed with it; no client certificate or key is stored anywhere.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct ClientDomain(String);

impl ClientDomain {
    /// Room left in a 253-byte DNS name for the pool label and its dot.
    const MAX_BYTES: usize = 253 - 64;

    /// Lowercase DNS labels of letters, digits and inner hyphens, at least two of them.
    pub fn new(domain: impl Into<String>) -> Result<Self> {
        let domain = domain.into();
        let label = |label: &str| {
            (1..=63).contains(&label.len())
                && label.bytes().all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
                && !label.starts_with('-')
                && !label.ends_with('-')
        };
        if domain.len() > Self::MAX_BYTES || domain.split('.').count() < 2 || !domain.split('.').all(label) {
            return Err(Anomaly::from_code(
                crate::errors::CLIENT_DOMAIN,
                format!("A client domain is at most {} bytes of two or more lowercase DNS labels", Self::MAX_BYTES),
            ));
        }
        Ok(Self(domain))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The DNS name certified for this scope's client listener.
    pub fn hostname(&self, scope: &PoolAddress) -> Option<String> {
        match &scope.pool {
            NodePool::Control | NodePool::Keeper => None,
            NodePool::Ingress => Some(format!("*.{}", self.0)),
            NodePool::Data(pool) => Some(format!("{pool}.{}", self.0)),
        }
    }
}

impl fmt::Display for ClientDomain {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result { self.0.fmt(formatter) }
}

impl PoolRole {
    /// The role of a pool's own process: the member of a data pool, or the single kind of a reserved pool.
    pub const fn of_pool(pool: &NodePool) -> Self {
        pool_role::of_pool(pool.kind())
    }

    /// The RTDB role URI this role's certificate carries. Only the two reading roles of a data pool have one.
    const fn uri_value(self) -> Option<&'static str> {
        match self {
            Self::Follower => Some(FOLLOWER_ROLE),
            Self::AnalyticalReader => Some(ANALYTICAL_READER_ROLE),
            Self::Member | Self::Control | Self::Ingress | Self::Keeper => None,
        }
    }

    fn from_uri_value(value: &str) -> Option<Self> {
        match value {
            FOLLOWER_ROLE => Some(Self::Follower),
            ANALYTICAL_READER_ROLE => Some(Self::AnalyticalReader),
            _ => None,
        }
    }
}

impl Access {
    /// The value of the Logkeeper role URI that states this access.
    const fn uri_value(self) -> &'static str {
        match self {
            Self::Writer => "writer",
            Self::Reader => "reader",
        }
    }
}

impl StatedAccess {
    fn from_uri_value(value: Option<&str>) -> Self {
        match value {
            None => Self::Absent,
            Some("writer") => Self::Known(Access::Writer),
            Some("reader") => Self::Known(Access::Reader),
            Some(_) => Self::Unknown,
        }
    }
}

/// The value a follower certificate's role URI carries.
const FOLLOWER_ROLE: &str = "follower";
/// The value an analytical reader certificate's role URI carries.
const ANALYTICAL_READER_ROLE: &str = "analytical-reader";

/// The placement asserted by a certificate's subject.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CertificatePlacement {
    StorageDomain(DomainName),
    KeeperZone(AvailabilityZoneId),
}

impl CertificatePlacement {
    fn domain(&self) -> Option<&DomainName> {
        match self {
            Self::StorageDomain(domain) => Some(domain),
            Self::KeeperZone(_) => None,
        }
    }

    fn zone(&self) -> Option<&AvailabilityZoneId> {
        match self {
            Self::KeeperZone(zone) => Some(zone),
            Self::StorageDomain(_) => None,
        }
    }
}

/// The names a certificate carries.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NodeSubject {
    pub node: NodeId,
    pub scope: PoolAddress,
    pub role: PoolRole,
    placement: Option<CertificatePlacement>,
}

impl NodeSubject {
    /// The process of `scope`'s pool ([`PoolRole::of_pool`]): a data pool's writing member, or a reserved pool's own process.
    pub fn member(node: NodeId, scope: PoolAddress) -> Self {
        let role = PoolRole::of_pool(&scope.pool);
        Self { node, scope, role, placement: None }
    }

    /// A read follower of `scope`'s data pool.
    pub fn follower(node: NodeId, scope: PoolAddress) -> Result<Self> {
        Self::of_role(node, scope, PoolRole::Follower)
    }

    /// A stateless analytical reader of `scope`'s data pool.
    pub fn analytical_reader(node: NodeId, scope: PoolAddress) -> Result<Self> {
        Self::of_role(node, scope, PoolRole::AnalyticalReader)
    }

    /// The subject `role` names for `node` in `scope`, refused when `scope`'s pool has no such role.
    pub fn of_role(node: NodeId, scope: PoolAddress, role: PoolRole) -> Result<Self> {
        if !pool_role::held_in(role, scope.pool.kind()) {
            return Err(invalid("The pool has no process of this role"));
        }
        Ok(Self { node, scope, role, placement: None })
    }

    pub(crate) fn keeper(node: NodeId, cell: impl Into<String>, zone: AvailabilityZoneId) -> Result<Self> {
        let scope = PoolAddress::new(cell, KEEPERS_POOL)?;
        let placement = Some(CertificatePlacement::KeeperZone(zone));
        Ok(Self { node, scope, role: PoolRole::Keeper, placement })
    }

    pub fn with_domain(mut self, domain: DomainName) -> Result<Self> {
        if !self.scope.is_data() {
            return Err(invalid("Only a data-pool certificate names a storage domain"));
        }
        self.placement = Some(CertificatePlacement::StorageDomain(domain));
        Ok(self)
    }

    pub fn domain(&self) -> Option<&DomainName> {
        self.placement.as_ref().and_then(CertificatePlacement::domain)
    }

    pub fn zone(&self) -> Option<&AvailabilityZoneId> {
        self.placement.as_ref().and_then(CertificatePlacement::zone)
    }
}

pub trait SubjectCodec: Send + Sync {
    /// The certificate's URIs for identity, pool role and placement.
    fn encode(&self, subject: &NodeSubject) -> Vec<String>;
    fn decode<'a>(&self, names: &mut dyn Iterator<Item = &'a str>) -> Result<NodeSubject>;
}

/// The certificate namespace of a cell: Logkeeper's subject URIs, with RTDB's follower and analytical reader roles beside
/// them. Logkeeper grants a data-pool certificate no caller unless it states exactly one access
/// (`urn:logkeeper:role:writer` or `:reader`).
pub struct UrnSubjectCodec(());

const PREFIX: &str = "urn:logkeeper:";
/// Every URI of RTDB's own. A reader refuses one that it does not know, because it can state a restriction.
pub(crate) const RTDB_PREFIX: &str = "urn:rtdb:";
const ROLE_PREFIX: &str = "urn:rtdb:role:";


impl UrnSubjectCodec {
    pub const fn logkeeper() -> Self {
        Self(())
    }
}

impl SubjectCodec for UrnSubjectCodec {
    fn encode(&self, subject: &NodeSubject) -> Vec<String> {
        let mut names = vec![
            format!("{PREFIX}node:{}", subject.node.as_uuid().hyphenated()),
            format!("{PREFIX}cell:{}", subject.scope.cell),
            format!("{PREFIX}pool:{}", subject.scope.pool),
        ];
        if let Some(role) = subject.role.uri_value() {
            names.push(format!("{ROLE_PREFIX}{role}"));
        }
        if let Some(access) = pool_role::access(subject.role) {
            names.push(format!("{PREFIX}role:{}", access.uri_value()));
        }
        match &subject.placement {
            Some(CertificatePlacement::StorageDomain(domain)) => names.push(format!("{PREFIX}domain:{domain}")),
            Some(CertificatePlacement::KeeperZone(zone)) => names.push(format!("{PREFIX}zone:{}", zone.as_str())),
            None => {}
        }
        names
    }

    fn decode<'a>(&self, names: &mut dyn Iterator<Item = &'a str>) -> Result<NodeSubject> {
        let (mut node, mut cell, mut pool, mut domain, mut zone, mut access) = (None, None, None, None, None, None);
        let mut named = None;
        for uri in names {
            if let Some(value) = uri.strip_prefix(ROLE_PREFIX) {
                let role = PoolRole::from_uri_value(value);
                if role.is_none() || named.is_some() {
                    return Err(invalid("The certificate must name one follower or analytical reader role at most once"));
                }
                named = role;
                continue;
            }
            if uri.starts_with(RTDB_PREFIX) {
                return Err(invalid("A process certificate names no operator, no client and nothing unknown of RTDB's"));
            }
            let Some(name) = uri.strip_prefix(PREFIX) else { continue; };
            let repeated = if let Some(value) = name.strip_prefix("node:") {
                let id = Uuid::parse_str(value)
                    .ok()
                    .filter(|id| id.hyphenated().to_string() == value)
                    .and_then(|id| NodeId::new(id).ok())
                    .ok_or_else(|| invalid("A node URI needs a canonical nonzero UUID"))?;
                node.replace(id).is_some()
            } else if let Some(value) = name.strip_prefix("cell:") {
                cell.replace(value).is_some()
            } else if let Some(value) = name.strip_prefix("pool:") {
                pool.replace(value).is_some()
            } else if let Some(value) = name.strip_prefix("domain:") {
                domain.replace(value).is_some()
            } else if let Some(value) = name.strip_prefix("zone:") {
                zone.replace(value).is_some()
            } else if let Some(value) = name.strip_prefix("role:") {
                access.replace(value).is_some()
            } else {
                return Err(invalid("The certificate carries an unknown subject URI"));
            };
            if repeated {
                return Err(invalid("The certificate repeats a URI kind"));
            }
        }
        let (Some(node), Some(cell), Some(pool)) = (node, cell, pool) else {
            return Err(invalid("The certificate lacks a node, cell or pool URI"));
        };
        let scope = PoolAddress::new(cell, pool)?;
        let role = pool_role::stated(scope.pool.kind(), named, StatedAccess::from_uri_value(access))
            .ok_or_else(|| invalid("The certificate must state its Logkeeper access exactly as its pool role has it"))?;
        if scope.pool == NodePool::Keeper {
            let zone = zone.and_then(AvailabilityZoneId::parse)
                .filter(|_| domain.is_none())
                .ok_or_else(|| invalid("A keeper certificate needs exactly one AWS Availability Zone ID"))?;
            return NodeSubject::keeper(node, cell, zone);
        }
        if zone.is_some() {
            return Err(invalid("Only a keeper certificate names an Availability Zone"));
        }
        let subject = NodeSubject::of_role(node, scope, role)?;
        match domain {
            Some(domain) => {
                let domain = DomainName::try_from(domain.to_owned())
                    .map_err(|_| invalid("The certificate names an invalid storage domain"))?;
                subject.with_domain(domain)
            }
            None => Ok(subject),
        }
    }
}

/// What `verify` establishes about a peer (SPEC P6).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Certified {
    pub node: NodeId,
    pub scope: PoolAddress,
    /// What the peer is to its pool, as its certificate states it.
    pub role: PoolRole,
    pub placement: Option<CertificatePlacement>,
    pub not_after: SystemTime,
    /// The peer's key digest: the identity key keepers record.
    pub key: KeyDigest,
}

impl Certified {
    pub(crate) fn new(subject: NodeSubject, not_after: SystemTime, key: KeyDigest) -> Self {
        let NodeSubject { node, scope, role, placement } = subject;
        Self { node, scope, role, placement, not_after, key }
    }

    pub fn domain(&self) -> Option<&DomainName> {
        self.placement.as_ref().and_then(CertificatePlacement::domain)
    }

    pub fn zone(&self) -> Option<&AvailabilityZoneId> {
        self.placement.as_ref().and_then(CertificatePlacement::zone)
    }

    pub fn subject(&self) -> NodeSubject {
        NodeSubject {
            node: self.node,
            scope: self.scope.clone(),
            role: self.role,
            placement: self.placement.clone(),
        }
    }
}

pub(crate) fn invalid(message: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_CERTIFICATE, message.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn subject(pool: &str) -> NodeSubject {
        NodeSubject::member(NodeId::new(Uuid::from_u128(1)).unwrap(), PoolAddress::new("cell-a", pool).unwrap())
    }

    #[test]
    fn only_a_follower_certificate_names_its_role_and_only_as_follower() {
        let codec = UrnSubjectCodec::logkeeper();
        let member = subject("pool-a");
        assert!(codec.encode(&member).iter().all(|uri| !uri.starts_with("urn:rtdb:role:")));
        let follower = NodeSubject::follower(member.node, member.scope.clone()).unwrap();
        let uris = codec.encode(&follower);
        assert_eq!(uris.iter().filter(|uri| *uri == "urn:rtdb:role:follower").count(), 1);
        assert_eq!(codec.decode(&mut uris.iter().map(String::as_str)).unwrap(), follower);

        for other in ["urn:rtdb:role:worker", "urn:rtdb:role:node", "urn:rtdb:role:", "urn:rtdb:roles:follower",
            "urn:rtdb:operator:cell-a/alice", "urn:rtdb:client-cell:cell-a", "urn:rtdb:client-pool:pool-a"] {
            let mut named = codec.encode(&member);
            named.push(other.into());
            assert!(codec.decode(&mut named.iter().map(String::as_str)).is_err(), "{other}");
        }
        let mut twice = uris.clone();
        twice.push("urn:rtdb:role:follower".into());
        assert!(codec.decode(&mut twice.iter().map(String::as_str)).is_err());

        let control = PoolAddress::control("cell-a").unwrap();
        assert!(NodeSubject::follower(member.node, control.clone()).is_err());
        let mut control_follower = codec.encode(&NodeSubject::member(member.node, control));
        control_follower.push("urn:rtdb:role:follower".into());
        assert!(codec.decode(&mut control_follower.iter().map(String::as_str)).is_err());
    }

    #[test]
    fn an_analytical_reader_certificate_names_its_own_role_once_and_only_in_a_data_pool() {
        let codec = UrnSubjectCodec::logkeeper();
        let member = subject("pool-a");
        let reader = NodeSubject::analytical_reader(member.node, member.scope.clone()).unwrap();
        let uris = codec.encode(&reader);
        assert_eq!(uris.iter().filter(|uri| *uri == "urn:rtdb:role:analytical-reader").count(), 1);
        assert_eq!(codec.decode(&mut uris.iter().map(String::as_str)).unwrap().role, PoolRole::AnalyticalReader);

        let mut both = uris.clone();
        both.push("urn:rtdb:role:follower".into());
        assert!(codec.decode(&mut both.iter().map(String::as_str)).is_err());
        let mut twice = uris;
        twice.push("urn:rtdb:role:analytical-reader".into());
        assert!(codec.decode(&mut twice.iter().map(String::as_str)).is_err());

        let control = PoolAddress::control("cell-a").unwrap();
        assert!(NodeSubject::analytical_reader(member.node, control.clone()).is_err());
        let mut control_reader = codec.encode(&NodeSubject::member(member.node, control));
        control_reader.push("urn:rtdb:role:analytical-reader".into());
        assert!(codec.decode(&mut control_reader.iter().map(String::as_str)).is_err());
    }

    #[test]
    fn the_codec_names_node_cell_and_pool_in_the_logkeeper_namespace() {
        let codec = UrnSubjectCodec::logkeeper();
        let subject = subject("pool-a");
        let uris = codec.encode(&subject);
        assert!(uris.iter().all(|uri| uri.starts_with("urn:logkeeper:")));
        assert_eq!(codec.decode(&mut uris.iter().map(String::as_str)).unwrap(), subject);
        let another: Vec<_> = uris.iter().map(|uri| uri.replace("urn:logkeeper:", "urn:other:")).collect();
        assert!(codec.decode(&mut another.iter().map(String::as_str)).is_err());

        let mut duplicate = uris.clone();
        duplicate.push(uris[1].clone());
        assert!(codec.decode(&mut duplicate.iter().map(String::as_str)).is_err());
    }

    #[test]
    fn placement_and_follower_sans_round_trip() {
        let member = subject("orders");
        let domain = DomainName::try_from("blue".to_owned()).unwrap();
        let data = NodeSubject::follower(member.node, member.scope).unwrap().with_domain(domain.clone()).unwrap();
        let zone = AvailabilityZoneId::parse("euw1-az1").unwrap();
        let keeper = NodeSubject::keeper(member.node, "cell-a", zone.clone()).unwrap();
        let codec = UrnSubjectCodec::logkeeper();
        let uris = codec.encode(&data);
        assert!(uris.contains(&"urn:rtdb:role:follower".to_owned()));
        assert!(uris.contains(&"urn:logkeeper:domain:blue".to_owned()));
        let certified = codec.decode(&mut uris.iter().map(String::as_str)).unwrap();
        assert_eq!(certified.domain(), Some(&domain));
        assert_eq!(certified, data);

        let uris = codec.encode(&keeper);
        assert!(uris.contains(&"urn:logkeeper:zone:euw1-az1".to_owned()));
        let certified = codec.decode(&mut uris.iter().map(String::as_str)).unwrap();
        assert_eq!(certified.zone(), Some(&zone));
        assert_eq!(certified, keeper);
    }

    #[test]
    fn the_logkeeper_namespace_refuses_invalid_or_misplaced_placement_sans() {
        let codec = UrnSubjectCodec::logkeeper();
        for (pool, extra) in [
            ("orders", &["urn:logkeeper:zone:euw1-az1"][..]),
            ("orders", &["urn:logkeeper:domain:/invalid"][..]),
            ("orders", &["urn:logkeeper:domain:one", "urn:logkeeper:domain:two"][..]),
            ("orders", &["urn:logkeeper:role:worker"][..]),
            ("ingress", &["urn:logkeeper:domain:blue"][..]),
            ("control", &["urn:logkeeper:domain:blue"][..]),
            (KEEPERS_POOL, &[][..]),
            (KEEPERS_POOL, &["urn:logkeeper:zone:eu-west-1a"][..]),
            (KEEPERS_POOL, &["urn:logkeeper:zone:euw1-az1", "urn:logkeeper:zone:euw1-az1"][..]),
            (KEEPERS_POOL, &["urn:logkeeper:zone:euw1-az1", "urn:logkeeper:domain:blue"][..]),
        ] {
            let uris = codec.encode(&subject(pool));
            assert!(codec.decode(&mut uris.iter().map(String::as_str).chain(extra.iter().copied())).is_err());
        }
    }

    #[test]
    fn a_logkeeper_data_certificate_states_writer_access_only_for_a_member() {
        let codec = UrnSubjectCodec::logkeeper();
        let member = subject("orders");
        let uris = codec.encode(&member);
        assert_eq!(uris.iter().filter(|uri| *uri == "urn:logkeeper:role:writer").count(), 1);
        assert_eq!(codec.decode(&mut uris.iter().map(String::as_str)).unwrap(), member);
        let follower = NodeSubject::follower(member.node, member.scope.clone()).unwrap();
        let read_only = codec.encode(&follower);
        assert!(read_only.contains(&"urn:logkeeper:role:reader".to_owned()));
        assert!(!read_only.contains(&"urn:logkeeper:role:writer".to_owned()));

        let unstated: Vec<_> = uris.iter().filter(|uri| !uri.starts_with("urn:logkeeper:role:")).cloned().collect();
        assert!(codec.decode(&mut unstated.iter().map(String::as_str)).is_err());
        let mut escalated = read_only.clone();
        escalated.retain(|uri| uri != "urn:logkeeper:role:reader");
        escalated.push("urn:logkeeper:role:writer".into());
        assert!(codec.decode(&mut escalated.iter().map(String::as_str)).is_err());
        for pool in ["control", KEEPERS_POOL] {
            let uris = codec.encode(&subject(pool));
            assert!(uris.iter().all(|uri| !uri.starts_with("urn:logkeeper:role:")), "{pool}");
        }
    }

    #[test]
    fn a_reserved_pool_has_one_kind_of_process_and_it_is_never_a_member() {
        let codec = UrnSubjectCodec::logkeeper();
        for (pool, role) in [(CONTROL_POOL, PoolRole::Control), (INGRESS_POOL, PoolRole::Ingress), (KEEPERS_POOL, PoolRole::Keeper)] {
            let process = subject(pool);
            assert_eq!(process.role, role);
            for other in [PoolRole::Member, PoolRole::Follower, PoolRole::AnalyticalReader] {
                assert!(NodeSubject::of_role(process.node, process.scope.clone(), other).is_err(), "{pool} {other:?}");
            }
            assert!(NodeSubject::of_role(process.node, PoolAddress::new("cell-a", "orders").unwrap(), role).is_err());
            for access in ["writer", "reader"] {
                let mut uris = codec.encode(&process);
                uris.push(format!("urn:logkeeper:role:{access}"));
                assert!(codec.decode(&mut uris.iter().map(String::as_str)).is_err(), "{pool} {access}");
            }
        }
        let uris = codec.encode(&subject(CONTROL_POOL));
        assert_eq!(codec.decode(&mut uris.iter().map(String::as_str)).unwrap().role, PoolRole::Control);
    }

    #[test]
    fn there_is_no_cell_wide_pool() {
        let codec = UrnSubjectCodec::logkeeper();
        assert!(PoolAddress::new("cell-a", "*").is_err());
        let mut uris = codec.encode(&subject("pool-a"));
        uris[2] = "urn:logkeeper:pool:*".into();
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

    #[test]
    fn a_client_domain_names_each_data_pool_and_never_the_control_pool() {
        let domain = ClientDomain::new("cell-a.example.com").unwrap();
        assert_eq!(domain.hostname(&PoolAddress::new("cell-a", "orders").unwrap()).as_deref(), Some("orders.cell-a.example.com"));
        assert_eq!(domain.hostname(&PoolAddress::control("cell-a").unwrap()), None);
    }

    #[test]
    fn a_client_domain_is_lowercase_dns_labels() {
        for refused in ["", "localhost", "Cell.example", "cell..example", "-cell.example", "cell-.example", "cell.exa_mple"] {
            assert_eq!(ClientDomain::new(refused).unwrap_err().code, crate::errors::CLIENT_DOMAIN, "{refused}");
        }
        assert!(ClientDomain::new(format!("{}.example", "a".repeat(63))).is_ok());
        assert!(ClientDomain::new(["a".repeat(63), "b".repeat(63), "c".repeat(63)].join(".")).is_err());
    }
}
